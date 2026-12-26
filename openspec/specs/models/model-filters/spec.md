# models/model-filters Specification

## Purpose
Defines what a model's `filters` mean: the filtered dataset every read of the model sees, how a filter's joined reads restrict it, and when a filter is refused.

## Requirements

### Requirement: Model filters define the model's dataset
A model's dataset SHALL be its rows passing every entry of its `filters`. Every read of the model SHALL see
only that dataset, restricted before any join: as a query's or stage's source, as the target of a join hop
of any join type, as a hop of a filter pushed across a fanning or unproven hop (in every pushdown shape),
as the home of any aggregate — cross-model, isolated, windowed or time-shifted —, as the parent of
a list child, as either side of a product with an unrelated dataset, and as a dataset read by another
model's filter or derived column. A read reaching no passing row SHALL behave exactly as a read reaching no
row: a LEFT-joined target null-extends, an INNER-joined target drops the row, a pushed-down filter finds no
match. Model filters SHALL apply whether the model is table-backed, SQL-backed or query-backed. A model
without filters SHALL read its rows unchanged. A model's filters SHALL restrict only reads of that model: as
a query's population they decide which rows exist, and an aggregate whose home reads the model on none of its
own paths SHALL count every row of its home (`queries/population` › Population may be omitted).

The examples below use `orders(id PK, status, amount)` = (1,'done',100), (2,'done',200), (3,'done',300),
(4,'open',400) and `returns(id PK, order_id, reason)` = (10,1,'damaged'), (11,1,'late'), (12,2,'damaged'),
(13,4,'damaged'); models `orders`; `done_orders` on table `orders` with filter `status = 'done'`;
`returns` joining `order_id → done_orders.id`; `late_returns` on table `returns` with filter
`reason = 'late'` joining `order_id → orders.id`.

#### Scenario: A pushed-down filter reads the target's filtered rows
- **WHEN** a query rooted at `orders` selects dimension `id` with filter `late_returns.id is not null`
- **THEN** the rows are order `1` only

#### Scenario: A pushed-down anti-join reads the target's filtered rows
- **WHEN** a query rooted at `orders` selects dimension `id` with filter `late_returns.id is null`
- **THEN** the rows are orders `2`, `3` and `4`

#### Scenario: A to-one dimension null-extends a filtered-out target row
- **WHEN** a query rooted at `returns` selects dimensions `id` and `done_orders.status`
- **THEN** returns `10`, `11`, `12` read `'done'` and return `13` reads NULL

#### Scenario: A null test on a to-one target keeps rows whose target is filtered out
- **WHEN** a query rooted at `returns` selects dimension `id` with filter `done_orders.id is null`
- **THEN** the rows are return `13` only, and the join stays outer for the other rows

#### Scenario: A null-extended pushdown reads the target's filtered rows
- **WHEN** a query rooted at `orders` selects dimension `id` with a filter across `late_returns` that a
  NULL-extended row satisfies, such as `late_returns.id is null or amount > 350`
- **THEN** the rows are orders `2`, `3` and `4`

#### Scenario: A cross-model aggregate counts the target's filtered rows
- **WHEN** a query rooted at `orders` selects dimension `id` and measure `count(late_returns.*)`
- **THEN** the counts are `1`, `0`, `0`, `0` for orders `1` to `4`

#### Scenario: An inner-typed join to a filtered target drops the row
- **WHEN** `returns` declares its join to `done_orders` with join type `inner` and a query rooted at
  `returns` selects dimensions `id` and `done_orders.status`
- **THEN** the rows are returns `10`, `11` and `12`

#### Scenario: SQL-backed and query-backed targets are restricted
- **WHEN** the join target `done_orders` is defined by `sql` over `orders`, or as a query-backed model over
  `orders`, in either case with filter `status = 'done'`, and a query rooted at `returns` selects dimensions
  `id` and `done_orders.status`
- **THEN** return `13` reads NULL in both cases

#### Scenario: A list child reads its filtered parent's rows
- **WHEN** a model with a list column has a filter excluding some of its rows, and a query reads the list's
  elements
- **THEN** only elements of rows passing the parent's filter appear

#### Scenario: A filter's joined read sees the joined model's filtered rows
- **WHEN** a model `returns_of_done` on table `returns` joins `order_id → done_orders.id` and has filter
  `done_orders.id is not null`, and a query rooted at it selects dimension `id`
- **THEN** the rows are returns `10`, `11` and `12`

#### Scenario: A filtered root is unchanged
- **WHEN** a query rooted at `done_orders` selects dimension `id`, or measure `sum(amount)`, or a filter
  of the root reads a to-one joined model
- **THEN** the results are those of the root's passing rows, as before this change

#### Scenario: Isolated, windowed and shifted evaluations read the filtered root
- **WHEN** a query rooted at `done_orders` asks only for its own windowed aggregate, time-shifted
  aggregate or aggregate under a `date_range`, or uses spine time dimensions; and separately asks only
  for the isolated aggregate `count(returns.*)`, once with no dimension and once grouped by
  `done_orders.id`
- **THEN** every value of the root's own aggregates is computed over orders `1`, `2` and `3` only, and no
  cell exists for a row the filter excludes; `count(returns.*)` counts all `4` returns, its home reading no
  `done_orders` row; grouped by `done_orders.id` the counts are `2`, `1`, `0` for orders `1` to `3`, the
  home reading `done_orders` on its own path and return `13` landing in the NULL tuple, which is no row

#### Scenario: Row-level security still scopes tables inside a filtered dataset
- **WHEN** a session policy with a column ruleset or a join ruleset is active, and a query reads a filtered
  model whose filter also reads a joined model
- **THEN** both the model's table and the table its filter reads are scoped by the policy, and the query
  reports both models as read

#### Scenario: Every supported dialect renders the filtered dataset
- **WHEN** the queries above are rendered for each supported SQL dialect that supports the features they use
- **THEN** each renders valid SQL for that dialect

### Requirement: A model filter's joined reads restrict by association
A model filter reading a joined model SHALL restrict the model's rows by association: a row passes when
its filters together hold for some combination of its associated rows, a missing associated row reading as NULL.
A filtered dataset SHALL never contain a row more than once because of a hop its filter crosses, whatever
the hop's arity. Inlining the joined reads as joins SHALL be a pure optimization used only when every hop
they cross is proven to-one, and SHALL return the same rows as the association form.

#### Scenario: A filter across an unproven hop never multiplies rows
- **WHEN** `orders` joins `shipments` on `id → order_ref` where `shipments.order_ref` is not declared
  unique, order `1` has two shipments with carrier `'ups'`, and a model `ups_orders` on table `orders`
  has filter `shipments.carrier = 'ups'`
- **THEN** a query rooted at `ups_orders` with measure `count(*)` counts order `1` once, and a query
  rooted at `returns` joining `ups_orders` returns one row per return

#### Scenario: A filter mixing own and joined columns reads a missing joined row as NULL
- **WHEN** a filter is `shipments.carrier = 'ups' or amount > 350` and order `4` has no shipment
- **THEN** order `4` passes

#### Scenario: Filter entries read the same associated rows
- **WHEN** a model on table `orders` joining `shipments` has filters `shipments.id = 20` and `shipments.id = 21`
- **THEN** no order passes, exactly as with the single filter `shipments.id = 20 and shipments.id = 21`

#### Scenario: Inlined and association forms agree on proven to-one hops
- **WHEN** a model's filter reads only through proven to-one hops and the query is rendered both with
  joins inlined and in the association form
- **THEN** both return the same rows

### Requirement: Filters whose dataset reaches itself are refused
A model's dataset SHALL depend on the dataset of every model its filters read — every model on every join
path in the filters' dependency closure, through the derived columns they name — and on the dataset of every
model owning a windowed column (`models/field-expressions` › A windowed field is a column of its dataset)
in that closure, a windowed column reading every row of its own model's dataset. A query-backed model's dataset
SHALL also depend on the dataset of every model its stages read: their populations, the models they join, and the
models on the paths of the references they spell. A window function written
in a model's own `filters` is a windowed column of that model, so the model's dataset depends on itself. A model whose dataset
depends on itself SHALL be refused with a filter-cycle error naming the cycle of models in order, and naming
the windowed column when the cycle closes through a windowed column reading its own model's dataset. Saving a model that closes such a cycle through itself
SHALL fail at both save doors (the engine and the storage backend), leaving the store unchanged. A query
reading a model on such a cycle, stored without validation, SHALL fail with the same error. A join edge
alone, or a filter reading a model whose own filters do not lead back, SHALL NOT form a cycle. A cycle made only of
query-backed models' stage reads, crossing no filter, SHALL keep the query-backed cycle error
(`queries/query-backed-inline` › Query-backed cycles are rejected).

#### Scenario: Two filters reading each other are refused at save time
- **WHEN** `a` joins `b` and `b` joins `a`, `a` has filter `b.flag = 1`, and `b` is saved with filter
  `a.flag = 1`
- **THEN** the save fails with the filter-cycle error naming `b → a → b`, through the engine and through
  the storage backend alike

#### Scenario: A cycle through a derived column is refused
- **WHEN** `b`'s filter reads a derived column of `b` whose `sql` reads `a.flag`, and `a`'s filter reads `b`
- **THEN** the save closing the cycle fails with the filter-cycle error

#### Scenario: A filter reading its own model's windowed column is refused
- **WHEN** model `orders_win` declares the windowed column `ranked` (dialect entry
  `rank() over (order by amount)`) and is saved with the filter `orders_win.ranked > 1`, and separately with
  the filter `orders_win.rank_plus > 1` where `rank_plus` is the derived column `orders_win.ranked + 0`
- **THEN** each save fails with the filter-cycle error naming `orders_win → orders_win` and the column
  `ranked`, through the engine and through the storage backend alike

#### Scenario: A cycle closing through a joined windowed column's definition is refused
- **WHEN** `a` and `b` join each other many-to-one, `b` declares the windowed column `rn` partitioned by
  `a.flag`, and `a` is saved with the filter `b.rn = 1`
- **THEN** the save fails with the filter-cycle error naming `a → b → a`

#### Scenario: A stored cycle fails the query
- **WHEN** models forming a filter cycle were stored without validation and a query reads one of them
- **THEN** the query fails with the filter-cycle error

#### Scenario: A stored own windowed filter fails the query
- **WHEN** `orders_win` with the filter `orders_win.ranked > 1` was stored without validation and a query
  reads `orders_win`
- **THEN** the query fails with the filter-cycle error naming the column `ranked`

#### Scenario: Reverse edges without filter recursion are accepted
- **WHEN** `a` and `b` join each other, `a` has filter `b.flag = 1`, and `b` has no filter or a filter
  reading only its own columns
- **THEN** both saves succeed and queries reading either model run

#### Scenario: A window written in a model's filters is refused
- **WHEN** model `orders_top` is saved with the filter `rank() over (order by amount) = 1`, through the engine
  and through the storage backend, and separately was stored without validation and is read by a query
- **THEN** each save fails with the filter-cycle error naming `orders_top → orders_top`, leaving the store
  unchanged, and the query fails with the same error

#### Scenario: A cycle closing through a query-backed model's stage is refused
- **WHEN** `loop_qb` is a query-backed model with population `probe_loop` (dimension `order_id`, measure
  `count(probe_loop.id)` as `n`), and `probe_loop` on table `returns` joining `order_id → loop_qb.order_id`
  many-to-one is saved with the filter `loop_qb.n > 0`
- **THEN** the save fails with the filter-cycle error naming `probe_loop → loop_qb → probe_loop`, through the engine
  and through the storage backend alike, leaving the store unchanged

#### Scenario: A stored cycle through a query-backed model fails the query
- **WHEN** `probe_loop` and `loop_qb` as above were stored without validation and a query reads either
- **THEN** the query fails with the filter-cycle error, on every engine

#### Scenario: A filter reading a query-backed model that does not read it back is accepted
- **WHEN** `probe` is saved with the filter `done_orders_qb.status = 'done'`, `done_orders_qb` reading only
  `orders`
- **THEN** the save succeeds at both save doors and queries reading `probe` run

#### Scenario: A cycle of stage reads alone keeps the query-backed cycle error
- **WHEN** query-backed model `A` consumes `B`, which consumes `A`, and no filter is involved
- **THEN** a consumer of `A` fails with the query-backed cycle error, as before this change

### Requirement: Model filters are validated wherever read and at save time
A model filter referencing a saved measure SHALL be refused with the model-filter error — judged for each
reference against the model that owns it, including qualified references to joined models and references
reached through derived columns. Saving such a model SHALL fail at both save doors. A query SHALL fail with
the same error when it reads, by the query's read set, a model whose stored filter is invalid — whether as
its source or through any join, filter or definition. A model filter reading a joined model's windowed column
SHALL be accepted and SHALL restrict by that column's computed value, unless it closes a filter cycle
(Requirement: Filters whose dataset reaches itself are refused).

#### Scenario: Saving a filter on a measure is refused
- **WHEN** a model is saved with a filter `total > 100` where `total` is one of its saved measures
- **THEN** the save fails with the model-filter error naming the filter

#### Scenario: Saving a filter on a joined windowed column is refused
- **WHEN** a model is saved with a filter reading a joined model's windowed column whose definition reads
  the filtered model back (a filter cycle)
- **THEN** the save fails with the filter-cycle error, at both save doors

#### Scenario: A filter on a joined windowed column is accepted and evaluated
- **WHEN** `ranked_orders` reads table `orders(id, status, amount)` with the windowed column `ranked`
  (dialect entry `rank() over (order by amount)`), and `returns_ranked` joins it many-to-one and is saved
  with the filter `ranked_orders.ranked > 1`, through the engine and through the storage backend
- **THEN** both saves succeed, and a query counting `returns_ranked` rows counts exactly the returns whose
  order's rank over every order exceeds `1`

#### Scenario: A join target's invalid stored filter fails the query
- **WHEN** a join target's filter references one of its measures, stored without validation, and a query
  rooted elsewhere reads that target
- **THEN** the query fails with the model-filter error naming the target's filter

### Requirement: A model filter reads source columns by bare name
In each entry of a dataset's `filters`, a bare name SHALL read the column of that name of the dataset's own source, whatever fields the dataset declares, and a dotted path from the dataset SHALL read a field (`models/field-expressions` › Inside a row definition a bare name is a source column and a path is a field).

#### Scenario: A filter past a renamed field
- **WHEN** dataset `orders` over `orders(id, status, state)` with rows (1, 'paid', 'open'), (2, 'paid', 'paid'), (3, 'open', 'x') declares field `status` with `expression: state` and the filter `status = 'paid'`
- **THEN** a query of `id` returns 1 and 2

#### Scenario: A filter reading a field by path
- **WHEN** the same dataset's filter is instead `orders.status = 'paid'`
- **THEN** a query of `id` returns 2

### Requirement: A model filter's reads into a query-backed model are read by the statement
A statement reading a model SHALL read every model that model's filters read: every model on every join path in the
filters' dependency closure, through the derived columns and windowed columns they name, and so on through the
filters of each model reached. A query-backed model read this way SHALL be spliced into the statement exactly as one
the query names, once per statement, and the filter SHALL restrict by its rows — the same rows on every engine —
whether the hop is inlined or restricts by association, and wherever the filtered model is read: as a population, a
stage's population, a join target or an aggregate's home. A model whose filter reads a query-backed model, when the
statement does not read that model, SHALL contribute no SQL and no warning.

The examples below add to the fixture of *Model filters define the model's dataset*: `done_orders_qb`, a
query-backed model over `orders` (dimensions `id`, `status`) with filter `status = 'done'`; and `probe` on table
`returns` joining `order_id → done_orders_qb.id` with filter `done_orders_qb.status = 'done'`.

#### Scenario: A filtered population reads a query-backed model only its filter names
- **WHEN** a query rooted at `probe` selects dimension `id`, and separately measure `count(probe.id)`, with the hop
  to `done_orders_qb` declared many-to-one and, separately, with no declared cardinality
- **THEN** the rows are returns `10`, `11` and `12` and the count is `3` in each case, on SQLite, DuckDB and Postgres

#### Scenario: A stage's filtered population
- **WHEN** a stage with population `probe` selects dimension `id` and a later stage counts its rows
- **THEN** the count is `3`

#### Scenario: A filtered join target
- **WHEN** a model on table `returns` joins `id → probe.id` many-to-one and a query rooted at it selects dimensions
  `id` and `probe.reason`
- **THEN** returns `10`, `11`, `12` read their reason and return `13` reads NULL

#### Scenario: A filtered aggregate home
- **WHEN** `probe` also joins `order_id → orders.id` and a query rooted at `orders` selects dimension `id` and
  measure `count(probe.*)`
- **THEN** the counts are `2`, `1`, `0`, `0` for orders `1` to `4`

#### Scenario: The filter reads the query-backed model through a derived column
- **WHEN** the filter of a model on table `returns` reads a derived column, of that model or of a model it joins
  many-to-one, whose native definition is `done_orders_qb.status`, comparing it to `'done'`
- **THEN** a query rooted at the filtered model selecting dimension `id` returns `10`, `11` and `12`

#### Scenario: The filter reads the query-backed model through a windowed column
- **WHEN** model `win` on table `returns` joins `order_id → done_orders_qb.id` many-to-one and declares the windowed
  column `rn` as `row_number() over (partition by done_orders_qb.status order by id)`, and a model on table `returns`
  joining `id → win.id` many-to-one has filter `win.rn = 1`
- **THEN** a query rooted at the filtered model selecting dimension `id` returns `10` and `13`

#### Scenario: Filters reach query-backed models at any depth
- **WHEN** the query-backed model a filter reads has its own filter crossing a relationship into a second
  query-backed model
- **THEN** both are spliced and the rows are the hand-computed ones

#### Scenario: A query-backed model read by a filter and by the query is one relation
- **WHEN** a query rooted at `probe` selects dimensions `id` and `done_orders_qb.status`
- **THEN** `done_orders_qb` is defined once in the statement and the rows are `10`, `11`, `12`, each reading `'done'`

#### Scenario: An unread filtered model stays inert
- **WHEN** a model whose filter reads a query-backed model that cannot be planned sits in the join graph, and a
  query reads neither
- **THEN** the query runs with no SQL and no warning from either model

#### Scenario: A filter reading a query-backed model that cannot be planned fails with that model's error
- **WHEN** a query reads a model whose filter reads a query-backed model that cannot be planned
- **THEN** the query fails with the query-backed model's own planning error

### Requirement: A filter's relationship whose target is absent is refused
A model filter whose qualifier names a relationship of its model, when the statement holds no model for that
relationship's target, SHALL fail the query with the unresolvable-relationship error naming the reference, on every
engine, and SHALL never be emitted as a column reference. A qualifier naming no relationship of the model SHALL be
read as before.

#### Scenario: A filter's unloaded relationship target is refused
- **WHEN** a model with filter `done_orders_qb.status = 'done'` and a relationship to `done_orders_qb` is rendered
  for a statement that holds no `done_orders_qb`, on each supported dialect
- **THEN** rendering fails with the unresolvable-relationship error naming `done_orders_qb.status`, and no SQL is
  produced

#### Scenario: A qualifier naming no relationship is unchanged
- **WHEN** a model's filter is `nonexistent.status = 'done'` and the model declares no relationship or model named
  `nonexistent`
- **THEN** the statement renders as before this change
