## ADDED Requirements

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

## MODIFIED Requirements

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
