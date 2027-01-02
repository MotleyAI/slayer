## ADDED Requirements

### Requirement: An association counts every row of its home
An association SHALL tell its home's rows apart by the home's **row identity**: its primary key, else a key unique by
construction (a stage's complete grain, whether one field or several), and only a home with neither by the per-query
row identity (per "Per-query row identity for keyless homes"). Every row of the home SHALL be an entity whatever its
identity holds: a row whose identity has a NULL part is a row, told apart from every row whose identity differs, and
an association SHALL never read a row's presence from its identity's values. An aggregation over a query-backed
dataset or a stage SHALL therefore return the same values whichever way the query's rows reach it — over its own rows,
forwards or backwards over a relationship — and the values the same aggregation returns over a table holding the same
rows.

Every scenario below SHALL be executed on DuckDB and on SQLite, except "A parent with an empty list", executed on
DuckDB alone (SQLite has no lists). The seed: `customers(id, name)` holds 7 Ann, 8 Bob,
9 Cy; `orders(id, customer_id, account_id)` holds orders 1–3 of customer 7 (accounts 1, 1, 2), 4–5 of customer 8
(accounts 2, 3) and 6 of customer 9 (account 3); `tier_history(customer_id, tier, valid_from, valid_to)`, keyed
`(customer_id, valid_from)`, holds `(7, silver, 2023-01-01, 2025-01-01)`, `(7, gold, 2025-01-01, NULL)` and
`(8, bronze, 2024-06-01, NULL)`. `tier_qb` is the query-backed dataset over `tier_history` whose dimensions are its
four fields; `orders` declares `customer` to `customers`, `tiers` to `tier_history` and `tiers_qb` to `tier_qb`, the
last two on `customer_id`.

#### Scenario: A composite grain holding NULLs, reached backwards
- **WHEN** a query over `orders` selects `count(orders.tiers_qb.tier)`, `count(orders.tiers_qb.*)` and
  `max(orders.tiers_qb.tier)` by `orders.customer.name`
- **THEN** it returns Ann 2, 2, silver; Bob 1, 1, bronze; Cy 0, 0, NULL — the values of the same query over
  `orders.tiers`

#### Scenario: A ranked aggregation over a grain holding NULLs
- **WHEN** a query over `orders` selects `first(orders.tiers_qb.tier, orders.tiers_qb.valid_from)` and
  `last(orders.tiers_qb.tier, orders.tiers_qb.valid_to)` by `orders.customer.name`
- **THEN** it returns Ann silver, silver; Bob bronze, NULL; Cy NULL, NULL — the values of the same query over
  `orders.tiers`, a NULL ranking key never picked

#### Scenario: A single-field grain identifies its rows
- **WHEN** `end_qb` is the query-backed dataset over `tier_history` whose one dimension is `valid_to`, `orders`
  declares `ends` to it on `order_date = valid_to`, and a query over `orders` selects `count(orders.ends.*)` by
  `orders.customer.name`
- **THEN** it returns Ann 1, Bob 0, Cy 0 (order 2 alone is dated at an end), and the home's rows are told apart by
  the grain, with no row numbering

#### Scenario: A sibling stage read as a dataset
- **WHEN** a stage `s` over `tier_history` has its four fields as dimensions, and a later query over `orders` selects
  `count(orders.customer.s.tier)`, `count(orders.customer.s.*)` and `max(orders.customer.s.valid_to)` by
  `orders.account_id`
- **THEN** it returns account 1: 2, 2, 2025-01-01; account 2: 3, 3, 2025-01-01; account 3: 1, 1, NULL; and the same
  for a stage whose dimensions are `customer_id` and `valid_to` alone, counting 2, 3, 1

#### Scenario: Every route agrees with the table
- **WHEN** `count(*)` and `count(tier)` of `tier_qb` are read over its own rows, forwards (by `customers.name`,
  `customers` declaring a relationship to it on `id = customer_id`) and backwards (by `orders.customer.name`, over
  `orders.tiers_qb`), and the same three over `tier_history`
- **THEN** each route over `tier_qb` returns the values of that route over `tier_history`: 3, 3 over its own rows, and
  Ann 2, 2; Bob 1, 1; Cy 0, 0 forwards and backwards

#### Scenario: An alias whose operand is the query-backed dataset or the stage
- **WHEN** `orders o` is `inner`-joined to `tier_qb t`, and again to the stage `s` as `t`, on
  `o.customer_id = t.customer_id`, selecting `count(t.tier)` and `count(t.*)` by `o.customer.name`
- **THEN** each returns Ann 2, 2 and Bob 1, 1

#### Scenario: A hop from an alias into a query-backed dataset
- **WHEN** `customers c` is `inner`-joined to `orders o` on `o.customer_id = c.id`, selecting
  `count(o.tiers_qb.tier)` and `count(o.tiers_qb.*)` by `c.name`
- **THEN** it returns Ann 2, 2; Bob 1, 1; Cy 0, 0 — the values of the same query over `o.tiers`

#### Scenario: A windowed association over a grain holding NULLs
- **WHEN** a query over `orders` selects `count(orders.tiers_qb.*, window='2y')` by `orders.customer.name` and the
  year of `orders.order_date`
- **THEN** it returns the values of the same query over `orders.tiers`

#### Scenario: A declared primary key holding a NULL
- **WHEN** a table-backed dataset over the `tier_history` rows declares the primary key `(customer_id, valid_to)`, and
  a query over `orders` selects its `count(*)` by `orders.customer.name` across a relationship on `customer_id`
- **THEN** it returns Ann 2, Bob 1, Cy 0: the rows whose `valid_to` is NULL are counted

#### Scenario: Fan-out copies still count once, and a keyless table is still numbered
- **WHEN** the queries of "A composite grain holding NULLs, reached backwards" run, customer 7 holding three orders,
  and again with `tier_history` declaring no key
- **THEN** each of customer 7's two tier rows counts once in Ann's cell, and the keyless home's rows are told apart by
  the per-query row identity, with the same values

#### Scenario: A parent with an empty list
- **WHEN** an aggregation associates over list children only, and one parent row's list is empty
- **THEN** that parent contributes no element row to any cell, and every cell's value is unchanged from before this
  requirement

## MODIFIED Requirements

### Requirement: Distinct-entity association over the virtual model
When an aggregate with at least one unattributable grain dimension associates (the mode
omitted, or `to_many_handling: "associate"`), it SHALL return, for each result cell, the
aggregate over the distinct home entities associated with that cell — each entity counted
exactly once per cell, deduplicated by the home's row identity (per "An association counts every row of its home"), else by its
per-query row identity (per "Per-query row identity for keyless homes"). Association is defined by the join path from the aggregate's home dataset
to the dimension (Axiom 3, Association): an entity belongs to a cell iff its own path
reaches the cell's dimension values, so a home entity with no population row still counts
in every cell its path reaches, and the origin of the population's rows never restricts
the association. An entity whose path reaches no related row carries NULL for that
dimension and belongs to the NULL cell, whichever dataset roots the population — the
cells are those of the aggregate's virtual model (`queries/semantics` › Aggregates are
virtual models), exactly the dimension tuples its home rows reach, including tuples the
population lacks. The result grain, row count, sibling metrics, and other columns'
values MUST be unchanged relative to the same query without the aggregate. Entity
populations of different cells may overlap; cells are therefore not additive across the
unattributable dimensions, and the response warns accordingly. Attributable grain
dimensions retain exact partition values identical to broadcast mode.

#### Scenario: Cross-model metric attributes per cell by executed values
- **WHEN** a query rooted at `orders` with `to_many_handling: "associate"` selects
  `sum(customers.spend)` by the orders-level dimension `status`
- **THEN** each status cell equals the summed spend of the distinct customers having
  at least one order with that status — the NULL cell also holding every customer with
  no orders — by executed values, with unchanged result grain

#### Scenario: Local metric over a fanning dimension attributes per cell
- **WHEN** a query rooted at `customers` with `to_many_handling: "associate"` selects
  `sum(spend)` by `orders.status`, and one customer has two orders with the same status
- **THEN** that customer's spend counts once in that status cell — by executed values,
  never the join-multiplied figure

#### Scenario: Adding an associated measure is cardinality-neutral
- **WHEN** any supported query runs with and without an additional associated aggregate,
  omitting the mode and again under `"associate"`
- **THEN** both runs return the same rows and identical values in all shared columns

#### Scenario: Multi-hop association attributes per cell
- **WHEN** a query rooted at `orders` under `associate` selects a metric rooted two
  hops away (e.g. `sum(customers.regions.pop)`) by an orders-level dimension
- **THEN** each cell aggregates over the distinct entities of the metric's root
  associated with the cell, by executed values

#### Scenario: Home entity absent from the population counts in its home-determined cell
- **WHEN** a query rooted at `orders` under `associate` selects `sum(customers.spend)`
  and the local `sum(amount)` by a regions-level dimension the customer's own path
  determines, and one South customer has no orders
- **THEN** the South cell of `sum(customers.spend)` includes that customer's spend (every
  South customer once, on SQLite and DuckDB) while the local `sum(amount)` cell is
  unchanged, and the response carries the associated-cells warning

#### Scenario: An entity with no related row sits in the NULL cell however the query is rooted
- **WHEN** a query rooted at `orders` under `associate` selects `sum(customers.spend)` by
  `status`, one order carries a NULL status, and one customer has no orders
- **THEN** the NULL-status cell holds both the orderless customer and the owner of the
  NULL-status order — the same value as the customers-rooted spelling, by executed
  values on SQLite and DuckDB

#### Scenario: A population rooted at the home keeps its own NULL cell
- **WHEN** a query rooted at `customers` under `associate` selects `sum(spend)` by
  `orders.status`, one order carries a NULL status, and one customer has no orders
- **THEN** the NULL-status cell holds both the orderless customer and the owner of the
  NULL-status order, exactly the customers whose population rows carry a NULL status

#### Scenario: A derived dimension crossing back keeps the orderless entity's NULL cell
- **WHEN** a query rooted at `orders` under `associate` selects `sum(customers.spend)` by
  a customers-level derived dimension whose definition reads the customer's orders'
  status, one order carries a NULL status, and one customer has no orders
- **THEN** the NULL cell holds both the orderless customer and the owner of the
  NULL-status order, by executed values

#### Scenario: Every position reads the same associated NULL cell
- **WHEN** the orders-rooted associated aggregate above is spelled with an explicit
  `partition_by=` naming `status`, or used only in a measure filter or only as an
  order key
- **THEN** its NULL-status value equals the measure's value in every position, by
  executed values

#### Scenario: Mixed home-side and population-root dimensions
- **WHEN** a query rooted at `orders` under `associate` selects `sum(customers.spend)` by
  both a regions-level dimension and `status`, and one South customer has no orders
- **THEN** every customer with orders is counted once in each of its (region, status)
  cells, and the orderless customer's value lands only in the virtual model's
  (South, NULL-status) cell, which the population lacks, so no result row carries it
  and the row count is unchanged, by executed values

#### Scenario: An associated producer supplies the tuples its home rows reach
- **WHEN** a query rooted at `orders` omitting the mode selects `count(customers.*)` by
  `status`, and one customer has no orders
- **THEN** the associated producer's cells are exactly the status values the customers'
  own paths reach, the orderless customer's NULL cell included, while the result keeps
  only the population's status rows

### Requirement: Association eligibility, input handling and row identity
Association SHALL support the full plain scalar aggregation family (including count,
count_distinct, avg, min, max, median, percentile, and stddev-class aggregations),
subject to each dialect's existing aggregate capability — grouped `median`/`percentile`
remains a `NotImplementedError` on T-SQL and MySQL, unchanged by mode (per the
divergence ledger). Every input expression of the aggregation — arguments and
aggregation-parameter fragments alike — is evaluated per associated entity (constant per
entity under the established unsafe-aggregate-inputs rule, which keeps applying
unchanged in every mode); a column-reference or aggregate-valued parameter — explicit,
positional, or supplied by the aggregation definition's default — is legal exactly when
the entity grain determines it (per `queries/semantics` › Aggregation parameters are
typed by the home dataset's grain) and is then picked once per associated entity
alongside the aggregate's own value; `count(*)` counts the distinct associated entities
per cell. An aggregation's own column filter restricts the associated entities before
per-cell aggregation. Association is needed only when at least one grain dimension is
unattributable from the aggregate's home: an aggregate whose grain dimensions the home
all determines takes the plain path in every mode, its attached inputs compiled at
their own homes. Every aggregation is **association-eligible** — `first`/`last`,
windowed and windowed `first`/`last` aggregations included (per "Ranked and windowed
association"); a parameter the entity grain does not determine is a typed parameter-grain
error, never a reason to resolve the aggregate any other way. For an association over
list children only, each associated row is one root row, so the entity grain is the root
row and a parameter the root row determines is determined. A home with no row identity SHALL be associated through a per-query row
identity (per "Per-query row identity for keyless homes"), never refused.

#### Scenario: Percentile attributes over the association
- **WHEN** an associate-mode query slices a cross-model percentile aggregate by an
  unattributable dimension, on a dialect that supports grouped percentile
- **THEN** each cell's value is the percentile over the distinct associated entities'
  values, by executed values; on a dialect without grouped percentile (T-SQL, MySQL)
  the query raises the established `NotImplementedError`, unchanged by mode

#### Scenario: Star-count counts distinct associated entities
- **WHEN** an associate-mode query rooted at `orders` selects `count(customers.*)` by an
  orders-level dimension
- **THEN** each cell counts the distinct customers associated with it, by executed
  values

#### Scenario: Measure-local filter restricts the association
- **WHEN** an associate-mode aggregate carries its own column filter
- **THEN** each cell aggregates only the associated entities passing the filter, and
  result cardinality is unchanged

#### Scenario: Weighted association by executed values
- **WHEN** an associate-mode query rooted at `orders` selects
  `weighted_avg(customers.spend, weight=customers.spend)`, the custom `wsum(customers.spend)`
  whose `weight` defaults to `spend`, and `weighted_avg(customers.spend, weight=customers.regions.pop)`
  by the orders-level dimension `status`
- **THEN** each executes with hand-computed per-cell values over the distinct associated
  customers on SQLite and DuckDB — the explicit and defaulted spellings identical, a
  customer with two orders in one cell weighted once — with unchanged result grain and
  sibling values

#### Scenario: Windowed or first/last combination executes under explicit associate
- **WHEN** a query with `to_many_handling: "associate"` needs association for an
  aggregate that also declares `window=` or uses `first`/`last`
- **THEN** the combination no longer fails: the query executes with the per-cell values
  of "Ranked and windowed association", by executed values — never a broadcast or a
  silently wrong value

#### Scenario: A list-child association reads a root-determined parameter
- **WHEN** a query selects `weighted_avg(contractors.rate, weight=contractors.rate)` by
  `contractors.skills.value`, omitting the mode and again under `"associate"`
- **THEN** each skill cell is the weighted average over the distinct contractors listing
  that skill (go 43.33, sql 16.67 on the reference data), by executed values on SQLite
  and DuckDB, with the associated-cells warning — never a broadcast or a parameter-grain
  error

#### Scenario: Every parameter shape associates or fails with its own typed error
- **WHEN** an associated aggregate takes a field-valued custom parameter, a definition
  default, an attached aggregate- or transform-valued parameter, a parameter over a
  provably to-one path, or a parameter across a fanning hop, against keyed and keyless
  homes, in every mode
- **THEN** each executes with hand-computed per-entity values, or fails before SQL
  generation with its established typed error (input safety across the fanning hop in
  every mode) — never a broadcast fallback

#### Scenario: A keyless home associates
- **WHEN** a query rooted at `orders`, omitting the mode and again under `"associate"`,
  selects `sum(customers.spend)` and the custom `wsum(customers.spend)` (whose `weight`
  defaults to `spend`) by `status`, against a `customers` model declaring no primary or
  unique key
- **THEN** both execute with the same per-cell values as against the keyed `customers`
  model, by executed values on SQLite and DuckDB

#### Scenario: Attributable dimensions need no association
- **WHEN** an associate-mode query rooted at `orders` selects
  `weighted_avg(customers.spend, weight=sum(amount, partition_by=customers.regions.name))`
  by `customers.tier` against a `customers` model declaring no primary or unique key,
  the `orders → customers` hop declared many-to-one
- **THEN** the query executes with the same values as under `broadcast` and no
  association warning — the home determines every dimension, so no entity
  deduplication is needed

### Requirement: Per-query row identity for keyless homes
A home dataset with no row identity — no primary key and no key unique by construction — that needs association
SHALL be deduplicated by a per-query row identity, including when the model declares a standalone
unique column that may allow NULLs: each of its rows — after its model-level
filters, before any join — is told apart from every other, so each physical row counts
exactly once per cell. Two identical physical rows count as two rows; the copies a join
fan-out makes of one row count once. The identity is query-local, determines every
column of its own row, and never appears in results. It applies in every mode that
associates. A home with a row identity SHALL be deduplicated by it (per "An association counts every row of its home"),
whatever unique columns it also declares. An association over list children only keeps
its key-free evaluation.

#### Scenario: Duplicate physical rows count separately, fan-out copies once
- **WHEN** a keyless `customers` model holds one customer's row twice, another customer
  has two `completed` orders, and a query rooted at `orders` omitting the mode selects
  `count(customers.*)` by `status`
- **THEN** each physical customer row counts once per status cell — the duplicated
  customer twice, the two-order customer once — by executed values on SQLite and DuckDB

#### Scenario: Fan-out under a joined filter still counts each row once
- **WHEN** a keyless home row reaches several rows of a joined dataset that a query
  filter reads, and the query associates an aggregate of that home by a dimension across
  the fanning hop
- **THEN** that home row counts once per cell it reaches, by executed values

#### Scenario: Model-level filters apply before numbering
- **WHEN** a keyless home model carries a model-level filter and the query associates an
  aggregate of that home across a fanning hop
- **THEN** only the rows passing the filter contribute, each once per cell it reaches,
  by executed values

#### Scenario: The row identity renders on every dialect
- **WHEN** a keyless-home association query is rendered for every supported dialect
- **THEN** each statement numbers the home rows with the dialect's accepted window
  syntax, executed on the in-process and locally runnable engines

#### Scenario: A nullable unique column preserves each associated row
- **WHEN** an aggregate associates over a fanning dimension, the home model has no primary
  key, and two real home rows have NULL in a standalone unique column
- **THEN** both home rows contribute once per cell they reach, even when a home row
  matches multiple joined rows in the cell, on SQLite and DuckDB

#### Scenario: A numbered home determines row-valued parameters
- **WHEN** the same home supplies both the value and weight for an associated weighted
  average
- **THEN** each cell's average uses the distinct home rows that reach it and their own
  weights, in default and explicit association modes

#### Scenario: A home with a primary key associates by it
- **WHEN** an aggregate associates over a home declaring a primary key and a standalone
  unique column holding NULLs
- **THEN** the home rows are deduplicated by the primary key without numbering, and
  every row with a NULL unique value still contributes, by executed values on SQLite and
  DuckDB
