## MODIFIED Requirements

### Requirement: A producer is emitted once per statement

A producer — an aggregate that needs its own rows, compiled as one planned body over one set of rows — SHALL be
emitted once per statement and read from every plan that reads it, wherever that plan is rooted. Its identity SHALL
NOT depend on how the field filters it inherits were written — a `date_range`, one filter string joining conjuncts
with `AND`, or separate filters — nor on which plan handed them to it. A row restriction written on an aggregate
(`FILTER (WHERE c)`) SHALL stay that aggregate's own, never merged with an equal query filter. Sharing a producer
SHALL NOT change any result.

#### Scenario: Read by the outer plan and by a producer inside it

- **WHEN** a query with population `customers`, dimension `customers.region`, metric `count(customers.*)` and filter
  `orders.amount > avg(orders.amount, partition_by=CASE WHEN sum(orders.amount, partition_by=orders.status) > 250 THEN 1 ELSE 0 END)`
  is compiled on SQLite and on DuckDB
- **THEN** the statement holds exactly one CTE computing `sum(orders.amount)` by `orders.status`
- **AND** both the outer plan's filter and the `avg` producer read that CTE
- **AND** executing it returns the same rows as before this change

#### Scenario: Keyed through a dimension alias

- **WHEN** a query with dimensions `customers.region` and `band` =
  `CASE WHEN sum(orders.amount, partition_by=customers.region) > 250 THEN 1 ELSE 0 END`, metrics
  `orders.total_revenue` and `returns.total_returns`, and filter `orders.amount > avg(orders.amount, partition_by=band)`
  is compiled on SQLite and on DuckDB
- **THEN** the statement holds exactly one CTE computing `sum(orders.amount)` by `customers.region`
- **AND** executing it returns the same rows as before this change

#### Scenario: A partitioned aggregate in a dimension beside a cross-dataset metric

- **WHEN** over the shop seed (`orders`, `customers`, model metric `revenue_per_customer`) a query without a population
  has dimension `iif(sum(orders.amount, partition_by=orders.status) > 100, 'h', 'l')`, time dimension
  `orders.created_at` by day with `date_range` `["2024-02"]`, metric `revenue_per_customer`, and an `inner`
  extension relationship from `orders.customer_id` to `customers.id`, compiled on SQLite and on DuckDB
- **THEN** the statement holds exactly one CTE computing `sum(orders.amount)` by `orders.status`, and no two CTEs
  with the same definition
- **AND** executing it returns `h`, 2024-02-14, 120 and `l`, 2024-02-02, 12

#### Scenario: The range written three ways

- **WHEN** the same query runs without the extension relationship, with its range written as the `date_range`, as
  the one filter string `orders.created_at >= '2024-02-01' and orders.created_at < '2024-03-01'`, and as those two
  bounds in separate filters
- **THEN** each statement holds exactly one CTE computing `sum(orders.amount)` by `orders.status`
- **AND** the three return the same rows

#### Scenario: Read through another producer route

- **WHEN** `sum(orders.amount, partition_by=orders.status)` is read by a dimension and also by an order key, by a
  ranked metric, by a windowed metric, or by a time-shifted metric of the same filtered query
- **THEN** each statement holds exactly one CTE computing it over one set of rows

#### Scenario: A FILTER restriction equal to a query filter

- **WHEN** a query filters `orders.status = 'paid'` and measures an aggregate carrying
  `FILTER (WHERE orders.status = 'paid')` beside a partitioned aggregate without one
- **THEN** the restricted aggregate keeps its restriction, the other reads every row the query filter keeps, and
  every value equals the one before this change

### Requirement: Each distinct relation is emitted once per statement
A generated statement SHALL hold no two CTEs with the same definition — the same body, column list and quoting, once
the CTEs each reads are themselves shared. Definitions SHALL be compared as the built statement holds them — the
statement handed to rendering, the type probe and EXPLAIN — so every rewrite of a CTE body made while building it
precedes the comparison. Every place that needs such a relation SHALL read the one CTE emitted for it:
the other CTEs and the final select alike. A relation's references SHALL be rebound by SQL scoping, so a derived table,
alias or nested definition that shadows a CTE name is never redirected. A recursive CTE is never shared. A stage
relation survives in place of a non-stage twin. Sharing SHALL NOT change any executed value, response warning,
reported stage or result key.

#### Scenario: Two producers over the same rows share their row relation
- **WHEN** a query by `account_snapshots.customer_id` selects `avg` and `count` of a `last` and `sum` of a `first`, each partitioned by `account_id` and `customer_id`
- **THEN** the emitted SQL holds one relation grouping `account_snapshots` by `account_id` and `customer_id`, read by both pick producers, and every value is unchanged

#### Scenario: Nested producers share their row supply
- **WHEN** a nested second-order metric over two datasets' constituents supplies its constituents' cells
- **THEN** the emitted SQL holds one cell-union relation and one host-row relation for that grain, and every value is unchanged

#### Scenario: A spine stage's row-supply branch shares the stage's host rows
- **WHEN** a downstream stage filters over a spine stage whose rows are supplied by its population's in-frame cells
- **THEN** the emitted SQL holds one relation of the host's grouped rows over the spine, and every value is unchanged

#### Scenario: The unit row is emitted once
- **WHEN** a dimensionless query nests a producer that is itself dimensionless
- **THEN** the emitted SQL holds one unit-row relation

#### Scenario: A shift with no frame to move reads the base relation
- **WHEN** a self-joined `time_shift` runs with no frame bound to move
- **THEN** the emitted SQL holds no shifted relation equal to the base relation; the self-join reads the base relation on both sides, and every value is unchanged

#### Scenario: Equal definitions from separate sources share one relation
- **WHEN** one query-backed model is read by two stages, or two stages have equal definitions
- **THEN** the emitted SQL holds one relation per distinct definition, and the result rows and keys are unchanged

#### Scenario: A chain of equal relations collapses bottom-up
- **WHEN** two relations are equal and two others are equal once each reads its own one of the first pair
- **THEN** the emitted SQL holds one of each pair, the survivor of the second reading the survivor of the first

#### Scenario: Equal bodies under different column lists stay separate
- **WHEN** two CTEs have equal bodies but different column lists
- **THEN** both are emitted

#### Scenario: A shadowing name is never redirected
- **WHEN** a CTE body uses a derived table, alias or nested definition spelled like a shared CTE's dropped twin
- **THEN** that local name keeps its binding, and the statement parses and runs on every Tier-1 dialect

#### Scenario: The final select reads a shared relation
- **WHEN** the final select reads a relation whose equal twin was emitted earlier
- **THEN** the final select reads the twin, and no dropped name is bound anywhere in the statement

#### Scenario: Relations equal only once an untrusted hop is read through its distinct projection
- **WHEN** two CTEs of one statement differ only in how they spell a restriction to rows matched across an untrusted
  hop, and reading that hop through its distinct projection gives both the same body
- **THEN** the built statement holds one of them, read by every place that read either
