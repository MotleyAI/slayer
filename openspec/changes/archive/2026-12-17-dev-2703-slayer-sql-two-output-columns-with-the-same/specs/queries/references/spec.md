## ADDED Requirements

### Requirement: An alias may equal another entry's field name
A query SHALL run when the alias of one dimension or time-dimension entry equals the field name of another
dimension or time-dimension entry, and when two such entries spell one value in two ways, whatever its metrics,
filters and order. It SHALL return the rows it returns when the alias is replaced by a name no entry shares, with
only that result key renamed, and each of the two entries SHALL keep its own column and values. Its result keys
SHALL be the ones the same entries have in a query without transforms. A name SLayer makes up to tell two columns
of an intermediate relation apart SHALL NOT appear in a result key or in a stage's column names. This requirement
SHALL NOT admit two entries that declare the same alias, nor a stage read by name whose entries flatten to one
column name (see "A later stage reads a stage by its name and keeps its column names"): both stay refused with
`NameCollisionError`.
The scenarios read datasets `orders` (fields `status`, `amount`, `created_at`) and `customers` (fields `region`,
`tier`), joined by the relationship `orders_to_customers` from `orders` to `customers`.

#### Scenario: An alias equal to a field name, under a transform and a second dataset's aggregate
- **WHEN** a query has dimensions `orders.status` and `customers.region` aliased `status`, a time dimension `orders.created_at` by day, and metrics `cumsum(sum(orders.amount))` and `max(customers.tier)`, on DuckDB and on SQLite
- **THEN** it runs, its first two result keys are `orders.status` and `status`, the `status` column holds regions, and its rows equal those of the same query with the alias `r`, the key `r` read as `status`

#### Scenario: An alias equal to a field name, under a shifted metric
- **WHEN** a query has dimensions `orders.status` and `customers.region` aliased `status`, a time dimension `orders.created_at` by month, and the metric `time_shift(sum(orders.amount), -1)`
- **THEN** it runs and its rows equal those of the same query with the alias `r`, the key `r` read as `status`

#### Scenario: A time dimension's alias and a dimension's field name
- **WHEN** a query has the dimension `orders.status`, a time dimension `orders.created_at` by month aliased `status`, and the metric `time_shift(sum(orders.amount), -1)`; and again when a query has the dimension `customers.region` aliased `created_at`, a time dimension `orders.created_at` by month, and the same metric
- **THEN** each runs and its rows equal those of the same query with the alias `r`, the key `r` read as the alias it replaced

#### Scenario: One value spelled twice
- **WHEN** a query has dimensions `customers.tier` and `orders.orders_to_customers.tier`, a time dimension `orders.created_at` by month, and the metric `time_shift(sum(orders.amount), -1)`
- **THEN** it runs, its result keys start with `customers.tier` and `orders.orders_to_customers.tier`, both columns hold the same value in every row, and its other columns equal those of the same query with the dimension `customers.tier` alone

#### Scenario: The same query as a SLayer SQL statement
- **WHEN** `SELECT orders.status, customers.region AS status, date_trunc('day', orders.created_at), cumsum(sum(orders.amount)), max(customers.tier) GROUP BY 1, 2, 3` runs
- **THEN** it runs, its first two columns are `status` and `status_1`, and the query it converts to generates the SQL of the first scenario's query

#### Scenario: A named stage with the two entries stays refused
- **WHEN** the first scenario's query is given the name `s` and read by a later stage `count(s.*)`
- **THEN** it fails with `NameCollisionError` naming `orders.status` and `status` and suggesting an alias
