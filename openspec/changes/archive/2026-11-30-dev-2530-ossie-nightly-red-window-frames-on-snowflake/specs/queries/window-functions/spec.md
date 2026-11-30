## MODIFIED Requirements

### Requirement: NULL sorts as the largest value in a window's ordering

In Mode B, an order item of a window that omits `NULLS FIRST` and `NULLS LAST` SHALL place NULL as the largest value — last for `ASC`, first for `DESC` — and an item that states a placement SHALL have it, on every database and whatever its session's default NULL ordering. This SHALL hold for a field's portable `sql`, an `OSSIE_SQL_2026` entry, a document's `ANSI_SQL` entry read as Mode B, a metric's `expression` and query text. Placing NULLs SHALL NOT change which rows are peers of one another. A window in a datasource-dialect entry or in a field's `filter` SHALL keep the database's own placement. Where a database cannot give an item its placement, the query SHALL fail with a typed error naming the item and the database rather than place NULLs differently.

#### Scenario: The default placement
- **WHEN** a raw-row query lists `scores.id` with `ROW_NUMBER() OVER (ORDER BY scores.score)` and with `ROW_NUMBER() OVER (ORDER BY scores.score DESC)`, on every Tier-1 database
- **THEN** scores `1`, `2`, `3` carry `2, 3, 1` and `2, 1, 3`

#### Scenario: A stated placement
- **WHEN** a raw-row query lists `scores.id` with `ROW_NUMBER() OVER (ORDER BY scores.score NULLS FIRST)` and with `ROW_NUMBER() OVER (ORDER BY scores.score DESC NULLS LAST)`, on every Tier-1 database
- **THEN** scores `1`, `2`, `3` carry `3, 1, 2` and `1, 3, 2`

#### Scenario: A session default does not move NULLs
- **WHEN** a DuckDB session sets `default_null_order` to `nulls_first` and a raw-row query lists `scores.id` and `ROW_NUMBER() OVER (ORDER BY scores.score)`
- **THEN** scores `1`, `2`, `3` carry `2, 3, 1`

#### Scenario: Peers survive the placement
- **WHEN** table `ties(id, a, b)` holds `(1, NULL, NULL)`, `(2, NULL, NULL)`, `(3, 1, NULL)`, `(4, 1, 2)`, and a raw-row query lists `ties.id` with `RANK() OVER (ORDER BY ties.a, ties.b DESC)`, `DENSE_RANK() OVER (ORDER BY ties.a, ties.b DESC)`, `CUME_DIST() OVER (ORDER BY ties.a)` and `COUNT(*) OVER (ORDER BY ties.a RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)`, on every Tier-1 database
- **THEN** rows `1` to `4` carry `3, 3, 1, 2`; `3, 3, 1, 2`; `1, 1, 0.5, 0.5`; and `4, 4, 2, 2`

#### Scenario: A placement the database cannot give is refused
- **WHEN** on MySQL a raw-row query lists `SUM(scores.score) OVER (ORDER BY scores.score RANGE BETWEEN 1 PRECEDING AND CURRENT ROW)`, and another lists the same window with `ORDER BY scores.score NULLS FIRST`
- **THEN** the first fails with a typed error naming the order item and MySQL, and the second returns `10`, NULL and `5` for scores `1`, `2`, `3`; on DuckDB the first returns `10`, NULL and `5`

#### Scenario: A RANGE frame on BigQuery places NULLs through a sort key
- **WHEN** on BigQuery a raw-row query lists `scores.id` with `SUM(scores.score) OVER (ORDER BY scores.score)`, with `SUM(scores.score) OVER (ORDER BY scores.score DESC RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)` and with `SUM(scores.score) OVER (ORDER BY scores.score NULLS FIRST RANGE BETWEEN 1 PRECEDING AND CURRENT ROW)`, and another lists `SUM(scores.score) OVER (ORDER BY scores.score RANGE BETWEEN 1 PRECEDING AND CURRENT ROW)`
- **THEN** scores `1`, `2`, `3` carry `15, 15, 5`; `10`, NULL, `15`; and `10`, NULL, `5`; the other query fails with a typed error naming the order item and BigQuery

#### Scenario: A dialect entry keeps the database's placement
- **WHEN** on DuckDB field `scores.rn_native` is the dialect entry `ROW_NUMBER() OVER (ORDER BY score DESC)` and field `scores.rn_portable` the portable expression of the same text
- **THEN** `rn_native` is `1, 3, 2` for scores `1`, `2`, `3`, DuckDB placing NULL last, and `rn_portable` is `2, 1, 3`

### Requirement: Every database runs the required windows or refuses with a typed error

On each Tier-1 database every window function of "A window function is read in every Mode B position" over `SUM`, `COUNT`, `COUNT(*)`, `AVG`, `MIN`, `MAX`, `STDDEV`, `STDDEV_POP`, `STDDEV_SAMP`, `VARIANCE`, `VAR_POP` and `VAR_SAMP`, the ranking functions and the offset functions, with no frame or with one of Ossie's three frame forms, SHALL return the value this capability defines, whether the database has the construct or not. `COUNT(DISTINCT x)`, `MEDIAN` and `PERCENTILE_CONT` under `OVER` SHALL return that value on a database that evaluates them as window functions and SHALL otherwise fail with a typed error naming the function and the database. A frame outside Ossie's three forms SHALL return its value on a database that has it and SHALL otherwise fail with a typed error naming the frame and the database. A window with no `ORDER BY` SHALL treat every row of its partition as a peer of every other; where the database cannot run it, it SHALL fail with a typed error naming the function or frame and the database. No window SHALL reach a database as SQL it rejects.

#### Scenario: The matrix
- **WHEN** the scenarios "Each ranking function", "Each offset function", "Window aggregations" and "The three listed frames" run on Postgres, MySQL, ClickHouse, SQL Server, Trino, BigQuery and Snowflake
- **THEN** each returns the values those scenarios give

#### Scenario: Value functions over RANGE frames on Snowflake
- **WHEN** on Snowflake a raw-row query lists `orders.id` and, in turn, `LAST_VALUE(orders.ordered_at) OVER (ORDER BY orders.ordered_at)`, `NTH_VALUE(orders.ordered_at, 2) OVER (ORDER BY orders.ordered_at RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)`, `NTH_VALUE(orders.ordered_at, 4) OVER (ORDER BY orders.ordered_at)`, `FIRST_VALUE(orders.ordered_at) OVER (ORDER BY orders.ordered_at RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)` and `NTH_VALUE(orders.ordered_at, 2) OVER (ORDER BY orders.ordered_at RANGE BETWEEN CURRENT ROW AND CURRENT ROW)`
- **THEN** every order carries its own `ordered_at`; `2024-01-01`; NULL for orders `1`, `4`, `7` and `2024-01-02` for the others; its own `ordered_at`; and its own `ordered_at`

#### Scenario: A frame Snowflake cannot run NTH_VALUE over is refused
- **WHEN** on Snowflake a query's dimension is `NTH_VALUE(orders.amount, 2) OVER (ORDER BY orders.amount RANGE BETWEEN 1 PRECEDING AND CURRENT ROW)`
- **THEN** it fails with a typed error naming the frame and Snowflake, before any SQL is run

#### Scenario: An orderless window on Snowflake
- **WHEN** on Snowflake and on DuckDB a raw-row query lists `orders.id` and, in turn, `RANK() OVER (PARTITION BY orders.region)`, `SUM(orders.amount) OVER (RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)` and `FIRST_VALUE(orders.region) OVER (PARTITION BY orders.region)`
- **THEN** every order carries `1`; `280`; and its own `region`

#### Scenario: An orderless window on BigQuery
- **WHEN** on BigQuery a raw-row query lists `orders.id` and, in turn, `SUM(orders.amount) OVER (RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)` and `ROW_NUMBER() OVER (PARTITION BY orders.region)`, and a query's dimension is `LAG(orders.amount) OVER ()`
- **THEN** every order carries `280`; the orders of each region carry `1` to that region's order count, each once; and the last query fails with a typed error naming `LAG` and BigQuery, before any SQL is run

#### Scenario: A holistic aggregate where the database windows it
- **WHEN** on DuckDB a raw-row query lists `orders.id` and `MEDIAN(orders.amount) OVER ()`
- **THEN** every order carries `40`

#### Scenario: A holistic aggregate where the database does not
- **WHEN** on SQLite and on Postgres a raw-row query lists `MEDIAN(orders.amount) OVER ()`, and another `COUNT(DISTINCT orders.region) OVER ()`
- **THEN** each fails with a typed error naming the function and the database
