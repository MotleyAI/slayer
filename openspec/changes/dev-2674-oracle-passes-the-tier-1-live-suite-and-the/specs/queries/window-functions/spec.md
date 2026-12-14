## MODIFIED Requirements

### Requirement: Every database runs the required windows or refuses with a typed error

On each Tier-1 database every window function of "A window function is read in every Mode B position" over `SUM`, `COUNT`, `COUNT(*)`, `AVG`, `MIN`, `MAX`, `STDDEV`, `STDDEV_POP`, `STDDEV_SAMP`, `VARIANCE`, `VAR_POP` and `VAR_SAMP`, the ranking functions and the offset functions, with no frame or with one of Ossie's three frame forms, SHALL return the value this capability defines, whether the database has the construct or not. `COUNT(DISTINCT x)`, `MEDIAN` and `PERCENTILE_CONT` under `OVER` SHALL return that value on a database that evaluates them as window functions and SHALL otherwise fail with a typed error naming the function and the database. A frame outside Ossie's three forms SHALL return its value on a database that has it and SHALL otherwise fail with a typed error naming the frame and the database; on Oracle before 21c, which has no `GROUPS` frame and no `EXCLUDE` clause, the error SHALL also name 21c. A window with no `ORDER BY` SHALL treat every row of its partition as a peer of every other; where the database cannot run it, it SHALL fail with a typed error naming the function or frame and the database. No window SHALL reach a database as SQL it rejects.

#### Scenario: The matrix
- **WHEN** the scenarios "Each ranking function", "Each offset function", "Window aggregations" and "The three listed frames" run on Postgres, MySQL, ClickHouse, SQL Server, Trino, BigQuery, Snowflake and Oracle 18c, 21c and 23ai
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

#### Scenario: An orderless window on Oracle
- **WHEN** on Oracle a raw-row query lists `orders.id` and, in turn, `RANK() OVER (PARTITION BY orders.region)`, `SUM(orders.amount) OVER (RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)` and `FIRST_VALUE(orders.region) OVER (PARTITION BY orders.region)`
- **THEN** every order carries `1`; `280`; and its own `region`

#### Scenario: Holistic window aggregates on Oracle
- **WHEN** on Oracle a raw-row query lists `orders.id` and `MEDIAN(orders.amount) OVER ()`, and another query's dimension is `COUNT(DISTINCT orders.region) OVER (ORDER BY orders.id)`
- **THEN** every order of the first carries `40`, and the second fails with a typed error naming `COUNT(DISTINCT …)` and Oracle, before any SQL is run

#### Scenario: A frame Oracle 18c lacks
- **WHEN** a query's dimension is `SUM(orders.amount) OVER (ORDER BY orders.id GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW)` on Oracle 18c, 21c and 23ai
- **THEN** on 18c it fails with a typed error naming the `GROUPS` frame, Oracle and 21c, before any SQL is run, and on 21c and 23ai it returns the value it returns on DuckDB
