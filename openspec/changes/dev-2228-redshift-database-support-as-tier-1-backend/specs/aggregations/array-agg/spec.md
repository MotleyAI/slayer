## MODIFIED Requirements

### Requirement: ARRAY_AGG runs where the database can hold its value

`ARRAY_AGG` SHALL return SQL's value per the requirements above on DuckDB, Postgres, Trino, Presto, Snowflake, Spark, Databricks and Redshift; on Redshift a list too large for the database SHALL fail as `models/list-columns` "Redshift fails a list it cannot build" defines. It SHALL fail at plan time, with a typed error naming `ARRAY_AGG`, the database and `collect(x)` as the list aggregate that runs there, on ClickHouse (whose lists cannot be NULL), on BigQuery (whose lists hold no NULL element and cannot be NULL) and on every database without lists: SQLite, MySQL, MariaDB, SQL Server and Oracle.

#### Scenario: Same value on every supporting database
- **WHEN** a query grouped by `region` measuring `ARRAY_AGG(DISTINCT status ORDER BY status)`, `ARRAY_AGG(status)` and `ARRAY_AGG(status) FILTER (WHERE amount > 45)` runs on DuckDB, Postgres, Trino, Presto, Snowflake, Spark 3.5, Spark 4 and Redshift
- **THEN** every database returns for N `['open', 'paid', NULL]`, a four-element list with one NULL, and NULL

#### Scenario: Refused on ClickHouse and BigQuery
- **WHEN** a query on a ClickHouse datasource, and one on a BigQuery datasource, measures `ARRAY_AGG(DISTINCT status)`
- **THEN** each fails at plan time naming `ARRAY_AGG`, the database and `collect(status)`

#### Scenario: Refused without lists
- **WHEN** a query on a SQLite datasource measures `ARRAY_AGG(status)`
- **THEN** it fails at plan time naming `ARRAY_AGG`, SQLite and `collect(status)`

#### Scenario: Spark keeps NULL elements
- **WHEN** a query filtered to region N measures `ARRAY_AGG(status ORDER BY placed DESC)` and `ARRAY_AGG(DISTINCT status ORDER BY status NULLS FIRST)` on Spark 3.5 and on Spark 4
- **THEN** both return `['open', NULL, 'paid', 'paid']` and `[NULL, 'open', 'paid']`, although Spark's own `array_agg` drops NULL inputs

#### Scenario: Databricks renders the Spark SQL
- **WHEN** `ARRAY_AGG(DISTINCT status ORDER BY status)` is rendered for Databricks
- **THEN** it renders the SQL Spark runs, with no plan-time refusal
