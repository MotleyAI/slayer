## MODIFIED Requirements

### Requirement: collect runs on every database with native lists

`collect` SHALL return the same lists on Postgres, DuckDB, BigQuery, Snowflake, ClickHouse, Trino, Presto, Spark and Redshift, SHALL render on Databricks, and SHALL fail at plan time on SQLite, MySQL, MariaDB, SQL Server and Oracle. On Redshift a list too large for the database SHALL fail as `models/list-columns` "Redshift fails a list it cannot build" defines.

#### Scenario: Mixed NULL inputs on every backend
- **WHEN** the per-team `collect(city)` query runs on each native-list backend
- **THEN** every backend returns team A `['Oslo']` without a NULL element

#### Scenario: Refused without native lists
- **WHEN** a query on an Oracle datasource has the measure `collect(team)`
- **THEN** it fails at plan time naming `collect` and Oracle

#### Scenario: No collected values on Spark
- **WHEN** on Spark 3.5 and on Spark 4 the per-team `collect(city)` query runs over a team whose every `city` is NULL
- **THEN** that team's value is what the same query returns on DuckDB, not Spark's own empty list where they differ
