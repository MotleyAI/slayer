## MODIFIED Requirements

### Requirement: Zone conversion renders on every Tier-1 dialect

Zone conversion SHALL render on SQLite, DuckDB, Postgres, MySQL, MariaDB, ClickHouse, SQL Server, Trino, Presto, Snowflake, BigQuery and Spark, for naive and instant fields, with literals, custom-granularity origins, spine bounds and window bounds rendered in the converted value's type (BigQuery `DATETIME`, ClickHouse `DateTime64(6, Q)`, Spark `TIMESTAMP_NTZ`). On SQL Server, a zone with no Windows equivalent SHALL fail with a typed error naming it. On MySQL, a zone the server cannot resolve SHALL fail with a typed error naming it and the remedy (loading the time-zone tables) before the statement runs; the check SHALL go through the engine's database client once per zone and client. On SQLite, malformed stored text SHALL read as NULL. On Spark a converted value SHALL NOT depend on the session's time zone. Athena SHALL convert as Presto does. Any other Tier-2 dialect SHALL fail with a typed error only when a conversion is needed.

#### Scenario: Emission per dialect
- **WHEN** a query with `time_zone: America/New_York` buckets, filters and windows `ordered_at` and `paid_at` and is rendered for each Tier-1 dialect
- **THEN** each rendering is valid for that dialect and converts each read once

#### Scenario: Executed on Postgres
- **WHEN** the scenario data runs on Postgres (`timestamp` and `timestamptz`) under a session zone of `Asia/Kolkata`
- **THEN** the local-day and DST scenarios return the same values as on DuckDB

#### Scenario: Executed on Trino and Presto
- **WHEN** the scenario data runs on Trino and on Presto (`timestamp` and `timestamp with time zone`)
- **THEN** the local-day scenarios and the 25-hour day return the same values as on DuckDB, and a skipped or repeated New York wall-clock time reads as the instant one of its two offsets gives it

#### Scenario: MySQL without time-zone tables
- **WHEN** a MySQL server without loaded time-zone tables runs a query with `time_zone: America/New_York`
- **THEN** it fails before the statement runs with the typed error naming the zone and the remedy, and a second query with the same zone on the same engine costs no further check

#### Scenario: Unmapped SQL Server zone
- **WHEN** a query with a zone absent from the Windows mapping is rendered for SQL Server
- **THEN** rendering fails with the typed error naming the zone

#### Scenario: Tier-2 fails only when converting
- **WHEN** queries with `time_zone: UTC` run on a Tier-2 dialect other than Spark and Athena, one reading `ordered_at` and one reading only `local_slot` and `order_day`
- **THEN** the first fails with the typed error and the second runs

#### Scenario: Executed on Spark
- **WHEN** the scenario data runs on Spark 3.5 and on Spark 4 (`TIMESTAMP_NTZ` for `ordered_at`, `TIMESTAMP` for `paid_at`) on a server whose session zone is `Asia/Kolkata`
- **THEN** the local-day and DST scenarios return the same values as on DuckDB

#### Scenario: Databricks fails when converting
- **WHEN** a query with `time_zone: UTC` on a Databricks datasource reads `ordered_at`
- **THEN** it fails with the typed error naming the conversion and Databricks

## ADDED Requirements

### Requirement: A Spark TIMESTAMP column is an instant

Ingestion, drift validation and a statement's column-type probe SHALL type a Spark `TIMESTAMP` or `TIMESTAMP_LTZ` column as `DateTimeTz` and a `TIMESTAMP_NTZ` column as `DateTime`. A stored field SHALL keep its stored type (`models/stored-format` › The format-freeze corpus loads with no migration); a stored `DateTime` field whose `db_type` is `TIMESTAMP` or `TIMESTAMP_LTZ` on a Spark datasource SHALL hold instants, converted as an instant under a zone, and SHALL NOT be drift. A naive timestamp SLayer itself produces on Spark — a literal, a cast, a bucket, a spine value, a converted read — SHALL be a `TIMESTAMP_NTZ`. Databricks SHALL type these columns as it did before this change.

#### Scenario: Ingested types
- **WHEN** a Spark table with a `TIMESTAMP` column `paid_at` and a `TIMESTAMP_NTZ` column `ordered_at` is ingested
- **THEN** `paid_at` is `DateTimeTz` and `ordered_at` is `DateTime`

#### Scenario: A stored field keeps its type and converts as an instant
- **WHEN** a dataset stored before this change, in the current format and in a 2.3 store, types `paid_at` as `DateTime` with `db_type: TIMESTAMP` on a Spark datasource, and a query with `time_zone: America/New_York` buckets it by day
- **THEN** the loaded field is `DateTime` in both stores, the stored document is unchanged, the read is converted as an instant, and drift validation reports no finding for it

#### Scenario: A query without a zone is unchanged
- **WHEN** a query with no `time_zone` groups by `paid_at` on Spark
- **THEN** it emits the SQL it emitted when the field was typed `DateTime`

#### Scenario: Databricks is unchanged
- **WHEN** a Databricks table with a `TIMESTAMP` column is ingested
- **THEN** the field has the type it had before this change
