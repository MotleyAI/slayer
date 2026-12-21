## MODIFIED Requirements

### Requirement: DST resolves by the Postgres rule

Converting a naive value from a zone SHALL read a wall-clock time skipped by a forward transition with the offset before the transition, and a wall-clock time repeated by a backward transition as its later occurrence. This SHALL hold on SQLite, DuckDB, Postgres and Oracle; on BigQuery, Snowflake, SQL Server, Trino and Presto the engine's own rule applies.

#### Scenario: A skipped time
- **WHEN** a `DateTime` field with `time_zone: America/New_York` holds 2025-03-09 02:30 and a query with `time_zone: UTC` lists it
- **THEN** it is 2025-03-09 07:30

#### Scenario: A repeated time
- **WHEN** it holds 2024-11-03 01:30 under the same query
- **THEN** it is 2024-11-03 06:30

#### Scenario: A 25-hour day
- **WHEN** hourly instants from 2024-11-02 00:00Z to 2024-11-05 00:00Z are bucketed by day under `time_zone: America/New_York`
- **THEN** the 2024-11-03 bucket holds 25 hours of rows

#### Scenario: Skipped and repeated times on Oracle
- **WHEN** the skipped-time and repeated-time scenarios run on Oracle 18c, 21c and 23ai
- **THEN** they return 2025-03-09 07:30 and 2024-11-03 06:30, and neither query fails

### Requirement: Zone conversion renders on every Tier-1 dialect

Zone conversion SHALL render on every Tier-1 dialect and on Spark, for naive and instant fields, with literals, custom-granularity origins, spine bounds and window bounds rendered in the converted value's type (BigQuery `DATETIME`, ClickHouse `DateTime64(6, Q)`, Spark `TIMESTAMP_NTZ`, Oracle a `TIMESTAMP` without a zone). On SQL Server, a zone with no Windows equivalent SHALL fail with a typed error naming it. On MySQL, a zone the server cannot resolve SHALL fail with a typed error naming it and the remedy (loading the time-zone tables) before the statement runs; the check SHALL go through the engine's database client once per zone and client. On SQLite, malformed stored text SHALL read as NULL. On Spark a converted value SHALL NOT depend on the session's time zone. Athena SHALL convert as Presto does. Any other Tier-2 dialect SHALL fail with a typed error only when a conversion is needed.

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
#### Scenario: Executed on Oracle
- **WHEN** the scenario data runs on Oracle 18c, 21c and 23ai, `paid_at` a `TIMESTAMP WITH TIME ZONE` column, under a session zone of `Asia/Kolkata`
- **THEN** the local-day and DST scenarios return the same values as on DuckDB, every timestamp returned without a zone
