## MODIFIED Requirements

### Requirement: Zone conversion renders on every Tier-1 dialect

Zone conversion SHALL render on SQLite, DuckDB, Postgres, MySQL, MariaDB, ClickHouse, SQL Server, Trino, Presto, Snowflake, BigQuery and Redshift, for naive and instant fields, with literals, custom-granularity origins, spine bounds and window bounds rendered in the converted value's type (BigQuery `DATETIME`, ClickHouse `DateTime64(6, Q)`). On SQL Server, a zone with no Windows equivalent SHALL fail with a typed error naming it. On MySQL, a zone the server cannot resolve SHALL fail with a typed error naming it and the remedy (loading the time-zone tables) before the statement runs; the check SHALL go through the engine's database client once per zone and client. On SQLite, malformed stored text SHALL read as NULL. Athena SHALL convert as Presto does. Any other Tier-2 dialect SHALL fail with a typed error only when a conversion is needed.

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
- **WHEN** queries with `time_zone: UTC` run on a Tier-2 dialect other than Athena, one reading `ordered_at` and one reading only `local_slot` and `order_day`
- **THEN** the first fails with the typed error and the second runs
