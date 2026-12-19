## MODIFIED Requirements

### Requirement: Every Tier-1 database holds a time of day

A time of day SHALL be held as the database's own time-of-day type at microsecond precision on DuckDB, PostgreSQL, MySQL, SQL Server, Trino, Snowflake and BigQuery; as ISO text `HH:MM:SS.ffffff` on SQLite, where a stored value is read by the rule SQLite's date and timestamp text is read by; as the database's own time-of-day type with six fractional digits on ClickHouse; and, on Oracle, which has no time-of-day type, as a day-time interval with six fractional digits: `INTERVAL DAY(0) TO SECOND(6)` for a stored or literal value, `INTERVAL DAY TO SECOND` for a computed one. Each construct of this capability SHALL yield the same value on every one of them. MariaDB SHALL behave as MySQL. Any other Tier-2 database SHALL keep the cast it renders before this change for the literal and the cast, and SHALL refuse `current_time()` and the time parts of a time of day at plan time unless it translates them.

#### Scenario: One value everywhere
- **WHEN** the dimensions `TIME '10:30:00.123456'`, `CAST('10:30:00' AS TIME)` and `date_part('hour', TIME '10:30:00')` run on each Tier-1 database
- **THEN** they yield 10:30:00.123456, 10:30:00 and 10 on every one

#### Scenario: SQLite text
- **WHEN** a `Time` field on SQLite reads a text column holding `09:30:00` and `17:00:00.250`
- **THEN** the dimension returns the times of day 09:30:00 and 17:00:00.25, and `min` of the field is 09:30:00

#### Scenario: Oracle interval
- **WHEN** on Oracle 18c, 21c and 23ai the dimensions `CAST('10:30' AS TIME)`, `TRY_CAST('25:00:00' AS TIME)`, `CAST(created_at AS TIME)` over a row whose `created_at` is `2024-01-15 10:30:45.5`, `CAST(TIME '10:30:00.5' AS VARCHAR)` and `current_time()` run
- **THEN** they yield 10:30:00, NULL, 10:30:45.5, `'10:30:00.5'` and a time of day between the times of day read just before and just after the query

### Requirement: Database time-of-day columns ingest as Time

Ingestion, drift validation and a statement's column-type probe SHALL type a database column of a time-of-day type without a time zone as `Time` on every Tier-1 database: `TIME`, `TIME(p)` and `TIME WITHOUT TIME ZONE`, ClickHouse `Time` and `Time64(p)`, and Oracle `INTERVAL DAY(0) TO SECOND(p)`. A time type with a time zone, and an Oracle day-time interval whose day field is wider than zero, SHALL stay `Opaque`. A stored field of another type over such a column SHALL be reported by validation as a type conflict naming both types, SHALL be left as stored by a load, and SHALL be re-typed to `Time` by a re-ingest with every other attribute unchanged, except a field that is its dataset's `default_time_dimension`, which a re-ingest SHALL leave as stored.

#### Scenario: Ingested as Time
- **WHEN** a DuckDB table with a `TIME` column and a `TIME WITH TIME ZONE` column is ingested
- **THEN** the first field is `Time` and the second `Opaque`

#### Scenario: A stored DateTime field over a TIME column
- **WHEN** a stored dataset types a field `DateTime` over a database `TIME` column, the datasets are validated, and the datasource is then re-ingested
- **THEN** validation reports a type conflict naming `DateTime` and `Time`, the stored dataset is unchanged until the re-ingest, and the re-ingest makes the field `Time` keeping its description and label

#### Scenario: A stored default time dimension over a TIME column
- **WHEN** a stored dataset's `default_time_dimension` is a `DateTime` field over a database `TIME` column, and the datasource is re-ingested
- **THEN** the re-ingest succeeds for the dataset, that field stays `DateTime`, and validation still reports the conflict

#### Scenario: Oracle intervals
- **WHEN** an Oracle table with an `INTERVAL DAY(0) TO SECOND(6)` column holding `0 09:30:00` and an `INTERVAL DAY(9) TO SECOND(6)` column is ingested, and a query selects the first field
- **THEN** the first field is `Time` and returns the time of day 09:30:00, and the second is `Opaque`
