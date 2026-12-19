## MODIFIED Requirements

### Requirement: Every Tier-1 database holds a time of day

A time of day SHALL be held as the database's own time-of-day type at microsecond precision on DuckDB, PostgreSQL, MySQL, SQL Server, Trino, Snowflake, BigQuery and Redshift; as ISO text `HH:MM:SS.ffffff` on SQLite, where a stored value is read by the rule SQLite's date and timestamp text is read by; and as the database's own time-of-day type with six fractional digits on ClickHouse. Each construct of this capability SHALL yield the same value on every one of them. MariaDB SHALL behave as MySQL. Any other Tier-2 database SHALL keep the cast it renders before this change for the literal and the cast, and SHALL refuse `current_time()` and the time parts of a time of day at plan time unless it translates them.

#### Scenario: One value everywhere
- **WHEN** the dimensions `TIME '10:30:00.123456'`, `CAST('10:30:00' AS TIME)` and `date_part('hour', TIME '10:30:00')` run on each Tier-1 database
- **THEN** they yield 10:30:00.123456, 10:30:00 and 10 on every one

#### Scenario: SQLite text
- **WHEN** a `Time` field on SQLite reads a text column holding `09:30:00` and `17:00:00.250`
- **THEN** the dimension returns the times of day 09:30:00 and 17:00:00.25, and `min` of the field is 09:30:00
