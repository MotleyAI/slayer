## MODIFIED Requirements

### Requirement: Every Tier-1 database holds a time of day

A time of day SHALL be held as the database's own time-of-day type at microsecond precision on DuckDB, PostgreSQL, MySQL, SQL Server, Trino, Snowflake, BigQuery and Redshift; as the database's own time-of-day type at millisecond precision on Presto, whose time type holds no finer fraction; as ISO text `HH:MM:SS.ffffff` on SQLite, where a stored value is read by the rule SQLite's date and timestamp text is read by; and as the database's own time-of-day type with six fractional digits on ClickHouse. Each construct of this capability SHALL yield the same value on every one of them, for every value the database's precision holds. On Presto, a time-of-day literal, or a cast to a time of day of a string literal, whose fraction has a non-zero digit past the millisecond SHALL be refused at plan time with a typed error naming the literal and Presto. MariaDB SHALL behave as MySQL. Any other Tier-2 database SHALL keep the cast it renders before this change for the literal and the cast, and SHALL refuse `current_time()` and the time parts of a time of day at plan time unless it translates them.

#### Scenario: One value everywhere
- **WHEN** the dimensions `TIME '10:30:00.123456'`, `CAST('10:30:00' AS TIME)` and `date_part('hour', TIME '10:30:00')` run on each Tier-1 database but Presto
- **THEN** they yield 10:30:00.123456, 10:30:00 and 10 on every one

#### Scenario: Presto at millisecond precision
- **WHEN** the dimensions `TIME '10:30:00.123'`, `CAST('10:30:00' AS TIME)`, `date_part('hour', TIME '10:30:00')` and `current_time()` run on Presto
- **THEN** they yield 10:30:00.123, 10:30:00, 10 and a time of day within the instants captured before and after the query

#### Scenario: A sub-millisecond time of day is refused on Presto
- **WHEN** a query on Presto has the dimension `TIME '10:30:00.123456'` or `CAST('10:30:00.1234' AS TIME)`
- **THEN** it fails at plan time with a typed error naming the literal and Presto, on execution and dry run alike, and no SQL reaches the database

#### Scenario: SQLite text
- **WHEN** a `Time` field on SQLite reads a text column holding `09:30:00` and `17:00:00.250`
- **THEN** the dimension returns the times of day 09:30:00 and 17:00:00.25, and `min` of the field is 09:30:00
