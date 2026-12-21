## MODIFIED Requirements

### Requirement: Every Tier-1 database holds a time of day

A time of day SHALL be held as the database's own time-of-day type at microsecond precision on DuckDB, PostgreSQL, MySQL, SQL Server, Trino, Snowflake, BigQuery and Redshift; as the database's own time-of-day type at millisecond precision on Presto, whose time type holds no finer fraction; as ISO text `HH:MM:SS.ffffff` on SQLite, where a stored value is read by the rule SQLite's date and timestamp text is read by; as ISO text `HH:MM:SS.ffffff` on Spark; and as the database's own time-of-day type with six fractional digits on ClickHouse. Each construct of this capability SHALL yield the same value on every one of them, for every value the database's precision holds. On Presto, a time-of-day literal, or a cast to a time of day of a string literal, whose fraction has a non-zero digit past the millisecond SHALL be refused at plan time with a typed error naming the literal and Presto. MariaDB SHALL behave as MySQL. Any other Tier-2 database SHALL keep the cast it renders before this change for the literal and the cast, and SHALL refuse `current_time()` and the time parts of a time of day at plan time unless it translates them; Databricks SHALL refuse them.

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

#### Scenario: One value on Spark
- **WHEN** the dimensions `TIME '10:30:00.123456'`, `CAST('10:30:00' AS TIME)` and `date_part('hour', TIME '10:30:00')` run on Spark 3.5 and on Spark 4
- **THEN** they yield 10:30:00.123456, 10:30:00 and 10 on both, and no statement names a `TIME` type

#### Scenario: Spark text
- **WHEN** a `Time` field on Spark reads a text column holding `09:30:00` and `17:00:00.250`
- **THEN** the dimension returns the times of day 09:30:00 and 17:00:00.25, `min` of the field is 09:30:00, `max` is 17:00:00.25, and the filter `>= '10:00'` keeps only the second row

#### Scenario: A timestamp cast to a time of day on Spark
- **WHEN** on Spark the dimension `CAST(ordered_at AS TIME)` reads the timestamp `2025-01-01 03:30:00.5`, and another dimension is `date_part('second', CAST(ordered_at AS TIME))`
- **THEN** they yield 03:30:00.5 and the seconds value every Tier-1 database yields for that time

#### Scenario: A timestamp cast in a daylight-saving gap on Spark
- **WHEN** on Spark 3.5 and on Spark 4, under the session zone `America/New_York`, the dimension `CAST(ordered_at AS TIME)` reads the naive timestamp `2025-03-09 02:30:45.1`
- **THEN** it yields 02:30:45.1

#### Scenario: The clock on Spark
- **WHEN** a query on Spark has the dimension `current_time()` twice
- **THEN** both cells are the same time of day, read from the query's one clock reading

#### Scenario: Non-time text on Spark
- **WHEN** a `Time` field on Spark reads a text column holding `noon`, and a query selects the field
- **THEN** the query fails with a typed error naming the column and `noon`

#### Scenario: Databricks keeps refusing
- **WHEN** a query on a Databricks datasource has the dimension `current_time()`, another `date_part('hour', starts_at)` over a `Time` field, and another `CAST('10:30:00' AS TIME)`
- **THEN** each fails at plan time with a typed error naming the construct and Databricks
