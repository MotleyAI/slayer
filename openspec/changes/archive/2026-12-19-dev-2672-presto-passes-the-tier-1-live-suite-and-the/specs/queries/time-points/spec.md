## ADDED Requirements

### Requirement: Presto reads instants at millisecond precision
Presto holds a timestamp at millisecond precision. On Presto, a time point, a `TIMESTAMP` literal, or a cast to a timestamp of a string literal, whose fraction has a non-zero digit past the millisecond SHALL be refused at plan time with a typed error naming the value and Presto, rather than reach the server, which would truncate it. An instant SLayer writes itself — the query's "now" and the bounds it derives from it — SHALL be written at millisecond precision there. The seconds since the epoch of a timestamp SHALL keep its milliseconds.

#### Scenario: A sub-millisecond time point is refused on Presto
- **WHEN** a query on Presto filters `created_at >= '2024-01-15 10:00:00.000500'`, or has the dimension `TIMESTAMP '2024-01-15 10:00:00.123456'`
- **THEN** it fails at plan time with a typed error naming the value and Presto, on execution and dry run alike

#### Scenario: A millisecond time point runs on Presto
- **WHEN** a query on Presto filters `created_at >= '2024-01-15 10:00:00.250'` over rows created at 10:00:00.000 and 10:00:00.500
- **THEN** it keeps the 10:00:00.500 row only

#### Scenario: A relative filter runs on Presto
- **WHEN** a query on Presto filters `created_at` to the last 7 days
- **THEN** it runs, the bounds it renders hold at most three fractional digits, and it keeps the rows the same filter keeps on Trino

#### Scenario: The epoch keeps milliseconds on Presto
- **WHEN** `date_part('epoch', ts)` runs on Presto for a row whose `ts` is 2024-01-01 00:00:00.123
- **THEN** it yields 1704067200.123
