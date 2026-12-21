## MODIFIED Requirements

### Requirement: Date functions agree across dialects
Every date function, part and unit SHALL produce the same result on every Tier-1 dialect, independent of
session settings such as the first day of the week, for every value the database's precision holds (Presto holds
milliseconds). On SQLite, where a DATE / TIMESTAMP column can hold text that is not a valid date, a date function over
such a value SHALL return NULL. Presto SHALL render every date function the way Trino does, except that the epoch keeps
milliseconds, and Athena SHALL render every date function the way Presto does.

#### Scenario: Weekday independent of session settings
- **WHEN** `date_part('day_of_week', order_date)` runs on SQL Server with any `DATEFIRST` setting
- **THEN** Monday is 1 and Sunday is 7

#### Scenario: SQLite malformed stored date
- **WHEN** `date_add(order_date, 1, 'month')` runs on SQLite for a row whose `order_date` text is `'not a date'`
- **THEN** the result for that row is NULL and the query succeeds

#### Scenario: Trino sub-day offset of a DATE
- **WHEN** `date_add(order_date, 2, 'hour')` runs on Trino for a row whose `order_date` is 2024-03-01
- **THEN** the result is the TIMESTAMP 2024-03-01 02:00:00

#### Scenario: Trino ISO calendar parts
- **WHEN** `date_part('iso_year', d)` and `date_part('day_of_week', d)` run on Trino for
  2024-12-30 (a Monday in ISO week 1 of 2025)
- **THEN** the results are 2025 and 1

#### Scenario: Presto and Athena render like Trino
- **WHEN** a query using `date_add`, `date_diff` and `date_part` is rendered for a `presto` or
  `athena` datasource
- **THEN** its interval counts, date-part fields, day and second gaps, and DATE-to-TIMESTAMP
  promotion are those rendered for Trino

#### Scenario: The date-function matrix runs on Presto
- **WHEN** the live date-function matrix and scenarios run on Presto
- **THEN** every case yields the value it yields on Trino, each temporal result arriving as a date or timestamp, not as text
#### Scenario: Oracle month ends and seconds
- **WHEN** `date_add(d, 1, 'month')` runs on Oracle for a row whose `d` is 2024-01-31, and
  `date_trunc('second', ts)` for a row whose `ts` is 2024-01-15 10:30:45.9
- **THEN** the results are 2024-02-29 and the TIMESTAMP 2024-01-15 10:30:45, as on Postgres
