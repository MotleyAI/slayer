## MODIFIED Requirements

### Requirement: Custom buckets are origin-anchored

A custom granularity's bucket boundaries SHALL be `origin + k × multiple × base` for every integer k (calendar arithmetic for month-family bases), and the bucket of an instant SHALL be the last boundary at or before it, including instants before the origin. A DATE value SHALL be bucketed as the instant at its midnight. The bucket SHALL be identical on every Tier-1 dialect.

#### Scenario: Fiscal year

- **WHEN** a query groups `orders` by `order_date` at `fiscal_year` with `sum(amount)`
- **THEN** the rows are 2023-04-01: 10, 2024-04-01: 50, 2025-04-01: 40

#### Scenario: Mid-month origin

- **WHEN** rows dated 2025-03-10 and 2025-03-15 are grouped at `billing_month`
- **THEN** their buckets are 2025-02-15 and 2025-03-15

#### Scenario: Before the origin and multi-week steps

- **WHEN** rows dated 2024-12-30, 2025-01-19 and 2025-01-20 are grouped at `sprint`
- **THEN** their buckets are 2024-12-23, 2025-01-06 and 2025-01-20

#### Scenario: Sub-hour buckets

- **WHEN** TIMESTAMP rows at 10:07 (1), 10:14 (2), 10:15 (4) and 10:44 (8) of one day are grouped at `quarter_hour` with `sum`
- **THEN** the rows are 10:00: 3, 10:15: 4, 10:30: 8

#### Scenario: Server dialects agree

- **WHEN** the four scenarios above run on PostgreSQL, MySQL, MariaDB, ClickHouse and SQL Server over DATE- and TIMESTAMP-typed columns
- **THEN** each returns the same buckets as SQLite and DuckDB
