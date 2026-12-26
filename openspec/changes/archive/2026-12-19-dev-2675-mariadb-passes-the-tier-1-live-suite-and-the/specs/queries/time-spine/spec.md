## MODIFIED Requirements

### Requirement: Spine SQL is portable

The spine SHALL render on every Tier-1 dialect as a bucket series generated in SQL (never a stored table), crossed with P's distinct value combinations, with each fact's producer joined on its complete grain.

#### Scenario: Server dialects execute the spine

- **WHEN** the two-fact Jan–Jun query, and a spine query over one day at a datasource granularity `{base: minute, multiple: 15}`, run on PostgreSQL, MySQL, MariaDB, ClickHouse and SQL Server over DATE- and TIMESTAMP-typed axes
- **THEN** each returns the same rows as SQLite and DuckDB

#### Scenario: Large ranges

- **WHEN** a spine query at that 15-minute granularity spans one year on SQLite, DuckDB, PostgreSQL and MariaDB
- **THEN** it returns 35,040 rows (35,136 in a leap year) without a recursion-limit error, never fewer

#### Scenario: Generated SQL is pinned

- **WHEN** the two-fact and per-group queries are rendered for postgres, sqlite, duckdb, tsql and bigquery
- **THEN** the SQL matches recorded golden baselines
