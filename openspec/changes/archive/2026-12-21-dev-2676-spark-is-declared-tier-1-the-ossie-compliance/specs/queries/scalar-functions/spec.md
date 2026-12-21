## MODIFIED Requirements

### Requirement: One meaning on every Tier-1 dialect

Every Mode-B scalar function SHALL return the same value for the same inputs on SQLite, Postgres, DuckDB, MySQL, MariaDB, ClickHouse, SQL Server, Trino, Presto, Snowflake, BigQuery and Spark. Where the databases disagree on an edge case — NULL arguments, out-of-range positions, empty strings, negative counts — the meaning SHALL be the value Postgres returns. Every function in the library SHALL be verified by execution on every Tier-1 dialect.

#### Scenario: Every library function is covered on every dialect

- **WHEN** a scalar function is in the Mode-B library
- **THEN** the per-dialect test matrix holds executed cases for it on every Tier-1 dialect, and a function without cases fails the test suite

#### Scenario: Postgres edge case is the meaning

- **WHEN** a dimension is `left(code, -2)` over a row holding `'ABCDE'`
- **THEN** it yields `'ABC'` on every Tier-1 dialect

#### Scenario: Presto keeps the meaning where its functions differ

- **WHEN** the dimensions `regexp_count(code, 'a')`, `concat_ws('-', word, NULL, code)`, `log(2, 8)`, `round(1250, -2)`, `trunc(2.5, 38)` and `try_cast(2.5 AS INT)` run on Presto
- **THEN** they yield the values Postgres returns, though Presto has no `regexp_count`, `concat_ws` or two-argument `log`, rounds no integer to negative digits, and cannot parse the BIGINT minimum as a literal
