## MODIFIED Requirements

### Requirement: Time bounds render on every Tier-1 dialect

The SQL emitted for time-point comparisons, `date_range` bounds and `date_trunc` buckets in expressions SHALL render on every Tier-1 dialect (SQLite, DuckDB, Postgres, MySQL, MariaDB, ClickHouse, BigQuery, Snowflake, T-SQL, Trino, Presto, Spark, Redshift) as valid SQL that compares against the resolved bounds.

#### Scenario: Emission per dialect

- **WHEN** a query with `date_range: "2025-Q1"`, the filter `ts > 'last 6 hours'` and the filter `date_trunc('month', ts) = date_trunc('month', shipped_at)` is rendered for each Tier-1 dialect
- **THEN** each rendering is valid for that dialect and compares against `2025-01-01`, `2025-04-01` and the resolved sub-day bound
