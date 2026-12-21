## MODIFIED Requirements

### Requirement: One meaning on every database with native lists

Every list function SHALL return the same value for the same inputs on Postgres, DuckDB, BigQuery, Snowflake, ClickHouse, Trino, Presto, Spark and Redshift, and SHALL be usable in filters, dimensions and formulas like any other scalar function. Each function SHALL be verified by execution on DuckDB and on every live backend suite, and by emission on every Tier-1 dialect, on Spark and on Databricks.

#### Scenario: Every list function is covered on every dialect
- **WHEN** a list function is in the Mode-B library
- **THEN** the library matrix holds cases for it that execute on DuckDB, are refused at plan time on SQLite, and emit on every Tier-1 dialect

#### Scenario: Presto returns lists as lists
- **WHEN** the live list suite runs on Presto, its `collect` and list-valued dimensions included
- **THEN** every list cell arrives as a list of its elements, each of the element's logical type, as on Trino

#### Scenario: The list cases run on Spark
- **WHEN** the list cases and the mixed-number list cases run on a live Spark 3.5 server and a live Spark 4 server
- **THEN** every case returns the value it returns on DuckDB
