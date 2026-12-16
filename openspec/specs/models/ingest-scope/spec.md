# models/ingest-scope Specification

## Purpose
Which of a database's schemas ingestion and the schema-drift check read: every user schema in scope, and never the database's own system schemas.

## Requirements

### Requirement: A database's own system schemas are never ingested or drift-checked

Ingestion SHALL NOT ingest a database's own system schemas, whether `all_schemas` lists them, a request names them or the persisted `schema_name` names them, and the schema-drift check SHALL NOT read them. Under `all_schemas` they SHALL be left out silently; a requested or persisted one SHALL be reported as a skipped schema with the reason that a system schema is never ingested. Each database's system schemas are:

- Postgres and Redshift: `information_schema`, `pg_catalog`, `pg_toast`, and every `pg_temp_<n>` / `pg_toast_temp_<n>`
- MySQL and MariaDB: `mysql`, `sys`, `information_schema`, `performance_schema`
- SQL Server: `INFORMATION_SCHEMA`, `sys`
- ClickHouse: `system`, `information_schema`, `INFORMATION_SCHEMA`
- Snowflake: `INFORMATION_SCHEMA`
- Oracle: `SYS`, `SYSTEM`
- DuckDB: `information_schema`, `pg_catalog`, and every schema of its `system` and `temp` catalogs
- Trino, Presto, Athena, Databricks and BigQuery: `information_schema`
- SQLite and Spark: none

A schema SHALL be taken for a system schema only when the database itself resolves its name to one: when the database's own name equality (see `models/table-names`) compares its name equal to a system schema's, except that a name the database reserves in every case (`information_schema` and `performance_schema` on MySQL and MariaDB; every system schema on SQL Server, DuckDB, Trino, Presto, Athena, Databricks and BigQuery) matches in any case. A catalog SHALL be taken for a system catalog by the same equality. A user schema named like another database's system schema, or like a system schema of its own database in a case the database keeps distinct, SHALL be ingested.

#### Scenario: All schemas on ClickHouse leaves out the server's own databases
- **WHEN** a ClickHouse datasource is ingested with `all_schemas=True`
- **THEN** no dataset's `sql_table` names the `system`, `information_schema` or `INFORMATION_SCHEMA` database

#### Scenario: A ClickHouse user database named like a system one is ingested
- **WHEN** a ClickHouse server holds user databases `System` and `system.x`, each with a table, and the datasource is ingested with `all_schemas=True`
- **THEN** both databases' tables are ingested

#### Scenario: A requested ClickHouse system database is skipped
- **WHEN** a ClickHouse datasource is ingested with `schemas=['system']`
- **THEN** no dataset is created from it, and the result lists `system` among the skipped schemas with the reason that a system schema is never ingested

#### Scenario: A quoted request keeps its case on ClickHouse
- **WHEN** a ClickHouse datasource is ingested with `schemas=['"System"']` and user database `System` holds a table
- **THEN** that table is ingested

#### Scenario: Another database's system names are user schemas on Postgres
- **WHEN** a Postgres database holds user schemas `system`, `mysql` and `sys`, each with a table, and the datasource is ingested with `all_schemas=True`
- **THEN** all three schemas' tables are ingested

#### Scenario: A MySQL system schema is skipped in any case
- **WHEN** a MySQL datasource is ingested with `schemas=['INFORMATION_SCHEMA']` or `schemas=['PERFORMANCE_SCHEMA']`
- **THEN** no dataset is created from it, and the result lists it among the skipped schemas

#### Scenario: A MySQL user database differing in case from a system one is ingested
- **WHEN** a MySQL server with `lower_case_table_names=0` holds a user database `SYS` with a table, and the datasource is ingested with `all_schemas=True`
- **THEN** that table is ingested, and nothing is ingested from `sys`, `mysql`, `information_schema` or `performance_schema`

#### Scenario: A MySQL system schema in another case on a case-insensitive server is skipped
- **WHEN** a MySQL server with `lower_case_table_names=1` is ingested with `schemas=['SYS']`, or with `schemas=['MYSQL']`
- **THEN** no dataset is created from it, and the result lists it among the skipped schemas with the reason that a system schema is never ingested

#### Scenario: A SQL Server system schema is skipped in any case
- **WHEN** a SQL Server datasource is ingested with `schemas=['Sys']`
- **THEN** no dataset is created from it, and the result lists it among the skipped schemas

#### Scenario: The drift check never reads a system default schema
- **WHEN** a datasource's persisted `schema_name` is a system schema of its database (`system` on ClickHouse) and `validate_datasets` runs
- **THEN** no table of that schema is read, while a model whose `sql_table` names a user schema `"system.x"` is still checked

#### Scenario: A system schema name in an attached user catalog on DuckDB
- **WHEN** a DuckDB connection has user catalog `Other` attached, with a user schema `sys` holding a table, and is ingested with `all_schemas=True`
- **THEN** that table is ingested, while no schema of DuckDB's `system` or `temp` catalogs is

#### Scenario: A Spark user database named information_schema is ingested
- **WHEN** a Spark server holds user databases `slayer` and `information_schema` (created as `INFORMATION_SCHEMA`), each with a table, and the datasource is ingested with `all_schemas=True`, then with `schemas=['information_schema']`, then with `schemas=['INFORMATION_SCHEMA']`
- **THEN** each ingest creates a dataset from the `information_schema` table with `sql_table` `information_schema.<table>`, its columns and their types; the result lists no skipped schema; and a query on that dataset returns the table's rows

#### Scenario: The drift check reads a Spark default database named information_schema
- **WHEN** a Spark datasource's persisted `schema_name` is `information_schema`, a user database holding a table with a dataset's columns, and `validate_datasets` runs
- **THEN** that table is read and no drift is reported for the dataset

### Requirement: Oracle's maintained users are never listed for ingestion

On Oracle, whose schemas are its users, `all_schemas` SHALL leave out every user Oracle marks as Oracle-maintained, and the requested-schema and drift paths SHALL skip `SYS` and `SYSTEM` by name. A request naming another Oracle-maintained user SHALL be ingested as asked.

#### Scenario: All schemas on Oracle lists no maintained user
- **WHEN** an Oracle datasource is ingested with `all_schemas=True`
- **THEN** no schema in scope is an Oracle-maintained user (`SYSTEM`, `XDB`, `OUTLN`, …), and no dataset is created from one

#### Scenario: A requested SYSTEM schema is skipped on Oracle
- **WHEN** an Oracle datasource is ingested with `schemas=['SYSTEM']`
- **THEN** no dataset is created from it, and the result lists it among the skipped schemas
