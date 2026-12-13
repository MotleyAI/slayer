## MODIFIED Requirements

### Requirement: Live names compare by the database's own name equality

Two live names — a catalog, schema or table name read from a stored `sql_table`, a typed or persisted schema spelling, or a name the database lists or reports — SHALL name one object exactly when the database compares them equal, each name first read by SLayer's identifier rule. Each database's name equality is:

- Postgres, Oracle and ClickHouse: exact
- Snowflake: exact; with `QUOTED_IDENTIFIERS_IGNORE_CASE` on for the connection, every name compared by full case folding
- SQLite and DuckDB: catalog, schema and table names compared ignoring the case of ASCII letters only
- MySQL: with `lower_case_table_names` 0, exact; with 1 or 2, database and table names compared after Unicode lower-casing
- Trino: catalog, schema and table names compared after Unicode lower-casing
- Spark: database and table names compared after Unicode lower-casing
- SQL Server: database names by the server's collation, schema and table names by the current database's catalog collation (a contained database's own catalog collation, else the database's collation) — by full case folding where the collation ignores case, and ignoring accents where it ignores accents; kana type and width compared exactly
- BigQuery: exact, except that a dataset created with `is_case_insensitive=TRUE` has its own name and its tables' names compared by full case folding
- every other database: exact

Where the database's name equality cannot be read, names SHALL compare exactly. Every reader comparing live names — the ingest scope (requests, the other-schemas hint, the de-duplication of requested schemas), the system-schema and system-catalog checks, the schema-drift check and query-time drift attribution, re-ingest matching of stored datasets, foreign-key binding and schema and table existence checks — SHALL compare by this equality. When a requested or persisted schema spelling equals a listed schema by this equality, that schema SHALL be ingested under its listed name, and its tables' `sql_table`s SHALL name the listed spelling.

#### Scenario: A request in another case on a case-insensitive MySQL server
- **WHEN** a MySQL server with `lower_case_table_names=1` holds database `shop` (created as `Shop`) with a table `orders`, and a datasource on another database is ingested with `schemas=['Shop']`
- **THEN** the table's dataset has `sql_table` `shop.orders`, the other-schemas hint does not list `shop`, and `validate_datasets` reports no drift for it

#### Scenario: One schema requested in two spellings
- **WHEN** a DuckDB database holds schema `Shop` with a table `orders` and is ingested with `schemas=['Shop', 'shop']`
- **THEN** one schema is in scope and the table is ingested once

#### Scenario: A database comparing names exactly keeps case-differing schemas apart
- **WHEN** a ClickHouse server holds user databases `Shop` and `shop`, each with a table, and the datasource is ingested with `all_schemas=True`
- **THEN** both databases' tables are ingested, each under its own database

#### Scenario: Only ASCII letters ignore case on DuckDB
- **WHEN** a DuckDB database holds schema `Äpfel` and is ingested with `schemas=['äpfel']`
- **THEN** no table of `Äpfel` is ingested

#### Scenario: Re-ingest keeps a stored spelling of the same table
- **WHEN** on a MySQL server with `lower_case_table_names=1` a stored dataset's `sql_table` is `Shop.orders` and the datasource is re-ingested with `schemas=['shop']`
- **THEN** the dataset keeps `sql_table` `Shop.orders` and no dataset is added for the table

#### Scenario: A case-differing attached catalog on DuckDB
- **WHEN** a DuckDB connection has catalog `Other` attached, whose schema `main` holds a table `t`, and a model's `sql_table` is `OTHER.main.t` with that table's columns
- **THEN** `validate_datasets` reports no drift for it

#### Scenario: A case-differing current catalog on SQL Server
- **WHEN** a SQL Server server with a case-insensitive collation is connected to database `ci_db` and a datasource is ingested with `schemas=['CI_DB.dbo']`
- **THEN** schema `dbo` of the current database is ingested, not refused as another catalog

#### Scenario: An unreadable equality compares exactly
- **WHEN** the database's name equality cannot be read and a DuckDB database holds schema `Shop`, requested as `schemas=['Shop', 'shop']`
- **THEN** ingestion proceeds without an error, treating the two spellings as two schemas, as before

#### Scenario: Foreign keys bind across a case-differing reflected name
- **WHEN** on a database that compares names without case a reflected foreign key names its referred table or schema in a case different from the listing
- **THEN** the foreign key binds to the ingested table it refers to, and a self-referencing one spelled in another case is still skipped as a self-reference

#### Scenario: A request in another case on Spark
- **WHEN** a Spark server holds database `slayer` with a table `orders`, and a datasource is ingested with `schemas=['SLAYER']`
- **THEN** the table's dataset has `sql_table` `slayer.orders` and the result lists no skipped schema

#### Scenario: A case-differing stored table name on Spark
- **WHEN** on Spark a model's `sql_table` is `SLAYER.ORDERS` with the columns of table `orders` in database `slayer`
- **THEN** `validate_datasets` reports no drift for it, and the table's existence check finds it
