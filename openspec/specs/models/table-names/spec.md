# models/table-names Specification

## Purpose
How a model's stored `sql_table` names its table: the identifier rule SLayer reads it with, and the spelling every writer — ingestion and the importers — stores, so a stored name always reads back as its live table.

## Requirements

### Requirement: A stored table name reads with SLayer's identifier rule

Each part of a stored `sql_table` SHALL denote: a quoted part, exactly its text; an unquoted part holding an upper-case letter, exactly its text; an unquoted part without one, the name the database folds it to. Parts SHALL be separated only by a dot outside quotes. Every reader of a stored `sql_table` — query generation, ingestion, schema-drift validation, import typing — SHALL read it by this rule.

#### Scenario: Unquoted mixed-case name
- **WHEN** on Postgres a model's `sql_table` is `ArtifactsCore`
- **THEN** a query on the model reads the table named exactly `ArtifactsCore`

#### Scenario: A schema whose name holds a dot
- **WHEN** a model's `sql_table` is `"sales.v2".orders` and that table exists with the model's columns
- **THEN** a query on the model returns that table's rows, and `validate_datasets` reports no drift for it

### Requirement: Every writer stores a table name that reads back as its live table

When ingestion or an importer stores the `sql_table` of a live table, each part SHALL be the live name, quoted whenever it is not a plain identifier of the database — a name the database reads unquoted, not a reserved word: on Oracle a letter, then letters, digits, `_`, `$` or `#`; on Snowflake an ASCII letter or `_`, then ASCII letters, digits, `_` or `$`; on every other database a letter or `_`, then letters, digits or `_` — so that reading it back by "A stored table name reads with SLayer's identifier rule" names the same live table. A live name the database reports folded SHALL be read as the name the database holds whenever it is a plain identifier of the database.

#### Scenario: Table name with a space
- **WHEN** a Postgres schema `sales` holds a table `order items` and the datasource is ingested
- **THEN** the model's `sql_table` is `sales."order items"` and a query on the model returns the table's rows

#### Scenario: Schema name with a dot
- **WHEN** a table `orders` in a schema `sales.v2` is ingested
- **THEN** the model's `sql_table` is `"sales.v2".orders`, a query returns its rows, and re-ingesting changes nothing

#### Scenario: Mixed-case live name
- **WHEN** a Postgres table `"OrderItems"` is ingested
- **THEN** a query on its model reads the table named exactly `OrderItems`

#### Scenario: A table name holding a dollar sign
- **WHEN** on Oracle or Snowflake a schema `SALES` holds a table `ORDERS$HIST` and the datasource is ingested
- **THEN** the model's `sql_table` is `sales.orders$hist`, a query on the model returns the table's rows, `validate_datasets` reports no drift for it, and re-ingesting changes nothing

#### Scenario: A quoted lower-case name holding a dollar sign stays exact
- **WHEN** on Oracle or Snowflake a schema `ARCHIVE` holds a table `"orders$hist"` and no table `ORDERS$HIST`, and the datasource is ingested
- **THEN** the model's `sql_table` is `archive."orders$hist"` and a query on the model returns that table's rows

#### Scenario: A schema name holding a dollar sign
- **WHEN** on Oracle a user, or on Snowflake a schema, `APP$DATA` holds a table `ORDERS`, and the datasource is ingested with `all_schemas=True`, then again with `schemas=['app$data']`
- **THEN** both ingests store the table's `sql_table` as `app$data.orders`, a query on the model returns the table's rows, and no schema is reported skipped

#### Scenario: A name Oracle reads only quoted
- **WHEN** on Oracle a schema `SALES` holds a table created as `"_X"` and the datasource is ingested
- **THEN** the model's `sql_table` is `sales."_X"` and a query on the model returns the table's rows

### Requirement: A document source reads by Ossie's identifier rule
A stored document dataset's table-form `source` SHALL be read with the datasource dialect's identifier rule, as Ossie defines it: a quoted part denotes exactly its text, and an unquoted part is a regular identifier that denotes the name the database folds it to, whatever its case. Parts SHALL be separated only by a dot outside quotes.

#### Scenario: An unquoted mixed-case part folds
- **WHEN** on Postgres a document dataset has `source: public.Orders`, and the schema `public` holds the tables `orders` and `"Orders"`
- **THEN** a query on the dataset reads the table `orders`

#### Scenario: A quoted part is exact
- **WHEN** on Postgres a document dataset has `source: public."Orders"`
- **THEN** a query on the dataset reads the table `Orders`

### Requirement: Every stored source names the table SLayer reads
Every writer of a dataset's `source` (a save, the stored-format upgrade, ingestion and the importers) SHALL quote each part that SLayer's table-name rule reads as exactly its text (a quoted part, or an unquoted part holding an upper-case letter), escaping embedded quotes, and SHALL write every other part as it is, so that the source read by "A document source reads by Ossie's identifier rule" names the table the `sql_table` named.

#### Scenario: A mixed-case table name is quoted
- **WHEN** a dataset with `sql_table: ArtifactsCore` is stored
- **THEN** its stored `source` is `"ArtifactsCore"` and a query on Postgres reads the table `ArtifactsCore`

#### Scenario: Qualified names keep every part
- **WHEN** datasets with `sql_table` `"sales.v2".orders`, `sales."order items"`, `"Sales"."we""ird"` and `public."select"` are stored, reloaded, saved unchanged and exported
- **THEN** each stored `source` names the same table as its `sql_table`, and each step reproduces it

### Requirement: A typed or persisted schema spelling reads with SLayer's identifier rule

Every schema spelling SLayer reads — the CLI `--schema`, the REST and MCP `schemas`, the persisted `datasource.schema_name` (connection setup included), and a dbt or import scope — SHALL read by SLayer's identifier rule: a single part names a schema of the connection's current catalog; two parts name a catalog and a schema, the catalog having to be one the connection reaches (on DuckDB, any attached catalog; elsewhere, the connection's current catalog, which on Presto is the catalog its datasource connects to). Unquoted spellings this rule cannot read as a reachable schema keep their old reading, deprecated (see `compatibility/legacy-call-forms`). The CLI `--schema` and the MCP `schemas` SHALL split their list only on commas outside quotes, a doubled quote inside quotes standing for one quote and an empty entry being ignored. Every schema spelling SLayer prints — the other-schemas hint, a skipped schema's reason entry, the available-schemas message of an empty ingest — SHALL be the spelling that reads back by this rule as the same schema.

#### Scenario: A quoted dotted schema is one schema on every database
- **WHEN** `--schema '"sales.v1"'` is passed on DuckDB, SQLite, Postgres, MySQL, MariaDB, ClickHouse, SQL Server, Trino, Presto, Snowflake or Redshift, and schema `sales.v1` holds a table `orders`
- **THEN** that schema's table `orders` is ingested

#### Scenario: A catalog-qualified spelling on DuckDB
- **WHEN** a DuckDB datasource is ingested with `schemas=['memory."sales.v1"']`
- **THEN** schema `sales.v1` of catalog `memory` is ingested, and its models' `sql_table` names that catalog

#### Scenario: A catalog-qualified spelling on Postgres
- **WHEN** a Postgres datasource whose current database is `shop` is ingested with `schemas=['shop."sales.v1"']`
- **THEN** schema `sales.v1` is ingested without a warning

#### Scenario: A quoted name holding a comma
- **WHEN** `--schema '"q1,q2",analytics'` is passed, or MCP `schemas='"q1,q2",analytics'`
- **THEN** exactly the two schemas `q1,q2` and `analytics` are ingested

#### Scenario: A printed hint pastes back
- **WHEN** a single-schema ingest of a DuckDB database also holding schema `sales.v1` reports it among the other schemas, and the printed spelling is passed back as `--schema`
- **THEN** schema `sales.v1` is ingested

#### Scenario: A quoted persisted default schema
- **WHEN** a datasource's persisted `schema_name` is `"sales.v1"` and the datasource is ingested without a scope
- **THEN** schema `sales.v1` is ingested, and its tables' `sql_table`s are qualified exactly as a plain persisted schema's are (`"sales.v1".orders`, as `analytics` gives `analytics.orders`)

#### Scenario: A dotted default schema on Snowflake
- **WHEN** a Snowflake datasource's `schema_name` is `"sales.v1"`
- **THEN** the connection's default schema is `sales.v1`, and a query on a model whose `sql_table` is bare reads that schema's table

#### Scenario: A catalog-qualified spelling on Presto
- **WHEN** a Presto datasource connecting to catalog `memory`, by typed fields or by a `connection_string` alone, is ingested with `schemas=['memory."sales.v1"']`
- **THEN** schema `sales.v1` is ingested without a warning, as the same request spelled `'"sales.v1"'` is

#### Scenario: A persisted default schema holding a dollar sign
- **WHEN** an Oracle or Snowflake datasource's `schema_name` is `app$data` and schema `APP$DATA` holds a table `ORDERS`
- **THEN** the connection's current schema is `APP$DATA`, and a query on a model whose `sql_table` is `orders` reads that schema's table

### Requirement: A schema whose name holds a dot is ingested, listed and qualified on every database that allows one

On DuckDB, SQLite, Postgres, MySQL, MariaDB, ClickHouse, SQL Server, Trino, Presto, Snowflake, Oracle and Redshift, a schema whose name holds a dot SHALL be ingested, listed and qualified as one schema: `all_schemas` includes it, a request names it, its tables' `sql_table`s name it as one quoted part, and re-ingesting changes nothing. A user schema whose name holds a dot SHALL NOT be taken for a system schema because of a part of its name (`"temp.x"`, `"information_schema.x"`).

#### Scenario: All schemas includes a dotted schema
- **WHEN** a DuckDB database holds schemas `main` and `"sales.v1"`, each with a table, and the datasource is ingested with `all_schemas=True`
- **THEN** ingestion succeeds, and the dotted schema's table has `sql_table` `"sales.v1".orders`

#### Scenario: A quoted request ingests a dotted schema
- **WHEN** a DuckDB datasource is ingested with `schemas=['"sales.v1"']`
- **THEN** its table `orders` is ingested with `sql_table` `"sales.v1".orders`

#### Scenario: Several requested schemas include a dotted one
- **WHEN** a datasource is ingested with `schemas=['main', '"sales.v1"']` on DuckDB
- **THEN** both schemas' tables are ingested, the default schema's bare and the dotted schema's qualified

#### Scenario: Re-ingesting a dotted schema changes nothing
- **WHEN** a dotted schema ingested before is ingested again with no live change
- **THEN** no model is created, updated or skipped

#### Scenario: A stored spelling of the same table is kept
- **WHEN** a stored model's `sql_table` names the live table a fresh ingest qualifies differently but identically in meaning (`"public".orders` against `public.orders`, `memory."sales.v1".orders` against `"sales.v1".orders` on DuckDB)
- **THEN** re-ingesting updates that model in place, keeps its stored `sql_table`, and reports no skipped table

#### Scenario: A dotted schema named like a system schema is ingested
- **WHEN** a Postgres database holds a user schema `"temp.x"` and the datasource is ingested with `all_schemas=True`
- **THEN** that schema's tables are ingested

#### Scenario: Every Tier-1 database that allows a dotted schema
- **WHEN** schema `sales.v1` holding table `orders` exists on SQLite (an attached database), Postgres, MySQL, MariaDB, ClickHouse, SQL Server, Trino, Presto, Snowflake, Oracle (a user named `"sales.v1"`) or Redshift, and the datasource is ingested with `all_schemas=True`, then again with the schema requested by its quoted spelling
- **THEN** both ingests produce a model reading `orders` from that schema whose query returns its rows, and a following `validate_datasets` reports no drift for it

### Requirement: Live names compare by the database's own name equality

Two live names — a catalog, schema or table name read from a stored `sql_table`, a typed or persisted schema spelling, or a name the database lists or reports — SHALL name one object exactly when the database compares them equal, each name first read by SLayer's identifier rule. Each database's name equality is:

- Postgres, Oracle and ClickHouse: exact
- Snowflake: exact; with `QUOTED_IDENTIFIERS_IGNORE_CASE` on for the connection, every name compared by full case folding
- Redshift: with `enable_case_sensitive_identifier` off for the connection (its default), every name compared ignoring the case of ASCII letters only; with it on, exact
- SQLite and DuckDB: catalog, schema and table names compared ignoring the case of ASCII letters only
- MySQL: with `lower_case_table_names` 0, exact; with 1 or 2, database and table names compared after Unicode lower-casing
- Trino and Presto: catalog, schema and table names compared after Unicode lower-casing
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

#### Scenario: A case-differing stored table name on Presto
- **WHEN** a Presto catalog holds table `shop.orders` and a model's `sql_table` is `Shop.Orders` with that table's columns
- **THEN** `validate_datasets` reports no drift for it, and the table's existence check finds it

#### Scenario: A quoted request in another case on Redshift
- **WHEN** a Redshift database with `enable_case_sensitive_identifier` off holds schema `shop` (created as `"Shop"`) with a table `orders`, and the datasource is ingested with `schemas=['"SHOP"']`
- **THEN** the table's dataset has `sql_table` `shop.orders` and `validate_datasets` reports no drift for it; with the setting on for the connection, the same request finds no schema

### Requirement: A structured source names its table by its parts
A dataset `source` of the form `{kind: table, identifier: [...]}` SHALL name the table whose name parts, outermost first, are exactly the `identifier` parts: each part one name as stored, matched exactly whatever its case, a `.` or a quote within a part literal. It SHALL name the same table as the string source whose parts are those names, each quoted, and every reader of a dataset's table (query generation, ingestion, schema-drift validation, import typing) SHALL read it so. The dataset's `sql_table` SHALL be shown in the spelling "A stored table name reads with SLayer's identifier rule" reads as that table, quoting only the parts that rule would not read exactly. A `source` object whose `kind` is not `table` SHALL make the document invalid with a typed error naming the dataset and the kind and stating that SLayer supports `table`.

#### Scenario: A part holding a dot
- **WHEN** on DuckDB a document dataset has `source: {kind: table, identifier: [main, eu.customers]}` and schema `main` holds a table `eu.customers`
- **THEN** a query on the dataset returns that table's rows, and `validate_datasets` reports no drift for it

#### Scenario: A part is exact whatever its case
- **WHEN** on Postgres a document dataset has `source: {kind: table, identifier: [public, Orders]}`, and the schema `public` holds the tables `orders` and `"Orders"`
- **THEN** a query on the dataset reads the table `Orders`

#### Scenario: A structured and a string source name one table
- **WHEN** two datasets have `source: {kind: table, identifier: [public, orders]}` and `source: public.orders` on Postgres
- **THEN** both read the table `orders` of schema `public`

#### Scenario: An unsupported kind is refused
- **WHEN** a document dataset has `source: {kind: view, identifier: [v]}`
- **THEN** the document is invalid with a typed error naming the dataset and `view`

### Requirement: An edit keeps the shape of a dataset's source
A save that changes a dataset's table SHALL write its `source` in the shape the stored source has: a structured source as `{kind: table, identifier: [...]}` whose parts are the names the new `sql_table` reads as on the datasource ("A stored table name reads with SLayer's identifier rule": a quoted part or an unquoted part holding an upper-case letter as written, any other unquoted part as the database folds it), and a string source per "Every stored source names the table SLayer reads". A save that does not change the dataset's table SHALL leave its `source` as written. A dataset changed to a query SHALL store its query as a string `source`. A new dataset SLayer writes (a save without a stored source, ingestion, an importer, the stored-format upgrade) SHALL store a string `source`.

#### Scenario: Renaming the table of a structured source
- **WHEN** on Postgres a document dataset with `source: {kind: table, identifier: [public, orders]}` has its `sql_table` edited to `sales."Order Items"`
- **THEN** its stored `source` is `{kind: table, identifier: [sales, Order Items]}`, and a query reads that table

#### Scenario: An unrelated edit keeps the source
- **WHEN** the description of a dataset with a structured source is edited
- **THEN** its stored `source` is unchanged

#### Scenario: Ingestion writes strings
- **WHEN** a datasource is ingested
- **THEN** every new dataset's stored `source` is a string
