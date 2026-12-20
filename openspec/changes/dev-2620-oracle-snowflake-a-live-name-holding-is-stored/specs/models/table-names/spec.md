## MODIFIED Requirements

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
- **WHEN** on Oracle or Snowflake a schema `SALES` holds the tables `ORDERS$HIST` and `"orders$hist"`, and the datasource is ingested
- **THEN** two models are stored, with `sql_table` `sales.orders$hist` and `sales."orders$hist"`, and a query on each returns its own table's rows

#### Scenario: A schema name holding a dollar sign
- **WHEN** on Oracle a user, or on Snowflake a schema, `APP$DATA` holds a table `ORDERS`, and the datasource is ingested with `all_schemas=True`, then again with `schemas=['app$data']`
- **THEN** both ingests store the table's `sql_table` as `app$data.orders`, a query on the model returns the table's rows, and no schema is reported skipped

#### Scenario: A name Oracle reads only quoted
- **WHEN** on Oracle a schema `SALES` holds a table created as `"_X"` and the datasource is ingested
- **THEN** the model's `sql_table` is `sales."_X"` and a query on the model returns the table's rows

### Requirement: A typed or persisted schema spelling reads with SLayer's identifier rule

Every schema spelling SLayer reads — the CLI `--schema`, the REST and MCP `schemas`, the persisted `datasource.schema_name` (connection setup included), and a dbt or import scope — SHALL read by SLayer's identifier rule: a single part names a schema of the connection's current catalog; two parts name a catalog and a schema, the catalog having to be one the connection reaches (on DuckDB, any attached catalog; elsewhere, the connection's current catalog, which on Presto is the catalog its datasource connects to). Unquoted spellings this rule cannot read as a reachable schema keep their old reading, deprecated (see `compatibility/legacy-call-forms`). The CLI `--schema` and the MCP `schemas` SHALL split their list only on commas outside quotes, a doubled quote inside quotes standing for one quote and an empty entry being ignored. Every schema spelling SLayer prints — the other-schemas hint, a skipped schema's reason entry, the available-schemas message of an empty ingest — SHALL be the spelling that reads back by this rule as the same schema.

#### Scenario: A quoted dotted schema is one schema on every database
- **WHEN** `--schema '"sales.v1"'` is passed on DuckDB, SQLite, Postgres, MySQL, MariaDB, ClickHouse, SQL Server, Trino, Presto or Snowflake, and schema `sales.v1` holds a table `orders`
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
