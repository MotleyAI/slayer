## MODIFIED Requirements

### Requirement: A schema whose name holds a dot is ingested, listed and qualified on every database that allows one

On DuckDB, SQLite, Postgres, MySQL, MariaDB, ClickHouse, SQL Server, Trino, Presto, Snowflake and Oracle, a schema whose name holds a dot SHALL be ingested, listed and qualified as one schema: `all_schemas` includes it, a request names it, its tables' `sql_table`s name it as one quoted part, and re-ingesting changes nothing. A user schema whose name holds a dot SHALL NOT be taken for a system schema because of a part of its name (`"temp.x"`, `"information_schema.x"`).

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
- **WHEN** schema `sales.v1` holding table `orders` exists on SQLite (an attached database), Postgres, MySQL, MariaDB, ClickHouse, SQL Server, Trino, Presto, Snowflake or Oracle (a user named `"sales.v1"`), and the datasource is ingested with `all_schemas=True`, then again with the schema requested by its quoted spelling
- **THEN** both ingests produce a model reading `orders` from that schema whose query returns its rows, and a following `validate_datasets` reports no drift for it
