# compatibility/legacy-call-forms Specification

## Purpose
Defines the client-taking Python entry points that replaced the SLayer 1.5.0 call forms: ingestion, drift validation and importer converters read the database only through a client the caller passes, or one the engine supplies.

## Requirements

### Requirement: The engine supplies its own client for ingestion

`SlayerQueryEngine` SHALL provide `ingest(ds, ...)` and `ingest_sync(ds, ...)` returning the scanned models, and `ingest_idempotent(ds, ...)` and `ingest_idempotent_sync(ds, ...)` returning the idempotent-ingest result written to the engine's storage. Each SHALL accept the same scope arguments as the corresponding free function and read the database through the engine's own client for `ds`.

#### Scenario: One-line ingestion

- **WHEN** `engine.ingest_sync(ds, schema=...)` and `engine.ingest_idempotent_sync(ds)` run
- **THEN** they return the same models and result as the free functions given `client=engine.client_for(ds)`, without a warning

#### Scenario: The engine's client factory is honoured

- **WHEN** an engine built with a `client_factory` runs `ingest_idempotent(ds)`
- **THEN** every database read goes through the factory's client

### Requirement: Database reads go through the caller's client

`ingest_datasource`, `ingest_datasource_report`, `ingest_datasource_async`, `ingest_datasource_report_async`, `ingest_datasource_idempotent` and `validate_datasource` SHALL require a keyword `client` and SHALL read the database only through it; a call without one SHALL raise a `TypeError` before reading anything. `ingest_datasource` and `ingest_datasource_report` SHALL be synchronous and keep their positional scope parameters; `ingest_datasource_idempotent` and `validate_datasource` SHALL be coroutine functions; `validate_datasource` SHALL NOT accept `sql_clients`. A synchronous ingestion call SHALL leave its client usable afterwards. `DbtToSlayerConverter` and `OsiToSlayerConverter` SHALL take every parameter after `data_source` by keyword only and SHALL NOT accept `sa_engine`; their `convert()` SHALL read no database and SHALL use only the metadata a prior `collect_metadata(client=...)` gathered.

#### Scenario: A call without a client is refused
- **WHEN** `ingest_datasource(ds)`, `ingest_datasource_report(ds)`, `ingest_datasource_idempotent(datasource=ds, storage=storage)` or `validate_datasource(datasource=ds, datasets=datasets)` is called without `client`
- **THEN** it raises a `TypeError` and no database is read

#### Scenario: A client survives a sync call
- **WHEN** `ingest_datasource(ds, client=engine.client_for(ds))` runs synchronously and the same client is then used by an engine query
- **THEN** the query succeeds

#### Scenario: A 1.5.0 positional converter argument is refused
- **WHEN** a converter is constructed with a third positional argument, as a 1.5.0 `sa_engine` was passed
- **THEN** it raises a `TypeError`, rather than binding the argument to another parameter

#### Scenario: Converters read through the collected metadata only
- **WHEN** a converter runs `collect_metadata(client=engine.client_for(ds))` and then `convert()`
- **THEN** every database read happens through that client during `collect_metadata`, and `convert()` reads none

### Requirement: A client with only the string schema methods keeps working, deprecated

A client that provides `list_schemas()` (schema tokens, `catalog.schema` on DuckDB) and `list_objects(schema)` but not `list_schema_locations()` or `list_schema_objects(location)` SHALL keep working wherever SLayer lists schemas or objects, its tokens read as before this change: on DuckDB the text before the first dot is the catalog, elsewhere the whole token is the schema name. Each such use SHALL emit a `FutureWarning` naming the replacement methods. The default client's `list_schemas()` and `list_objects(schema)` SHALL keep returning what they returned before this change and SHALL emit a `FutureWarning` naming the replacement. Both forms are removed in 3.0.

#### Scenario: A string-only client still ingests
- **WHEN** a client implementing only `list_schemas()` and `list_objects(schema)` for schema listing is used to ingest a datasource
- **THEN** ingestion produces the same models as before this change and emits a `FutureWarning` naming `list_schema_locations` and `list_schema_objects`

#### Scenario: A delegating client over a string-only client still ingests
- **WHEN** a `DelegatingSqlClient` subclass wraps a client implementing only the string schema methods, and the datasource is ingested through it
- **THEN** ingestion produces the same models as before this change and emits a `FutureWarning`

#### Scenario: A delegating client overriding only the string methods keeps its listing
- **WHEN** a `DelegatingSqlClient` subclass overrides `list_schemas()` or `list_objects(schema)` but neither location method, and the datasource is ingested through it
- **THEN** ingestion lists schemas and objects through its overrides, as before this change, and emits a `FutureWarning`

#### Scenario: The default client's string methods warn
- **WHEN** code calls the default client's `list_schemas()` or `list_objects(schema)`
- **THEN** the result is the same as before this change, and a `FutureWarning` names the replacement

### Requirement: An unquoted dotted schema spelling keeps its old reading, deprecated

A schema spelling whose unquoted parts do not read as a reachable `[catalog.]schema` by SLayer's identifier rule SHALL be read as it was before this change — on DuckDB the text before the first dot is the catalog, elsewhere the whole text is one schema name — and SHALL emit a `FutureWarning` telling the user to quote the name. This applies to an unquoted spelling of more than two parts, and on a database other than DuckDB to an unquoted two-part spelling whose first part is not the connection's current catalog, or whose current catalog cannot be read. This form is removed in 3.0.

#### Scenario: A raw dotted schema on Postgres still ingests
- **WHEN** a Postgres database whose current database is not `sales` holds schema `sales.v1` with a table `orders`, and the datasource is ingested with `schemas=["sales.v1"]`
- **THEN** a model with `sql_table` `"sales.v1".orders` is produced, and a `FutureWarning` tells the user to quote the schema name

#### Scenario: A persisted raw dotted default schema still works
- **WHEN** a Postgres datasource's persisted `schema_name` is `sales.v1` (unquoted) and the datasource is ingested without a scope
- **THEN** schema `sales.v1` is ingested, and a `FutureWarning` tells the user to quote the schema name

#### Scenario: A quoted spelling does not warn
- **WHEN** the same datasource is ingested with `schemas=['"sales.v1"']`
- **THEN** the same model is produced and no `FutureWarning` is emitted
