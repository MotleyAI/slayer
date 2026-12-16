## ADDED Requirements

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
