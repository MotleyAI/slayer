## Why

A schema whose name contains a dot (DuckDB `CREATE SCHEMA "sales.v1"`) cannot be ingested — `all_schemas` fails
with `SchemaEnumerationError`, and `schemas=['"sales.v1"']` ingests nothing — and a model whose `sql_table` is
`"sales.v1".orders` is reported as `WholeDatasetDelete`, which `validate-datasets --force-clean` acts on. Schemas
travel as dotted text tokens (`catalog.schema`) that are joined in one place and split in another, and several
drivers (DuckDB's, SQL Server's, Snowflake's) split the same text again.

## What Changes

- A schema travels as a structured location (catalog, name) end to end; no code joins or splits schema text.
- `SqlClient` gains `list_schema_locations()` and `list_schema_objects(location)`. `list_schemas()` and
  `list_objects(schema)` keep working, deprecated (a `FutureWarning`), until 3.0; a client with only them still
  works, read by today's token rule.
- Every schema spelling a user types or SLayer prints — `--schema`, REST and MCP `schemas`, the persisted
  `datasource.schema_name`, the "other schemas" hints and skipped-schema reasons — reads and writes by SLayer's
  identifier rule: `"sales.v1"` names one schema on every database, `memory."sales.v1"` a catalog and a schema.
  An unquoted dotted spelling that does not read as a reachable `[catalog.]schema` keeps today's reading,
  deprecated.
- The CLI `--schema` and the MCP `schemas` split only on commas outside quotes.
- Drift matches a model to its live table by structured identity, so how a schema is spelled never decides drift.
- Snowflake accepts a non-plain `schema_name` as its default schema instead of refusing it.
- A new system principle, "One schema identity", with a law test.

## Capabilities

### New Capabilities

### Modified Capabilities
- `database/client-contract`: schemas cross the client contract as locations.
- `compatibility/legacy-call-forms`: string-only schema methods and unquoted dotted schema spellings keep working,
  deprecated.
- `models/table-names`: typed and persisted schema spellings read by SLayer's identifier rule; dotted schemas are
  ingested, listed and qualified on every database that allows one.
- `models/schema-drift`: a table's schema spelling never decides drift.

## Impact

- Code: `slayer/live_schema/{schema_scope,schema_drift,ingestion,type_refinement}.py`,
  `slayer/database/{client,conformance}.py`, `slayer/sql/dialects/{base,duckdb,reflection,snowflake,sqlserver}.py`
  and the current-catalog hook per Tier-1 dialect, `slayer/sql/naming.py`, `slayer/engine/query_engine.py`
  (forced-filter probe), `slayer/dbt/converter.py`, `slayer/cli.py`, `slayer/mcp/server.py`.
- Public API: two new `SqlClient` methods; two deprecated. Response fields keep their names
  (`other_schemas`, `skipped_schemas[].token`); their values become read-back spellings.
- Architecture: `architecture/system.arc42.md` §3 item 15.
- Docs: `docs/configuration/sql-clients.md`, `docs/concepts/ingestion.md`, `docs/reference/cli.md`, MCP parameter
  descriptions.
- BigQuery is unaffected: dataset ids cannot contain a dot.
