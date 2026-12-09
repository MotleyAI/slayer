## 1. Tests (pr-tests stage)

- [x] 1.1 Unit tests (DuckDB, SQLite in-process; Postgres via pytest-postgresql) for every scenario of the four delta specs that these engines can host; verify each fails on the current code for the right reason
- [x] 1.2 Integration scenarios in the MySQL, ClickHouse, SQL Server, Trino and Snowflake suites (`tests/integration/test_integration_<db>.py`): dotted namespace ingested by `all_schemas` and by its quoted spelling, every reflection read (listing, columns, PK, FK, unique keys, comment, existence), query returns rows, `validate_datasets` reports no drift; Snowflake also a dotted `schema_name` default
- [x] 1.3 Deprecation tests: a string-only client, a `DelegatingSqlClient` over one, a client with only one location method; the default client's `list_schemas()` / `list_objects()`; raw `sales.v1` request and persisted raw `schema_name` on Postgres — each yields today's result plus the `FutureWarning`; a quoted spelling warns nothing
- [x] 1.4 Negative coverage: same-identity spellings (`"public".orders` / `public.orders`, `memory."sales.v1".orders`), inaccessible catalog → no verdict, partial listing failure → no verdict, bare model beside a same-named table in another schema, user schemas `"temp.x"` / `"information_schema.x"` ingested, quote-aware comma splitting (doubled quote, mixed, empty entries)
- [x] 1.5 Law test `tests/test_law_one_schema_identity.py`: dotted-schema round-trip through CLI, MCP, REST and persisted `schema_name` on DuckDB and Postgres (ingest → printed hint → paste back → drift, no delete); source scan banning `schema_token`, `SchemaRef.token`, `schema_ref_from_token`
- [x] 1.6 Existing tests pinning token behaviour (`tests/test_schema_scope.py`, `tests/test_ingestion_schema_qualification.py`, fake clients in `tests/test_connection_default_schema.py`, `tests/test_law_database_door.py`, `tests/test_sql_client_contract.py`, `tests/_gateway_harness.py` `METADATA_OPS`, others found by `la-affected-tests`): list each file and its change, get the user's approval, then align
  - Approved standing rule for implementation (user, 2026-12-09): existing tests' references to internal names (`SchemaRef` construction, renamed private helpers of `schema_drift` / `schema_scope` / `type_refinement`, fixture method names) may be re-expressed mechanically as the implementation settles them — never a change to what a test asserts

## 2. Structured identity and client contract

- [x] 2.1 `SchemaLocation` beside `TableLocation`; `SchemaRef` holds one; delete `SchemaRef.token`, `schema_token()`, `schema_ref_from_token()`, `ingestion._ref_from_token`; verify by the law test's source scan
- [x] 2.2 `SqlClient.list_schema_locations()` / `list_schema_objects(location)` on the protocol and the default client; old methods implemented over them with a `FutureWarning`; one compat function for string-only clients used by the `live_schema` adapter and `DelegatingSqlClient`; conformance checks the new methods; verify by the client-contract and legacy-call-forms tests
- [x] 2.3 Dialect hooks: Inspector schema argument (base raw, SQL Server `[name]`, Snowflake `"name"`), current catalog (DuckDB / Postgres / Trino / SQL Server / Snowflake), system catalogs; every former `schema_token` use goes through the first; verify by the per-database reflection scenarios
- [x] 2.4 DuckDB lists schemas, tables, views and reads comments and existence from its catalog functions, built as sqlglot AST; verify `all_schemas` on a DuckDB with `"sales.v1"` succeeds and `tests/test_law_sql_built_as_ast.py` passes

## 3. Schema spellings

- [x] 3.1 Parser by SLayer's identifier rule in `slayer/sql/schema_spelling.py` (the dialect layer reads persisted names through it), its dialect-aware reader and writer in `slayer/sql/naming.py`; resolver with the design's precedence and deprecated fallback in `schema_scope`; verify by the table-names and legacy-call-forms spelling scenarios
- [x] 3.2 Route every reader through it: scope resolution, persisted `schema_name` (Snowflake connection setup with AST `USE SCHEMA` and no non-plain URL schema, Tier-2 URLs, the forced-filter probe in `query_engine`, `type_refinement`, drift default), dbt `requested_schema_ref`; verify by the persisted-default and Snowflake scenarios
- [x] 3.3 One quote-aware splitter for the CLI `--schema` and MCP `schemas`; verify by the comma scenario
- [x] 3.4 Writer: hints, skipped-schema entries and the empty-ingest schema list print read-back spellings; `sql_table` of an explicit request written from the parsed location; verify by the hint paste-back scenario
- [x] 3.5 System-schema filter on structured locations; verify `"temp.x"` / `"information_schema.x"` are ingested and DuckDB `system` / `temp` catalogs are not

## 4. Drift and re-ingest by identity

- [x] 4.1 Drift live map, `_sql_table_candidates` replacement, snapshot cache (`_Catalog.refs_for`, `listed_for`) and enumeration-failure fallback keyed by identity; unresolvable or unreachable `sql_table` → no verdict; verify by the schema-drift delta scenarios and the existing `models/schema-drift` suite
- [x] 4.2 Re-ingest compares stored and fresh `sql_table` by identity (same identity → update in place, stored spelling kept); verify by "A stored spelling of the same table is kept" and "Re-ingesting a dotted schema changes nothing"

## 5. Architecture, docs, gates

- [x] 5.1 Add `architecture/system.arc42.md` §3 item 15 with the approved wording from design.md decision 4; verify `poetry run la-arch-check` passes
- [x] 5.2 Docs: `docs/configuration/sql-clients.md` (new methods, old ones deprecated), `docs/concepts/ingestion.md` schema scope (spelling rule, quotes, catalog, commas, deprecated raw form, the `sales` / `sales.v1` caveat), `docs/reference/cli.md` `--schema`, MCP `schemas` descriptions; verify `tests/test_docs_guards.py` and `tests/test_doc_examples.py` pass
- [x] 5.3 Local test scope per `/la:pr` (affected tests + integration suites for the touched databases run locally via testcontainers / Snowflake credentials), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs baseline), `la-arch-check`; all green
