## 1. Tests (pr-tests)

- [x] 1.1 Align `tests/test_schema_scope.py::TestSystemSchemaFilter` per design Decision 6 (approved): the matcher takes the dialect; parameterize over every registered dialect — own names (exact and any-case), case, quoting (`quoted_name`), prefixes, dotted names (`"system.x"`), and other dialects' names as negatives; verify it fails on main
- [x] 1.2 Fact-table test pinning every registered dialect's three system-schema facts against design Decision 1, and DuckDB's `system_catalogs` unchanged; verify it fails on main
- [x] 1.3 Scope tests with a fake client listing (`resolve_ingest_scope`): ClickHouse `all_schemas` leaves out `system` / `information_schema` / `INFORMATION_SCHEMA` and keeps `System` / `system.x`; requested `system` skipped with the reason; quoted `"System"` kept, `"system"` skipped; Postgres keeps `system` / `mysql` / `sys`; MySQL `INFORMATION_SCHEMA` / `PERFORMANCE_SCHEMA` requested skipped, `SYS` kept; SQL Server `Sys` / `"Sys"` skipped; Oracle `SYSTEM` requested skipped, `XDB` requested kept; persisted `schema_name` path on one dialect
- [x] 1.4 Drift tests (`_live_schema_refs`): a persisted / default `system` or `information_schema` schema is never read on ClickHouse; quoted user names `"System"` and `"system.x"` still are
- [x] 1.5 Oracle listing test on a fake connection: the listing query leaves out `ORACLE_MAINTAINED = 'Y'` users and keeps SQLAlchemy's spelling
- [x] 1.6 ClickHouse integration (`tests/integration/test_integration_clickhouse.py`): `all_schemas` ingest creates no dataset whose `sql_table` names `system`, `information_schema` or `INFORMATION_SCHEMA`; user databases `System` and `system.x` are ingested
- [x] 1.7 MySQL integration: a root `all_schemas` scope leaves out `mysql`, `sys`, `information_schema`, `performance_schema` and keeps a user database `SYS`; `INFORMATION_SCHEMA` requested is skipped
- [x] 1.8 Oracle integration: the `all_schemas` scope holds no Oracle-maintained user; `SYSTEM` requested is skipped
- [x] 1.9 Snowflake integration point check: the `all_schemas` scope leaves out `INFORMATION_SCHEMA`
- [x] 1.10 Postgres (pytest-postgresql, unit): user schemas `system`, `mysql`, `sys` each with a table are ingested under `all_schemas`
- [x] 1.11 Oracle fake-connection test: `_schema_listed` finds `XDB` though the listing leaves it out; a drift listing of an `XDB` dataset is not empty

## 2. Implementation (pr-implement)

- [x] 2.1 Add `system_schemas`, `system_schemas_any_case`, `system_schema_prefixes` to `SqlDialect` and declare them per dialect (design Decision 1); verify 1.2 passes
- [x] 2.2 Replace the global list in `slayer/live_schema/schema_scope.py` with one `is_system_schema(name, *, dialect)` (denoted-name exact match, any-case set, prefixes); read it in `_out_of_scope_reason` and `schema_drift._live_schema_refs`; verify 1.1, 1.3, 1.4 pass
- [x] 2.3 Override `OracleDialect.reflect_schema_locations` to leave out Oracle-maintained users (sqlglot AST query); verify 1.5 passes and the Oracle suite runs locally (1.8)
- [x] 2.4 Run the ClickHouse, MySQL and Oracle integration suites locally and the Snowflake point check; verify 1.6–1.9 pass
- [x] 2.5 `docs/concepts/ingestion.md` `--all-schemas`: one sentence — each database's own system schemas are never ingested; verify the page builds in `zensical.toml` nav (already linked)
- [x] 2.6 Enforcement bundle: `la-arch-check`, LikeC4 validation, `la-typecheck` baseline, `ruff check slayer/ tests/`; all green
- [x] 2.7 Add `reflect_schema_exists` (base + Oracle) and read it in `SlayerSQLClient._schema_listed`; verify 1.11 and the Oracle suite
