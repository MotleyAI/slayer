## Context

System schemas are one global, case-insensitive name list in `slayer/live_schema/schema_scope.py` (`_SYSTEM_SCHEMAS`, `_SYSTEM_SCHEMA_PREFIXES`, `is_system_schema(name)`), read by ingest scope (`_out_of_scope_reason`) and drift scope (`schema_drift._live_schema_refs`) for every dialect alike. System *catalogs* are already a dialect fact (`SqlDialect.system_catalogs`, DuckDB `{"system", "temp"}`). The global list is a dialect quirk outside `dialects/`, against `python.sql` principle 2 ("Dialect quirks live only in `dialects/`"); principles of `python.live_schema` (idempotent additive ingest, one treatment per model source) are untouched.

Probe facts (live containers, 2026-12-10):
- ClickHouse 24: SLayer lists `INFORMATION_SCHEMA`, `information_schema`, `system`, `default` as schemas (`catalog=None`); user databases `System` and `system.x` coexist with `system` (case-sensitive).
- Postgres 16: the SQLAlchemy listing already hides `pg_*`; it lists `information_schema`.
- MySQL 8.4 (`lower_case_table_names=0`, root): `INFORMATION_SCHEMA` resolves in any case; creating `PERFORMANCE_SCHEMA` is refused (reserved in any case); `MYSQL`, `SYS`, `Sys` are creatable user databases.
- SQL Server 2022 (`SQL_Latin1_General_CP1_CI_AS`): lists `INFORMATION_SCHEMA`, `sys`, `dbo`, `guest`, `db_*`; `CREATE SCHEMA [SYS]` / `[Information_Schema]` refused.
- Trino: lists `information_schema`, `default`. DuckDB: `information_schema` only under the `system` catalog.
- Oracle 23 free: lists ~29 users, SQLAlchemy lower-cased (`sys`, `system`, `xdb`, `outln`, `dbsnmp`, `audsys`, …); only `sys` is filtered today. Denoted names come out upper-case (`SYSTEM`).

## Goals / Non-Goals

**Goals:**
- Each dialect declares its own system schemas; one dialect-aware matcher serves ingest scope (listed, requested, persisted) and drift scope.
- ClickHouse's `system`, `information_schema`, `INFORMATION_SCHEMA` are never ingested nor drift-read; user databases `System`, `"system.x"` are.
- Oracle's `--all-schemas` lists no Oracle-maintained user.

**Non-Goals:**
- Oracle-maintained users other than `SYS` / `SYSTEM` requested by name are ingested as asked (user, see Decisions 4 and 9).
- SQL Server's `db_*` role schemas and `guest` stay ingestable.
- The `$`-name denotation bug on Oracle / Snowflake (`ORDERS$HIST` stored as `"orders$hist"`) is DEV-2620.
- DuckDB's existing `pg_` listing filter and `system_catalogs` fact are unchanged.

## Decisions

1. **Per-dialect fact instead of the global list** — the structural fix (python.sql principle 2): `SqlDialect` gains `system_schemas` (exact, by SLayer's denoted name), `system_schemas_any_case` (names the database reserves in every case; matched case-insensitively), `system_schema_prefixes` (per-session temp schemas). The base declares none. Table (exact / any case / prefixes):
   - Postgres, Redshift: `information_schema`, `pg_catalog`, `pg_toast` / — / `pg_temp_`, `pg_toast_temp_`
   - MySQL, MariaDB: `mysql`, `sys` / `information_schema`, `performance_schema` / —
   - SQL Server: — / `information_schema`, `sys` / —
   - ClickHouse: `system`, `information_schema`, `INFORMATION_SCHEMA` / — / —
   - Snowflake: `INFORMATION_SCHEMA` / — / —; Oracle: `SYS`, `SYSTEM` / — / —
   - DuckDB: — / `information_schema`, `pg_catalog` / —
   - Trino, Presto, Athena, Databricks, Spark, BigQuery: — / `information_schema` / —
   - SQLite: none
   (default)
2. **Match as the database resolves the name**: exactly by denoted name (a `quoted_name` or a name needing quotes is exact; a plain one is folded by the dialect's `identifier_folding`), except names the database reserves in every case, matched case-insensitively whether quoted or not. Options weighed: exact vs case-insensitive (status quo). Exact keeps a ClickHouse / MySQL user database `System` / `SYS`; case-insensitive would lose it silently. (user) The any-case refinement for MySQL `information_schema` / `performance_schema`, SQL Server, DuckDB, the Trino family, Databricks / Spark and BigQuery follows from the probes. (default)
3. **Each dialect declares only names its server has**; `sys_temp` is dropped (no supported server has it). No name filtered today on a server that has it stops being filtered. (default)
4. **Oracle in scope**: `OracleDialect.reflect_schema_locations` (sqlglot AST, one query) leaves out every `ALL_USERS` row with `ORACLE_MAINTAINED = 'Y'` (12.1+; SLayer models 12.2+), names keeping SQLAlchemy's spelling; `SYS` / `SYSTEM` are declared by name. Options weighed: in scope vs a separate issue. (user)
5. **`$`-name denotation bug → DEV-2620**. Options weighed: separate issue / in scope / untracked. (user)
6. **Align `tests/test_schema_scope.py::TestSystemSchemaFilter`** to per-dialect, as-stored matching: per-dialect positives; `INFORMATION_SCHEMA` / `PG_Catalog` on Postgres and `System` on ClickHouse become negatives; `sys_temp` dropped; cross-dialect negatives (`mysql`, `sys`, `system` on Postgres) added. (user)
7. **Spec home**: new capability `models/ingest-scope`, under the existing cross-cutting `models` mapping — no `index.yaml` edit. (default)
8. **SQL Server role schemas stay ingestable**: `db_*` and `guest` belong to users' roles, not server bookkeeping. (default)
9. **Oracle requested maintained users** — Codex flagged that ingesting a requested `XDB` contradicts "never ingested". Options weighed: (A) keep the approved behaviour and word the spec precisely (listing leaves out every maintained user; `SYS` / `SYSTEM` refused by name; another maintained user requested by name is ingested) vs (B) a live `ORACLE_MAINTAINED` read in the request and drift paths, a new `database/client-contract` hook every `SqlClient` must honour. A taken: no client-contract change for a Tier-2 explicit-request edge, and an explicit request is honoured as for any unlisted schema. (user) — Codex's wording point folded (codex).
10. **Quoted and mixed-case requests** are matched through the existing denotation rule (ClickHouse `"System"` ingested, `"system"` skipped; SQL Server `"Sys"` skipped); tested. (codex)
11. **Drift tests** cover a persisted `system` / `information_schema` default and quoted user names `"System"` / `"system.x"` still read; catalog-qualified variants are not added, since no catalog behaviour changes. (codex)
12. **Per-dialect coverage**: one matcher test parameterized over every registered dialect (own names, case, quoting, prefixes, dotted names, cross-dialect names); scope-path tests (listed / requested / persisted) on representative dialects, since all paths share the matcher; `system_catalogs` behaviour asserted unchanged. (codex)
13. **ClickHouse `system` as a catalog** — rejected (codex): the probe shows SLayer's ClickHouse listing returns every database with `catalog=None`, `system` included; the ClickHouse integration test pins it end to end.
14. **Existence is not the listing** — CodeRabbit: Oracle's filtered listing made `_schema_listed` treat a maintained user as absent (explicit `XDB` scanned empty; an existing `XDB` dataset read as dropped). `SqlDialect.reflect_schema_exists` answers existence (base: listed; Oracle: unfiltered `ALL_USERS`), and the client's existence check reads it. Options weighed: dialect hook / client-contract method / static names. (user)

## Risks / Trade-offs

- [A driver reporting a system schema in an unexpected case would let it through exact matching] → every Tier-1 spelling is probe-pinned, and the integration suites assert the `--all-schemas` scope per database.
- [Oracle's half is verified nightly, not on push (Tier 2)] → run the Oracle integration suite locally (image cached) before the push.
- [A user schema on Postgres named `mysql` / `sys` / `system` starts being ingested by `--all-schemas`] → intended: it is user data the global list hid.
