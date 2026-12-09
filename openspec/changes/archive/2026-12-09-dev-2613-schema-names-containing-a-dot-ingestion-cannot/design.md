## Context

See proposal.md — Why. The joined schema token is built by `SchemaRef.token` / `reflection.schema_token()` and
split by `schema_ref_from_token`, `SchemaRef.qualify` (on `requested`), `is_system_schema`, `client._schema_listed`
and `ingestion._ref_from_token`; drift matches rendered strings (`_live_object_keys`, `_sql_table_candidates`,
`_Catalog.refs_for` / `listed_for`, `_dataset_schema_tokens`); re-ingest compares stored and fresh `sql_table`
text (`ingestion._merge_one_table`).

Live probe of 2026-12-09 (SQLAlchemy 2.0.49) — a namespace `sales.v1` with table `orders`:

| Database | Inspector `schema='sales.v1'` | Working Inspector argument |
|---|---|---|
| Postgres, MySQL, ClickHouse, Trino, SQLite | works | raw; a quoted argument silently finds nothing |
| SQL Server (pyodbc) | split into db `sales`, schema `v1` | `[sales.v1]` |
| Snowflake (snowflake-sqlalchemy 1.10) | split; `quoted_name(..., quote=True)` is split too | `"sales.v1"` (exact case) |
| DuckDB (duckdb_engine 0.17) | `get_schema_names()` raises `ValueError`; no form works | none — `duckdb_schemas()` / `duckdb_tables()` / `duckdb_views()` report it |
| BigQuery | dataset ids reject dots | — |

## Goals / Non-Goals

**Goals:** one structured schema identity end to end; one reader/writer of schema spellings; one dialect hook per
driver quirk; drift and re-ingest decided by identity, never by spelling.

**Non-Goals:**
- BigQuery (no dotted dataset ids); `schema_description(schema, configured_schema)` stays a string (BigQuery-only).
- Changing how drift compares names beyond spelling equivalence (case-insensitive collations stay as today).
- Tier-2 dialects beyond reading `schema_name` through the reader (their URLs get the denoted name, unchanged for
  plain names).
- Upstreaming the `duckdb_engine` fix.

## Decisions

### Shape

- `SchemaLocation(name, catalog)` lives in `slayer/sql/dialects/reflection.py` beside `TableLocation`; parts keep
  SQLAlchemy's spelling (`quoted_name` where needed). `TableLocation` exposes its schema location. `SchemaRef`
  holds a `SchemaLocation` plus `explicit` / `is_default`. `SchemaRef.token`, `schema_token()`,
  `schema_ref_from_token()` and `ingestion._ref_from_token` are deleted.
- Identity: the tuple of each part's denoted name (the exact name the database stores, `sql.naming.denoted_name`),
  the connection's own catalog dropped and an absent schema meaning the connection default. Quote flag and fold
  are resolved into the denoted name before any comparison. Dedup, `own_by_name`, the drift live map, the drift
  snapshot cache (`_Catalog.refs_for`, `listed_for`) and the enumeration-failure fallback all key by it.
- `SqlClient` gains `list_schema_locations()` and `list_schema_objects(location)`. One compat function serves them
  from a client's `list_schemas()` / `list_objects(str)` (today's token rule) with a `FutureWarning`; SLayer's
  `live_schema` adapter and `DelegatingSqlClient` both use it, so a delegating client over a string-only inner
  client works. The default client's old methods are implemented over the new ones, rendering the legacy tokens,
  and warn.
- Dialect hooks:
  - Inspector schema argument from a location (replaces every `schema_token` use: listing, columns, PK, FKs,
    unique keys, indexes, comments, `has_table`): base raw; SQL Server `[name]` when the name holds a dot, except
    its table-comment read, which takes the raw name (probe); Snowflake `"name"` exact-case when it holds a dot,
    catalog prefixed when set.
  - Current catalog: DuckDB / Postgres `current_database()`, Trino `current_catalog`, SQL Server `DB_NAME()`,
    Snowflake `CURRENT_DATABASE()`; none on MySQL, ClickHouse, SQLite (no catalog level — a SQLite attached
    database is a schema). Replaces `schema_scope._current_database`.
  - System catalogs (DuckDB `system`, `temp`); the system-schema name and `pg_temp_` / `pg_toast_temp_` prefix
    rules stay, applied to the location's name — never to a dot-split part.
- DuckDB lists schemas, tables and views and reads table comments and existence from `duckdb_schemas()`,
  `duckdb_tables()`, `duckdb_views()`, built as sqlglot AST like its column and key reads.
- Schema spellings: parsing by SLayer's identifier rule in `slayer/sql/naming.py`; resolution against the
  connection in `schema_scope`. Precedence:
  1. quoted parts, or a single part, mean what they say;
  2. on DuckDB an unquoted two-part spelling is catalog.schema (as before);
  3. elsewhere an unquoted two-part spelling is catalog.schema only when its first part denotes the current
     catalog; otherwise — or when the current catalog cannot be read — the whole raw text is one schema name,
     with a `FutureWarning` to quote it;
  4. more than two unquoted parts: the old reading (DuckDB first-dot split, else raw), with a `FutureWarning`.
  In drift, a `sql_table` this cannot resolve, or one naming an unreachable catalog, gives no verdict.
  Every consumer reads through it: scope resolution, persisted `datasource.schema_name` (Snowflake connection
  setup, the Tier-2 URLs, the forced-filter column probe in `query_engine`, `type_refinement`, drift's default),
  dbt `requested_schema_ref`. Snowflake emits `USE SCHEMA` as an AST quoted identifier and passes no non-plain
  schema in its URL.
- One quote-aware list splitter for the CLI `--schema` and MCP `schemas` (commas outside quotes; doubled quote
  escapes; empty entries dropped).
- Writer: hints, skipped-schema entries and the empty-ingest schema list print the spelling that reads back;
  `sql_table` for an explicit request is written from the parsed location (catalog only when typed).
- Re-ingest compares stored and fresh `sql_table` by identity: same identity, different spelling → updated in
  place, stored spelling kept; a different identity keeps today's twin rules.

### Decisions log

1. Contract shape — options: change `list_schemas` / `list_objects` types in place; new methods plus deprecated
   string methods with fallback. Taken: new methods `list_schema_locations()` / `list_schema_objects(location)`,
   string methods deprecated with fallback, removed in 3.0 — gateways override these methods, and deprecations get
   warnings, not breaks. (user)
2. Reading schema spellings — options: SLayer's identifier rule everywhere with a deprecated raw fallback; raw
   text except whole-quoted, DuckDB splitting. Taken: identifier rule + deprecated fallback — one reader, one
   meaning across databases, printed spellings paste back. (user)
3. Comma-holding schema names — options: in scope (split outside quotes); left out. Taken: in scope for the CLI
   `--schema` and MCP `schemas`. (user)
4. arc42 principle — options: add `system.arc42.md` §3 item 15; rely on specs only. Taken: add, worded:
   "15. **One schema identity**: a schema travels as its catalog and name, never as text joining them; every schema spelling a user types or SLayer prints is read and written by SLayer's identifier rule. [enforced: test:tests/test_law_one_schema_identity.py]"
   (user, approved wording)
5. Structural fix over instance fix: structured identity, one Inspector-argument hook, DuckDB catalog reads.
   (default — structural-bias rule)
6. Leave `duckdb_engine`'s Inspector for schemas: no token form represents a dotted schema (probe). (default)
7. Per-driver Inspector quoting: SQL Server `[name]`, Snowflake `"name"`; raw elsewhere, where quoting breaks
   lookup (probe). (default)
8. BigQuery out of scope; `schema_description` stays a string. (default)
9. Response fields keep their names (`other_schemas`, `skipped_schemas[].token`); values become read-back
   spellings. (default)
10. Drift identity by denoted names, own catalog and default schema normalised; bare semantics unchanged;
    unresolvable spelling → no verdict. (default)
11. Deprecations documented in the pages describing each feature; no new upgrading page. (default)
12. Identity defined as denoted names with quote flag and fold resolved before comparison, used for dedup,
    `own_by_name`, live map and caches. (codex)
13. Snowflake Inspector argument `"name"` tested on listing, columns, PK, FK, unique keys, comment, existence.
    (codex)
14. SQLite attached-database catalog policy — rejected (codex): SQLite has no catalog level; an attached database
    is the schema, its structure already read from SQLite's own catalog by schema; the dotted ATTACH is covered by
    the Tier-1 scenarios.
15. Current-catalog dialect hook (DuckDB / Postgres / Trino / SQL Server / Snowflake; none on MySQL, ClickHouse,
    SQLite) decides catalog reachability. (codex)
16. Re-ingest compares `sql_table` by identity; a same-identity different spelling is updated in place, stored
    spelling kept. (codex)
17. Drift snapshot cache and enumeration-failure fallback keyed by identity; an unlistable database never deletes
    a dotted schema's model. (codex)
18. `type_refinement`, the forced-filter column probe and dbt `requested_schema_ref` read through the reader and
    carry locations. (codex)
19. Persisted `schema_name` is a spelling read by the reader for every consumer; Snowflake builds `USE SCHEMA` as
    an AST quoted identifier and accepts a non-plain default schema instead of refusing it. (codex)
20. One compat function serves the location methods from string-only clients, used by the adapter and by
    `DelegatingSqlClient`. (codex)
21. Exact spelling precedence (decision "Schema spellings" above); unreadable current catalog → raw reading. (codex)
22. System-schema filtering structured: system catalogs a dialect fact, name and prefix rules on the location's
    name. (codex)
23. One shared quote-aware splitter for the CLI and MCP (doubled-quote escapes, mixed entries, empties dropped).
    (codex)
24. Every Inspector `schema=` argument (columns, PK, FKs, unique keys, indexes, comments, existence, listing) goes
    through the hook; tests reflect a dotted schema through each. (codex)
25. Negative coverage added: same-identity spellings, inaccessible catalog, partial listing failure, bare datasets
    beside a same-named table elsewhere, dotted user schemas named like system ones. (codex)
26. SQL Server's Inspector reads, the table comment included, take the schema as one SQLAlchemy quoted name
    (`quoted_name(name, True)`): `[name]` splits a name holding `]` at its dot (probe of 2026-12-09). (probe)

## Risks / Trade-offs

- [A Postgres database named `sales` holding schemas `v1` and `sales.v1`: `--schema sales.v1` now reads as `v1`]
  → documented in `docs/concepts/ingestion.md`; quoting picks the dotted schema.
- [A third-party client whose tokens were already ambiguous stays ambiguous] → the `FutureWarning` names the
  location methods.
- [Snowflake / SQL Server Inspector quirks may differ across driver versions] → the hook is the only place they
  live, pinned by integration tests on each.
- [The law test's source scan bans names, not every possible join] → the behavioural half runs every surface
  round-trip.

## Migration Plan

No stored data changes. Deprecated forms keep working with a `FutureWarning` until 3.0; docs name the
replacements.
