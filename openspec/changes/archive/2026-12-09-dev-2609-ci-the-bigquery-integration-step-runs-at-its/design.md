## Context

Profile of the BigQuery integration module (local, every REST call recorded per test): 1,417 s total, 1,147 s (81%) in tests whose time is drift-check metadata calls — `list_datasets`, `list_tables`, `tables.get` and `INFORMATION_SCHEMA.COLUMNS` queries against every `slayer_test_*` dataset in the project (16 leaked datasets, ~110 tables). The rest is real query work (`test_dev2120_library`: 227 sequential queries; `test_lists`: 47).

Code paths in `slayer/live_schema/schema_drift.py`:
- Explicit validation: `validate_datasource` → `_collect_sql_table_diffs` → `_live_schema_for_datasource(schema=None)` → `_live_schema_refs` resolves `all_schemas=True` (every own-catalog schema), `_list_live_objects` lists each, `_collect_live_tables(wanted=None)` introspects every listed object.
- Query-time attribution: `DriftSnapshot.live_tables` filters introspection by `wanted`, but `_catalog` still calls `_live_schema_refs(schema=None, …)` and lists every schema.
- The datasets'-schemas-plus-default branch of `_live_schema_refs` exists today only as the enumeration-failure fallback.
- `sqlalchemy-bigquery` calls `list_datasets` inside every table/view listing, so each listed schema costs several requests.

Ingest validation (`slayer/live_schema/ingestion.py`, ~line 2075) passes only in-scope datasets to `validate_datasource`, so `available_in_ds` defaults to that subset and `_diff_sql_table_relationships` reports relationships to out-of-scope stored datasets as dropped (reproduced on SQLite with `include_tables=["orders"]`).

Leaked datasets come from runs killed before module teardown (CI step timeout, cancelled job, local Ctrl-C).

Principles that apply: system §3.4 (SQL as sqlglot AST, for any new catalog SQL), §3.5 (async-first), §3.6 (Pydantic, no dataclasses); `python.live_schema` §3.2 (one treatment per model source — table-backed and `sql`-mode get the same scope). No architecture harness changes.

## Goals / Non-Goals

**Goals:**
- Drift checks cost O(referenced schemas + named objects), independent of the rest of the database.
- The BigQuery step finishes well inside a lowered limit, every assertion kept.
- Leaked test datasets are reclaimed automatically.
- Scoped ingest stops reporting relationships to stored out-of-scope datasets as dropped.

**Non-Goals:**
- Parallelising the query-heavy BigQuery tests (user decision: stay sequential).
- An `if: always()` CI cleanup step or ownership labels on test datasets (user decision / rejected Codex finding).
- DEV-2531 (Snowflake: the drift check misses `schema_name` as the default schema) — related code, separate issue; not claimed fixed here.
- Reducing `sqlalchemy-bigquery`'s per-listing `list_datasets` calls.
- Ingest's own scope semantics (`schema` / `schemas` / `all_schemas`).

## Decisions

1. **The drift-scope fix is in this change** (options: in scope / separate issue). Taken: in scope — the slowness is this product bug; the debris only exposed it. (user)
2. **Debris sweep**: at module start, delete `slayer_test_*` datasets created more than 6 hours ago, `not_found_ok` (options: sweep only / sweep plus an `if: always()` CI cleanup step labelled per run). Taken: sweep only — once drift is scoped, debris costs only storage. (user)
3. **Query-heavy BigQuery tests stay sequential** (options: sequential / opt-in helper concurrency or `xdist_group`). Taken: sequential — post-fix estimate ~2–2.5 min on CI; the shared helpers pin sequential execution for every backend and `test_sql_mode_list_retype` depends on module order. (user)
4. **New step limit** = about twice the measured post-fix CI step time, rounded up to a whole minute. (default)
5. **Scope rule** = default schema + schemas the checked datasets reference; today's fallback branch becomes the only branch. Follows from "A bare sql_table resolves in the connection's default schema": nothing else can change a verdict. (default)
6. **Explicit validation gains `wanted` filtering** but still reuses no facts ("Explicit validation SHALL NOT use reused facts"). (default)
7. **Schema-name enumeration stays allowed** (one call; used for spelling resolution and to detect a vanished schema); listing objects in or introspecting an unreferenced schema is not. The BigQuery assertion checks that no request path or `INFORMATION_SCHEMA` query names the second dataset. (codex)
8. **The default schema is always in scope**, also when every checked dataset is qualified and enumeration succeeds; tested with a qualified dataset plus a bare default-schema twin, covering default-schema dual-keying. (codex)
9. **The "every table failed" guard applies to the wanted set**: every wanted, listed object unreadable → no verdict; mixed → no verdict only for the unreadable dataset. (codex)
10. **`sql`-mode datasets whose sources cannot be attributed** are checked through query trials / result types, never a catalog scan; unit-tested with qualified join, alias, CTE and a DuckDB attached catalog. Snowflake/Databricks catalog tokens are covered by the shared code path only (no live test). (codex)
11. **The sweep skips any dataset whose creation time cannot be read**, and a test proves young and non-prefixed datasets are kept. (codex)
12. **Ownership labels on test datasets** — rejected (codex): `slayer_test_` is our convention in a test-only project, no other writer uses it, and a label would leave today's unlabelled leftovers unswept forever.
13. **Scoped-ingest relationship targets are judged against every stored dataset** of the datasource (options: in scope / separate issue). Taken: in scope — same `validate_datasource` call; the false drop appears in the ingest report (CLI, MCP, REST), where acting on it removes a valid relationship (`validate-datasets --force-clean` validates the whole datasource and never sees it). (user)
14. **Drop the shared BigQuery concurrency group from `bigquery-example` and the Ossie gate** (options: drop / keep). Both 57b523f40 and DEV-2483's decision 1 justified it by whole-project drift scans reading another run's datasets mid-create/drop; this change scopes drift to the default and named datasets. Audit: the integration module and the gate both use per-run random dataset names, neither ingests or enumerates the project, and the example server reads only a public dataset. Two concurrent module runs against `motley-test` passed. Taken: drop. (user)

## Risks / Trade-offs

- [A scoping bug hides a dropped table, so `--force-clean` misses a `WholeDatasetDelete`] → every existing schema-drift scenario keeps passing; new scenarios for qualified, bare, vanished-schema and unreadable cases.
- [Catalog-qualified tokens (DuckDB attached catalogs, Snowflake, Databricks) resolved differently once enumeration no longer picks the refs] → refs still go through the same resolver that attaches the current catalog; DuckDB attached-catalog unit test.
- [The sweep deletes a live dataset] → 6-hour age floor (runs take ≤ ~40 min locally), prefix filter, unreadable creation time skipped.
- [A cross-run dependency surfaces once BigQuery runs overlap] → two concurrent module runs passed; the gate's datasets are per-run.
