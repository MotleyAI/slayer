## 1. Tests (pr-tests; each fails before the fix, except where noted)

- [x] 1.1 Unit, in-process DuckDB with a default schema plus unrelated schema `other` and a spy on the client's object listing and reflection calls: explicit validation of bare datasets lists/introspects nothing in `other` and gives the same verdicts as without `other`; verify the test fails on current code
- [x] 1.2 Unit, same fixture: query-time attribution of a failing query over a bare dataset lists/introspects nothing in `other`; verify it fails on current code
- [x] 1.3 Unit: default schema with tables `a`, `b`, `c`, one dataset over `a` → only `a` is introspected; verify it fails on current code
- [x] 1.4 Unit: qualified `other.orders` with a dropped column → column edit reported (guard; passes before and after)
- [x] 1.5 Unit: one dataset qualified to `other` plus one bare default-schema dataset with a same-named twin in `other`, both unchanged → no entries (default schema in scope, dual-keying); guard
- [x] 1.6 Unit: dropped bare table and dropped qualified table → `WholeDatasetDelete` each; dataset qualified to a vanished schema → `WholeDatasetDelete` (guards)
- [x] 1.7 Unit: `sql`-mode dataset joining a bare default-schema table to `other.items` (aliases; and a CTE variant) with an unrelated schema `third` → nothing in `third` listed/introspected; DuckDB attached-catalog variant keeps resolution in the attached catalog
- [x] 1.8 Unit: every wanted object listed but unreadable → no entries; mixed readable/unreadable → no entry for the unreadable dataset only
- [x] 1.9 Unit, SQLite: full ingest of `customers`/`orders` (FK), then re-ingest with `include_tables=["orders"]` → no relationship drop reported; verify it fails on current code
- [x] 1.10 Unit: the BigQuery sweep's pure selection function keeps young, non-prefixed and creation-time-unknown datasets and selects prefixed ones older than 6 h
- [x] 1.11 BigQuery integration: `test_bare_models_resolve_in_the_url_dataset` also asserts no REST request path or `INFORMATION_SCHEMA` query during validation names the second dataset (runs only with credentials; `GCP_PROJECT_ID=motley-test` locally)

## 2. Drift scope (product code)

- [x] 2.1 `_live_schema_refs`: scope = connection default schema (always) + schemas the checked datasets reference, resolved through the existing catalog-attaching resolver; no all-schemas branch for drift; verify 1.1, 1.5, 1.6 pass
- [x] 2.2 Explicit validation introspects only the wanted objects (same filtering as the snapshot path, no fact reuse); verify 1.3 passes
- [x] 2.3 Snapshot `_catalog` uses the same scope; verify 1.2 passes
- [x] 2.4 `sql`-mode source introspection uses the same scope; unattributable sources fall back to trials/result types only; verify 1.7 passes
- [x] 2.5 Fail-closed guard over the wanted set (every wanted listed object unreadable → `IntrospectionUnavailable`); verify 1.8 passes
- [x] 2.6 Ingest validation passes every stored dataset name of the datasource as `available_in_ds`; verify 1.9 passes
- [x] 2.7 Run the local test scope (`la-affected-tests --base main` + schema-drift, ingestion, validate-models tests); all green

## 3. BigQuery module and CI

- [x] 3.1 Sweep in `bq_dataset` before creation: `slayer_test_*` older than 6 h, `not_found_ok=True`, unknown creation time skipped; verify 1.10 passes and a local run removes the leftovers in `motley-test`
- [x] 3.2 Run `tests/integration/test_integration_bigquery.py` locally against `motley-test` with the API-call profiler and confirm drift tests no longer touch other datasets; verify 1.11 passes
- [x] 3.3 Remove the `concurrency` block and its comment from `bigquery-example` in `ci.yml`. Give the gate's `server` job `group: ${{ format('ossie-gate-{0}-{1}', matrix.engine, github.run_id) }}` for every engine and drop its BigQuery comment. Delete `tests/test_workflow_bigquery_concurrency.py`. Replace `test_bigquery_keeps_its_cross_pr_queue` with a check that `bigquery-example` has no `concurrency` block. Workflow syntax passes.
- [ ] 3.4 After the CI run on the PR, read the step's duration and set `timeout-minutes` of the `bigquery-example` test step to ≈2× that, rounded up; verify the next CI run passes inside it

## 4. Gates

- [x] 4.1 `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs baseline), `poetry run la-arch-check`; all clean
