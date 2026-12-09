## 1. Tests (pr-tests; each fails before the fix, except where noted)

- [ ] 1.1 Unit, in-process DuckDB with a default schema plus unrelated schema `other` and a spy on the client's object listing and reflection calls: explicit validation of bare datasets lists/introspects nothing in `other` and gives the same verdicts as without `other`; verify the test fails on current code
- [ ] 1.2 Unit, same fixture: query-time attribution of a failing query over a bare dataset lists/introspects nothing in `other`; verify it fails on current code
- [ ] 1.3 Unit: default schema with tables `a`, `b`, `c`, one dataset over `a` → only `a` is introspected; verify it fails on current code
- [ ] 1.4 Unit: qualified `other.orders` with a dropped column → column edit reported (guard; passes before and after)
- [ ] 1.5 Unit: one dataset qualified to `other` plus one bare default-schema dataset with a same-named twin in `other`, both unchanged → no entries (default schema in scope, dual-keying); guard
- [ ] 1.6 Unit: dropped bare table and dropped qualified table → `WholeDatasetDelete` each; dataset qualified to a vanished schema → `WholeDatasetDelete` (guards)
- [ ] 1.7 Unit: `sql`-mode dataset joining a bare default-schema table to `other.items` (aliases; and a CTE variant) with an unrelated schema `third` → nothing in `third` listed/introspected; DuckDB attached-catalog variant keeps resolution in the attached catalog
- [ ] 1.8 Unit: every wanted object listed but unreadable → no entries; mixed readable/unreadable → no entry for the unreadable dataset only
- [ ] 1.9 Unit, SQLite: full ingest of `customers`/`orders` (FK), then re-ingest with `include_tables=["orders"]` → no relationship drop reported; verify it fails on current code
- [ ] 1.10 Unit: the BigQuery sweep's pure selection function keeps young, non-prefixed and creation-time-unknown datasets and selects prefixed ones older than 6 h
- [ ] 1.11 BigQuery integration: `test_bare_models_resolve_in_the_url_dataset` also asserts no REST request path or `INFORMATION_SCHEMA` query during validation names the second dataset (runs only with credentials; `GCP_PROJECT_ID=motley-test` locally)

## 2. Drift scope (product code)

- [ ] 2.1 `_live_schema_refs`: scope = connection default schema (always) + schemas the checked datasets reference, resolved through the existing catalog-attaching resolver; no all-schemas branch for drift; verify 1.1, 1.5, 1.6 pass
- [ ] 2.2 Explicit validation introspects only the wanted objects (same filtering as the snapshot path, no fact reuse); verify 1.3 passes
- [ ] 2.3 Snapshot `_catalog` uses the same scope; verify 1.2 passes
- [ ] 2.4 `sql`-mode source introspection uses the same scope; unattributable sources fall back to trials/result types only; verify 1.7 passes
- [ ] 2.5 Fail-closed guard over the wanted set (every wanted listed object unreadable → `IntrospectionUnavailable`); verify 1.8 passes
- [ ] 2.6 Ingest validation passes every stored dataset name of the datasource as `available_in_ds`; verify 1.9 passes
- [ ] 2.7 Run the local test scope (`la-affected-tests --base main` + schema-drift, ingestion, validate-models tests); all green

## 3. BigQuery module and CI

- [ ] 3.1 Sweep in `bq_dataset` before creation: `slayer_test_*` older than 6 h, `not_found_ok=True`, unknown creation time skipped; verify 1.10 passes and a local run removes the leftovers in `motley-test`
- [ ] 3.2 Run `tests/integration/test_integration_bigquery.py` locally against `motley-test` with the API-call profiler and confirm drift tests no longer touch other datasets; verify 1.11 passes
- [ ] 3.3 Run two copies of the module concurrently against `motley-test` (separate processes, started together); both pass. Then remove the `concurrency` block from the `bigquery-example` job in `.github/workflows/ci.yml` and its comment; verify `actionlint`/workflow syntax passes
- [ ] 3.4 After the CI run on the PR, read the step's duration and set `timeout-minutes` of the `bigquery-example` test step to ≈2× that, rounded up; verify the next CI run passes inside it

## 4. Gates

- [ ] 4.1 `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs baseline), `poetry run la-arch-check`; all clean
