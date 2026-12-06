## 1. Tests for the new test infrastructure (pr-tests stage; each fails until its section lands)

- [x] 1.1 `--store-test-durations` recorder: pytester test that per-nodeid setup/call/teardown seconds are written
  (controller only under xdist), alongside the existing per-module file; verify it fails before 2.1
- [x] 1.2 sqlite-twins hook: pytester tests — a sqlite/duckdb sibling pair marks only the sqlite item `nightly`;
  differently named, indirect and class-level params pair correctly; a sqlite-only test (no duckdb sibling) stays
  unmarked; xfail/skip markers survive; lookalike ids that differ elsewhere are not paired; modules on the Ossie
  exemption list are never marked
- [x] 1.3 Ossie PR-coverage guard: a collection test asserting every suite `compatibility/ossie-compliance` ("The gate
  runs on pull requests, nightly and weekly") requires on PRs collects non-`nightly` on both SQLite and DuckDB,
  including the completeness and compliance-page checks; enumerate each spec clause → module/nodeid mapping in the
  test
- [x] 1.4 Template cache (W1) tests: key includes dialect, seed module+qualname+defaults+kwdefaults, datasets JSON,
  datasource, validate, datasource fields; closure/partial/lambda/local seeds are rebuilt each time; two callers get
  independent copies (a write in one is invisible in the other); WAL/SHM sidecars are copied; the copied store holds no
  template path; works for YAML and SQLite storage and for SQLite and DuckDB databases; `access_store` likewise
- [x] 1.5 Dry-run store cache tests: same key → one store build; different datasets/dialect/validate → separate
  builds; a failing save is not cached (raises on every call); every call gets a fresh engine
- [x] 1.6 `checked_setup()` tests: inside it the embedding channel is off, `SLAYER_VALIDATE_SCOPES` and
  `SLAYER_VALIDATE_ZONED_READS` are set, and the render/reparse/one-relation laws report a violation
- [x] 1.7 Failure-accumulator helper tests: runs every case after a failure, reports every failing case id and message,
  re-emits each failing case alone
- [x] 1.8 OSI round-trip coverage check tests: a payload set missing a field, a metric's grouped or ungrouped run, or a
  relationship route fails the check
- [x] 1.9 Codex review of the tests against this plan; fold or record each finding

## 2. Measurement

- [x] 2.1 Implement `--store-test-durations` in `tests/_sharding.py`; ci.yml passes it and uploads the file in the
  `shard-durations-*` artifact; verify 1.1 passes
- [x] 2.2 Record the before figures on DEV-2576: the 13,671 s PR-run median (runs listed in design.md Context) and the
  per-module baseline from the same runs (the merge base records no per-test durations)

## 3. Nightly tier

- [x] 3.1 Register the `nightly` marker in pyproject; ci.yml unit run uses `-m "not integration and not nightly"`;
  verify `pytest --collect-only -m nightly` lists exactly the tier's items
- [x] 3.2 Mark the upgrade-corpus group (module-level and per-param marks as in design D2); verify 1.8.2 corpus and the
  non-v0_10_2 params of test_law_load_never_writes still collect on PRs
- [x] 3.3 Mark test_hang_watchdog.py and test_release_gate.py `nightly`
- [x] 3.4 Implement the sqlite-twins hook in tests/conftest.py with the Ossie exemption list; verify 1.2 and 1.3 pass
  and report the count of marked items
- [x] 3.5 Add `.github/workflows/nightly.yml`: cron + workflow_dispatch + pull_request; `changes` job (fetch-depth 0,
  base SHA from the event) and one job per group with its path filter (design D2); verify with `actionlint` and a
  workflow_dispatch run on the PR branch

## 4. Shared builders and caches

- [x] 4.1 `checked_setup()` in tests/conftest.py; verify 1.6 passes
- [x] 4.2 Audit callers of `seeded_exec_engine`, `access_store` and `_engine_generate` for monkeypatches a seed or
  save path reads; record the uncached callers in the code with a terse comment
- [x] 4.3 W1 template cache in `seeded_exec_engine` and `access_store` (built inside `checked_setup()`); verify 1.4
  passes and the model_access family passes
- [x] 4.4 Route the per-issue `make_exec_engine` copies and `build_exec_engine` callers through the template path;
  verify each routed module passes
- [x] 4.5 Dry-run store cache in `_engine_generate`; verify 1.5 passes and the golden suites pass unchanged
- [x] 4.6 Failure-accumulator helper in tests/ (one module); verify 1.7 passes

## 5. Approved reductions

- [x] 5.1 OSI round trip: batched matrix, mechanical coverage check, `_field_shape` extended, masked and worked-example
  trims, timeout marker removed; verify 1.8 and the module pass, module time < 60 s locally
- [x] 5.2 Old-store merges 1–5 (design D3); verify every moved assertion still runs (grep for each) and the modules pass
- [x] 5.3 M1 + M2 test_dev2120_library_matrix (accumulator, per-case re-emit); verify every case × non-local dialect is
  still emitted (count check in the test)
- [x] 5.4 M3-T2 test_dev2169_dialect_library_support; verify the coverage check still lists every registered dialect
- [x] 5.5 M4 date_functions TestHooks per-dialect loop; verify the same checks run per (case, dialect)
- [x] 5.6 M5 test_dev2101_sql_forms batching; M6 test_dev2446_author_casts deletions + emission batching
- [x] 5.7 M7 test_ossie_l2_differential closure merge (unit + integration module)
- [x] 5.8 M8 test_dev2243_corpus restructure; verify 1.3 still holds (every document × Tier-1 dialect compiled on PRs)

## 6. Mechanical speed-ups

- [x] 6.1 Module-scoped engines per design D5 (each module: writers keep private fixtures); test_dev2420 `outcome()`
  takes SQL from the execute response; verify each module passes under `-n 8 --dist worksteal` and the resource laws
  stay green
- [x] 6.2 test_dev2189_rls_parity: one Postgres database per module via DatabaseJanitor
- [x] 6.3 Run-wide demo store copy in conftest; otel demo fixture; demo_conn class scope; jaffle-healing shared setup;
  dev2475 findings fixtures; OSI-vocabulary shared import; upstream_reports run-wide; scott tables cache; date-function
  cases cache; usage-reporting demo test on jaffle_generator
- [x] 6.4 Fake slayer lazy MCPServer import; CaptureServer poll_interval=0.02; pre-seeded store copy in
  test_server_shutdown and test_mcp_startup_gate (fresh store kept where a test asserts seeding)
- [x] 6.5 W3: test_tier2_connection_tls collects only when the factory cache held an engine; verify the resource laws
  stay green

## 7. Verification and figures

- [x] 7.1 Lint (`ruff check slayer/ tests/`), `basedpyright` (no new errors vs baseline), `la-arch-check`
- [ ] 7.2 Three CI runs of the final branch; record on DEV-2576 the PR-run median, the nightly-tier median and the
  combined executed test-seconds, against the merge base measured in the same window
- [ ] 7.3 Refresh tests/shard_durations.json from ≥3 post-change runs (`python -m tests._sharding`)
- [ ] 7.4 Record the production costs left (DEV-2580, DEV-2236, DEV-2543) as the reason for any remaining slow modules
  on DEV-2576
