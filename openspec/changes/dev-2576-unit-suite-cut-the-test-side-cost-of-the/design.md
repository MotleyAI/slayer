## Context

See proposal.md for the motivation.

**Baseline.** 14,365 s summed unit-test duration: the median of the `shard-durations-3.11-*` artifacts over `main`
runs 46732600446, 46896442191, 46933492074, 47065898828 and 47295658974.

**Where the time goes** (a full local `--durations=0` run, 2026-12-04, 72,573 tests, 7,352 worker-s):
- **Tests that run on both SQLite and DuckDB** (11,789 pairs) carry about 40% of the time.
- **Untouched modules.** The modules no targeted fix reaches hold 63%. A third of that is setup: one seeded database and
  store built per test.
- **The rest:**
  - a few process- and sleep-bound tooling suites;
  - matrices that cross axes their specs don't require;
  - production planning and storage cost, which is out of scope (DEV-2580, DEV-2236, DEV-2543).

**Issue rules.** Every test keeps what it asserts. Mechanical changes are fine. Changing or removing an assertion, or
dropping a test case, needs the user's explicit approval. Every such approval is in the decisions below.

**Applicable principles.**
- `architecture/*.arc42.md` principles bind production code; this change touches none.
- The test-enforced principles must stay enforced on every PR. `python.storage.arc42.md:30` (loads never write) is
  enforced by `tests/test_law_load_never_writes.py`; its non-`v0_10_2` params stay on PRs.
- The function-scoped autouse laws in `tests/conftest.py` must keep covering every statement a test build emits.

## Goals / Non-Goals

**Goals:**
- Cut the PR unit run's summed duration by at least 20% (≤ 11,490 s).
- Report honestly what is selection (tests moved to the nightly tier) and what is cheaper tests.

**Non-Goals:**
- Production cost:
  - planner-side per-query cost (DEV-2580);
  - the storage read path (DEV-2236);
  - the stored-format per-save cost (DEV-2543).
- Changing sleep or timeout values in any test.
- Parallelising the release gate's legs.
- Deciding the oldest supported store version. The stored-upgrade spec still requires 0.10.2 stores to work, and its
  tests still run, nightly and path-gated.
- The Trino gap in the date-function goldens (DEV-2581).

## Decisions

### D1. Measurement

- **Per-test durations.** `tests/_sharding.py`'s recorder gains `--store-test-durations PATH`: per-node-id seconds by
  phase (setup, call, teardown). `ci.yml` writes the file into the `shard-durations-*` artifact. *(default)*
- **What the issue records.** Both figures, each the median of ≥3 runs:
  - the PR-run summed duration, which is the issue's criterion;
  - the total executed test-seconds, PR plus nightly, over the same set of tests.

  The second figure separates selection from cheaper tests. *(codex)*
- **Same-window comparison.** DEV-2580 may merge to `main` in the same window. The after-figure is compared with this
  branch's own merge base, measured in the same window. *(default)*
- **Rebalancing.** `tests/shard_durations.json` is refreshed from ≥3 post-change runs.

### D2. The `nightly` tier

- **Marker and PR run.** A new marker, `nightly`. The PR unit run becomes `-m "not integration and not nightly"`.
- **Workflow.** A new `.github/workflows/nightly.yml` follows `integration-oracle.yml`: cron off `main`, plus
  `workflow_dispatch` and `pull_request`. A `changes` job (`fetch-depth: 0`, base SHA from the event, which works for
  fork PRs) computes the changed paths. Each group job runs on a schedule, on dispatch, or when its paths changed.
  - No `merge_group` trigger: the repo has no merge queue. *(codex, partly folded)*
  - Nightly failures surface the way the existing nightly integration workflows surface them.
- **Cadence:** nightly on `main` plus path-gated on PRs, chosen over nightly-only. *(user)* This overrides the issue's
  "test selection" exclusion. *(user)*

| Group | What it holds | Gate paths |
|---|---|---|
| upgrade-corpus *(user)* | All of `test_upgrade_corpus_v0_10_2.py`, plus the `v0_10_2` params of `test_law_load_never_writes`, `test_ossie_vocabulary_stored_migration`, `test_dev2119_stored_upgrade::TestReleasedCorpus` and `test_dev2277_stored_migration::test_released_store_queries_load_qualified` | `slayer/storage/**`, the stored-version migration modules, `tests/fixtures/upgrade/**`, the group's test files and helpers |
| hang-watchdog *(user)* | `test_hang_watchdog.py` | `tests/_hang_watchdog.py`, `tests/_sharding.py`, `.github/workflows/ci.yml`, `pyproject.toml`, `poetry.lock` |
| release-gate *(user)* | `test_release_gate.py`. `publish*.yml` still runs the real gate before every upload. | `scripts/release_gate.py`, `scripts/doc_examples.py`, `README.md`, `publish*.yml`, `slayer/cli/**`, `slayer/mcp/**`, `slayer/demo/**`, `poetry.lock` |
| sqlite-twins *(user)* | The SQLite half of every SQLite/DuckDB test pair. DuckDB stays on PRs. | SQLite-specific code (the SQLite dialect, the SQLite client and connection code, SQLite type coercion) and the conftest hook |

**How sqlite-twins pairs are found.** A `pytest_collection_modifyitems` hook in conftest builds each item's sibling
node id by swapping the `sqlite` id token for `duckdb` in the parametrization. When that sibling was collected, the
SQLite item gets `nightly`. pytester tests cover:
- differently named, indirect and class-level params;
- xfail and skip markers;
- tests that only look alike. *(codex)*

**Ossie exemption.** The in-process Ossie gate suites that `compatibility/ossie-compliance` ("The gate runs on pull
requests, nightly and weekly") requires on PRs "on SQLite and DuckDB" are exempt, through an explicit module list in
the hook:
- the Layer 1 construct table;
- the wide-table cases;
- the query cases;
- the generated Layer 2 queries;
- Appendix A;
- the mixed-case column;
- the completeness check and the compliance-page check.

A collection test asserts that every one of these stays non-`nightly` on both backends. *(codex)*

### D3. Approved reductions

**OSI round trip** *(user)* runs a batched minimal matrix per dataset:
- one all-fields query;
- all metrics ungrouped, and all metrics by all dimensions (which includes the primary key, so per row);
- the time-transform metrics by month;
- the relationship-path dimensions, with the metrics that read across them;
- one empty-filter query;
- the query-backed dataset.

Its checks:
- **Coverage, derived mechanically from the exported document:** every field, every metric (grouped and ungrouped)
  and every relationship route must appear in an executed payload, or the test fails. *(codex)*
- **Structure:** `_field_shape` also compares `expression`, `datatype`, `filter` and `time_zone`.
- **Masked operands:** 4 queries per param.
- **Worked example:** about 3 batched queries per dataset.

The `timeout(600)` marker goes.

**Old-store merges 1–5** *(user: "not opposed")*:
1. `test_every_document_loads` merges into `test_every_model_resaves`.
2. The `release_results` checks move into `TestOnline` (no `FutureWarning`) and `load_in_the_new_vocabulary`
   (`"fields"`), and the test goes.
3. `TestReleasedCorpus` keeps only its "loads as text" check, offline.
4. The colon-formula load merges into `loads_without_a_connection`.
5. `test_released_store_queries_load_qualified` folds into the warning check.

**Matrix reductions** *(user)*:
- **M1** `test_dev2120_library_matrix`: no SQLite or DuckDB emit tests, since every case executes there.
- **M2** `test_dev2120_library_matrix`: emits batched per (dialect, function family), lists and windows likewise.
- **M3-T2** `test_dev2169_dialect_library_support`:
  - Athena leaves the engine matrices and stays in the coverage check;
  - all 13 coercion positions on every Tier-1 dialect and on Spark, one on the other Tier-2 dialects;
  - all 12 list refusals on every Tier-1 refusing dialect, one construct on the Tier-2 ones;
  - translated pairs batched per dialect.
- **M4** `test_date_functions`: `TestHooks` becomes one loop test per dialect with identical checks; all goldens stay.
- **M5** `test_dev2101_sql_forms`: measure and dimension positions batched per backend; emission batched per dialect.
- **M6** `test_dev2446_author_casts`: the per-case `TestMatrix` tests for SQLite and DuckDB go; emission is batched
  per dialect.
- **M7** `test_ossie_l2_differential`: the closure check merges into `test_generated_query`, so one execution runs
  both assertions; the nightly integration module gets the same merge.
- **M8** `test_dev2243_corpus`:
  - the 9 dialects loop inside one test per document;
  - one import per document serves both the import report and the round trip;
  - store and load fold into the YAML store test.

**Every batched test uses a failure accumulator.** It runs every case, collects each failing case id and message,
re-emits the failing case on its own, then asserts the list is empty. One failure never hides another. *(codex)*

### D4. Copy-on-use templates (W1) *(user)*

**What gets a template.** `seeded_exec_engine` (`tests/_engine_helpers.py`) and `access_store`
(`tests/_dataset_access_fixtures.py`) build once per process per content key:
- **Key:** dialect, the seed's module and qualname with its `__defaults__` and `__kwdefaults__`, the datasets' JSON,
  the datasource, `validate`, and the datasource fields.
- **Not cacheable:** a closure, partial, lambda or local seed is built fresh every time.
- **Audit first:** the builders' callers are checked for monkeypatches of anything a seed reads; those callers get the
  uncached path. *(codex)*

**How a test gets its copy.**
- **The snapshot** is the whole template directory, sidecars included (WAL, SHM). It is taken only after the seed
  has closed its connection.
- **Each use** copies the snapshot into its own temp directory and re-saves the datasource with the new path.
- **No path leak:** an assertion fails if any copied store file still contains the template's path. *(codex)*
- **Isolation:** every test gets a private copy, so tests that write need no special handling.

**One build path.** The ~20 per-issue `make_exec_engine` copies and the `build_exec_engine` callers go through the one
template path.

**`test_model_access*` uses W1 instead of module scope.** *(user)*

**Local probe** on 24 modules: 643 → 325 worker-s (−50%), with all 4,217 tests passing.

### D5. Other mechanical changes

- **Dry-run store cache** in `_engine_generate` *(user)*:
  - per process, keyed by dialect, datasource fields, datasets JSON and `validate`;
  - a fresh engine per call;
  - only successful builds are cached;
  - callers that monkeypatch the save path get an uncached path.
- **Shared builds run under the laws.** A `checked_setup()` context in `tests/conftest.py` installs the function-scoped
  autouse laws around every shared build, whether module, session or template. *(default)*
- **Module scope**, for read-only tests only: `scope="module", loop_scope="module"` plus `MODULE_LOOP`, as in
  `test_ossie_gate.py`. Tests that write keep a private fixture. Applies to:
  - `test_dev2420`, whose `outcome()` takes its SQL from the execute response, the same `_prepare_pipeline` result,
    instead of a second dry run *(default)*;
  - `test_dev2189_rls_parity`, with one Postgres database per module via `DatabaseJanitor`;
  - `test_law_zoned_reads`, `test_law_filter_non_expansion`, `test_dev2101`, `test_dev2524`,
    `test_transform_operand_grain`, `test_dev2218`, `test_dev2015`, `test_dev2446`;
  - `test_ossie_gate_compile` (`wide_table`).

  A separate loop-identity test was proposed and rejected: the resource laws already catch an engine released on the
  wrong loop. *(rejected (codex))*
- **Shared artefacts:**
  - the demo store is built once per run and copied per worker;
  - the otel demo fixture uses `jaffle_generator` and module scope, and snapshots before `close()`;
  - `demo_conn` becomes class-scoped;
  - jaffle-healing's 5 read-only tests share one setup;
  - the `dev2475` findings fixtures become module-scoped;
  - one v1 import serves the OSI vocabulary tests;
  - `upstream_reports` runs once per run, under a `FileLock`, with JSON results;
  - the scott tables are cached with `functools.cache`;
  - the date-function `cases()` are cached;
  - the usage-reporting demo test uses `jaffle_generator`.
- **Processes:**
  - the fake `slayer` imports `MCPServer` lazily, inside the generated script;
  - `CaptureServer` uses `poll_interval=0.02`;
  - the server-shutdown and startup-gate tests copy a pre-seeded store, except tests that assert on seeding or on
    starting from a fresh store.
- **W3** *(user, narrowed by codex)*: `test_tier2_connection_tls` skips its per-test `gc.collect()` only when the
  factory cache was empty before reset; otherwise it keeps it. The resource laws must stay green.
- **Instrumentation:** the per-test durations recorder is permanent, not a one-off junit report. *(default)*
- **Timing values unchanged.** *(default)*
- **The DEV-2236 split.** The planner side went to DEV-2580, on `main`; the storage side stays on DEV-2236, on the
  DEV-2463 stack. *(user)*

## Risks / Trade-offs

- **A SQLite-only break lands on PRs and shows up only nightly** → path gating on SQLite-specific code, and the Ossie
  gate stays on both backends.
- **An upgrade-path break outside the gate paths lands green** → the nightly run on `main` catches it; the gate paths
  cover storage and migrations.
- **A batched query plans differently from the same case run alone** → when a batch fails, the accumulator re-emits
  each failing case on its own.
- **Cached templates or stores were built under another test's monkeypatches** → the callers are audited, and
  non-cacheable seeds are built fresh.
- **The headline 20% partly comes from moving tests off PRs (selection)** → the issue reports both figures (D1).
- **Copied stores start with cold caches** → each costs a few ms; accepted.
