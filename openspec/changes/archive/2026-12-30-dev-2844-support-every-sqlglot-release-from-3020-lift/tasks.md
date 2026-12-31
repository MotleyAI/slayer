## 1. Base and range

- [x] 1.1 Once DEV-2804 (PR #855) has merged, merge `origin/main` into this branch. Verify: `pyproject.toml` on HEAD
  reads `sqlglot >=30.20,<30.21`, and DEV-2804's tests pass on its locked 30.20. If DEV-2804 has not merged, stop and
  ask; never write tests on a base without it.
- [x] 1.2 `pyproject.toml`: `sqlglot = {version = ">=30.20", extras = ["c"]}`, dropping the cap comment; `poetry lock`
  to the newest `sqlglot` / `sqlglotc`. Verify: `poetry.lock` pins the newest PyPI release, and on it the measured
  failure set (design › Context) reproduces with no other failure beyond the probe-venv artifacts.
  Calibration: a probe venv per release is `python3.12 -m venv --without-pip`, with
  `pip install --no-deps --only-binary :all: --target <venv site-packages> sqlglot==V sqlglotc==V` from the project
  venv, and a `.pth` naming the project venv's site-packages and the worktree root. The release-gate tests and the
  basedpyright-backed tests fail in such a venv by construction.
- [x] 1.3 Emission diff probe (design decision 18): a scratch script, not committed, that captures every statement
  the unit suite renders, keyed by test id, on 30.20 and on the newest release, and diffs them. Verify: every
  difference maps to an E- or R-row; for any that does not, add the row to design.md's table with my approval of the
  edit, then handle it like the others.

## 2. Tests (pr-tests stage)

- [x] 2.1 The goldens and emission tests already pinned in design › Context fail on the newest release and pass on
  30.20. Verify: each named test fails on the lock from 1.2.
- [x] 2.2 Readings: a unit test per R-row, run on the lock. R1: `LEN([e FOR e IN tags IF e IS NOT NULL])` is
  queried on DuckDB and returns each row's count of non-NULL tags. R3: `TABLE t` is refused naming `TABLE`.
  R5: `SET x = +5` captures `5`. R2 and R4 per their cause. Verify: each fails on the lock before the fix.
- [x] 2.3 Live tests (design decision 17), one per E-row on its Tier-1 suite, with exact expected rows, citing an
  existing live test that already covers a row exactly instead of adding one. Rows by suite: MySQL (E2), Snowflake
  (E2), ClickHouse (E1, E2, E10), SQL Server (E2), BigQuery (E3, E6, E7, E9: a running total ascending over a column
  holding NULLs, NULLs last), Trino (E4: a typed timestamp with fractional seconds keeps them), Oracle (E5, E8).
  Verify: each runs on its database; the newest-release spelling of E9 fails.
  New rows: a unit emission test per E11–E23, R6, R7 that fails on the lock's spelling where it differs; a live test
  per row that can change a result, on its Tier-1 database, each one query on the suite's existing fixtures: Oracle
  and Redshift (E2), MySQL and Spark (E11), BigQuery (E18), Postgres (E23) through pytest-postgresql; SQLite and
  DuckDB rows (E12, E13, E19, E20, R6) execute in-process.
- [x] 2.4 A test per generator `TRANSFORMS` pin: the construct renders unchanged on every other dialect (design
  decision 16). Verify: it fails if the pin is installed on the wrong sqlglot dialect.
- [x] 2.5 `tests/test_ci_workflows.py`: the floor leg (per supported Python, installs `sqlglot[c]` at the
  `pyproject.toml` floor, runs the full unit suite); the dispatch input `sqlglot` with its discovery job (final,
  non-yanked releases with wheels for the job's Python, from the floor), the `fromJSON` matrix and the summary job;
  `sqlglot-latest` absent from `nightly.yml`, `ci.yml` and the README. The retired `sqlglot-latest` tests and
  `test_ossie_schema_drift::test_ci_runs_the_agg_shape_tests_on_the_newest_sqlglot` go. Verify: the new tests fail
  on the current workflows.
- [x] 2.6 `AGG` single shape: `tests/_dev2394_fixtures.py::force_agg_shape` and the both-shapes parametrisations in
  `tests/test_dev2394_agg_shapes.py` / `tests/test_dev2394_validity.py` keep only `exp.Agg`. Verify: they pass on 30.20
  and on the newest release.

## 3. Readings

- [x] 3.1 R1: `slayer/sql/root_scope.py` takes a comprehension's variable as a `Column` or an `Identifier`; audit
  every other reader of `exp.Comprehension` (for example `slayer/sql/dialects/duckdb.py`). Verify: 2.2 R1 and the
  R1 tests in design › Context pass on 30.20 and on the newest release.
- [x] 3.2 R2, R4: find each cause and make the reader shape-agnostic. Verify: their tests pass on both releases.
- [x] 3.3 R3: the SQL client refuses a `TABLE` lead on every release, naming it. Verify: 2.2 R3 and
  `test_write_statement_refused` pass on both releases.
- [x] 3.4 R5: the facade reads a signed literal with or without `exp.Pos`. Verify: 2.2 R5 and the facade test pass on
  both releases.

## 4. Emission

- [x] 4.1 For each E-row, a live run of the newest spelling and of the 30.20 spelling on its Tier-1 database; pick
  per design decision 8 and record the outcome on the tracker issue. Verify: one recorded outcome per row; stop and
  ask on a row where neither spelling is correct.
- [x] 4.2 Pin each row in `slayer/sql/dialects/`: in the dialect's hook where possible, otherwise as a generator
  `TRANSFORMS` entry through one idempotent installer that drops `_DISPATCH_CACHE` and fails at import when those
  internals are missing, and, for a flag only some parser in range sets, as a parser pin (design decisions 6, 16).
  Verify: every test in 2.1, 2.3 and 2.4 passes on 30.20 and on the
  newest release.
- [x] 4.3 Run each touched live suite: MySQL, ClickHouse, SQL Server, Trino and Oracle through testcontainers;
  BigQuery through ADC; Snowflake with credentials. Verify: the run log of each, with no test skipped, is recorded in
  the PR description.

## 5. One AGG shape

- [x] 5.1 `slayer/core/ossie_validity.py` reads `exp.Agg` only. Audit every reader of an `exp.Anonymous` `AGG` call
  (`is_agg_call` and its callers, test helpers): each drops the generic shape or is shown to concern unknown
  functions in general; the vendored validator is untouched. Verify: 2.6 and the validity tests pass.
- [x] 5.2 Point the docstrings of `tests/test_chained_comparisons.py`, `tests/test_dev2547_validity.py` and
  `tests/test_dev2394_validity.py` at the renamed requirement "SLayer's validity check agrees with upstream's
  validator" (design decision 20). Verify: no file outside `openspec/changes/archive/` cites the old name.

## 6. CI

- [x] 6.1 `latest-deps.yml`: the floor leg on the existing leg's Python matrix, reading the floor from
  `pyproject.toml`. Verify: 2.5's floor tests pass.
- [x] 6.2 `latest-deps.yml`: the `workflow_dispatch` input `sqlglot` (a release, or `all`), a discovery job that
  emits the JSON matrix, a test job over `fromJSON(…)` on every supported Python, and a summary job that fails if any
  release failed. Verify: 2.5's dispatch tests pass.
- [x] 6.3 Remove `sqlglot-latest` from `nightly.yml` (its gate, record job, `changes` output and paths), its rows in
  `.github/workflows/README.md`, and `ci.yml`'s pointer. Verify: 2.5's removal tests pass and `nightly.yml` still
  parses.

## 7. Architecture and gates

- [x] 7.1 `architecture/system.arc42.md` §3: add item 19 verbatim from design decision 5. Verify: `poetry run
  la-arch-check` passes.
- [x] 7.2 Run the enforcement bundle (`la-arch-check`, `npx -y likec4@1.47.0 validate architecture`,
  `poetry run basedpyright` against its baseline) and `poetry run ruff check slayer/ tests/`. Verify: all pass.
- [x] 7.3 Dispatch `latest-deps.yml` with `sqlglot=all` on this change's head. Verify: every release passes on every
  Python; link the run in the PR.
