Running a test on DuckDB 2.0.1 without touching the project venv: `poetry run pip install --target <scratch>/d201
duckdb==2.0.1`, then `PYTHONPATH=<scratch>/d201 poetry run pytest …` (check with `PYTHONPATH=… poetry run python -c
"import duckdb; print(duckdb.__version__)"`). Every test below must pass on 1.5.2 (locked) and on 2.0.1.

## 1. Tests (pr-tests)

- [x] 1.1 New engine tests on DuckDB over DECIMAL(10,1) columns (seeded via `tests/_engine_helpers.seed_tables` /
  `seeded_exec_engine`; `x` holds 10.0, 20.0, 30.0, 40.0, 55.5, 71.3; `y` holds 1.0, 2.1): `percentile(x, 0.47)` = 33.5,
  `percentile(x, 0.61)` = 40.775, `median(x)` = 35.0, `median(y)` = 1.55 — aggregated, windowed (`window=` /
  `partition_by=`), Mode B `PERCENTILE_CONT(p) WITHIN GROUP (ORDER BY x)`, re-aggregation (an outer percentile / median
  over staged cells), a percentile computed in one stage and consumed by the next, and a SLayer SQL statement with
  `PERCENTILE_CONT … WITHIN GROUP` (plus its windowed form if the SQL front end admits it). Verify: each fails today
  (truncated values: 33.4, 40.7, 1.5) except `median(x)` (35.0 either way) and re-aggregation, which passes today
  as a regression guard (SLayer casts every inner aggregate to DOUBLE, so the outer percentile never reads a
  DECIMAL); none is marked `integration`.
- [x] 1.2 `tests/test_duckdb_dependency_pin.py` pins `>=1.1,<3.0`: admitted 1.1.0, 1.5.2, 1.9.9, 2.0.0, 2.0.1, 2.9.9;
  excluded 1.0.0, 3.0.0; module docstring and test names describe the new range (e.g.
  `test_the_tested_lines_are_admitted`). Verify: fails against today's `<2.0` cap.
- [x] 1.3 `tests/dialects/test_ordered_set_split.py::test_a_descending_order_keeps_its_direction` compares against
  `_DESCENDING` = {"0.25": {("a", 32.5, 4), ("b", 6.5, 3), ("c", None, 1), ("d", 9.0, 1)}, "0.9": {("a", 13.0, 4),
  ("b", 5.2, 3), ("c", None, 1), ("d", 9.0, 1)}} with a one-line comment that native DuckDB truncates a DECIMAL
  interpolation (approved alignment). Verify: passes on 1.5.2 and 2.0.1.
- [x] 1.4 `tests/dialects/test_exponent_decimal_text.py`: `duckdb.sql(...).fetchone()` → `duckdb.execute(...).fetchone()`;
  `test_cast_of_an_exponent_without_a_number_fails` asserts `duckdb.ConversionException` from `duckdb.execute(...)`
  inside `pytest.raises`. Verify: the file passes on 1.5.2 and 2.0.1.

## 2. Implementation (pr-implement)

- [x] 2.1 `pyproject.toml`: `duckdb = ">=1.1,<3.0"` in `[tool.poetry.dependencies]` and the dev group; drop the
  comment's back-reference to this issue; `duckdb-engine` unchanged. `poetry lock` without upgrade (lock stays on
  duckdb 1.5.2; only the content hash changes). Verify: 1.2 passes; `git diff poetry.lock` shows no package version
  change.
- [x] 2.2 `slayer/sql/dialects/duckdb.py`: cast the operand to DOUBLE (an `exp.Cast` AST node) in `build_percentile`
  (covers aggregate, `median`, Mode B and re-aggregation) and in `window_call` for both `percentile_cont`
  (`quantile_cont`) and `median` (today falling through to the base). Unconditional cast; `percentile_disc` and
  `percentile_approx` untouched. Verify: 1.1 passes on 1.5.2 and 2.0.1.
- [x] 2.3 Re-bless the approved DuckDB goldens through their tests' own bless path (never by hand):
  `tests/dialects/test_byte_equivalence.py` (DuckDB median and 0.95 percentile strings),
  `tests/golden/dev1841_sql_baseline.json` (1 entry), `tests/golden/dev1915_sql_baseline.json` (2),
  `tests/golden/dev1934_dialect_hooks.json` (2). Verify: the diff changes only the DuckDB operand to
  `CAST(… AS DOUBLE)`; any other golden that changes is a STOP-and-ask.
- [x] 2.4 `docs/examples/15_duckdb/duckdb_python_nb.ipynb`: `con.sql(...).fetchone()` → `con.execute(...).fetchall()`;
  re-execute with `jupyter nbconvert --to notebook --execute --inplace` and keep the real outputs. Verify: the notebook
  runs on 1.5.2 and 2.0.1.
- [x] 2.5 `docs/examples/jaffle_data/ingest_jaffle_shop.py` dependency hint → `"duckdb>=1.1,<3.0"`. Verify: grep finds
  no `<2.0` duckdb hint left in the repo.
- [x] 2.6 Local test scope (per `/la:pr`) on 1.5.2, plus the files from 1.1–1.4 and 2.4 on 2.0.1; lint; basedpyright
  ratchet; `la-arch-check`. Verify: all green.
- [x] 2.7 On the PR, `latest-deps` is green on DuckDB 2.x, Python 3.11 and 3.14, all four shards; any 2.x failure it
  finds is fixed in this change. Verify: the workflow run.
