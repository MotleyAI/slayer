## 1. Tests (pr-tests)

- [ ] 1.1 New `tests/test_duckdb_relation_readers_removed.py`: each of `fetchone`, `fetchmany`, `fetch_df_chunk`,
  `execute` on `duckdb.connect().sql("SELECT 1")` raises `AttributeError` matching `no longer have <name>\(\)`; cursor
  reads `conn.execute(...).fetchone()` / `.fetchmany(1)` still work; `rel.fetchall()`, `rel.limit(1).fetchall()`,
  `rel.limit(n).fetchall()` and `rel.limit(n).df()` work (design decision 8). Verify: the four raise-cases FAIL on the
  locked DuckDB 1.5.2 before 2.1–2.2 land, the rest pass.

## 2. Guard (pr-implement)

- [ ] 2.1 New `tests/_duckdb_relation_readers.py` with `install()`: for each method of 2.0.1's removal table (design
  Context), while `duckdb.DuckDBPyRelation` still has it, set a stub raising `AttributeError` with 2.0.1's message
  (design decisions 3, 6). Verify: 1.1 passes once 2.2 lands.
- [ ] 2.2 `tests/conftest.py`: a `pytest_configure` hook calls `install()` (design decision 2). Verify: 1.1 passes.

## 3. Fix (pr-implement)

- [ ] 3.1 `tests/test_motherduck_nested_cells.py:45`: `[row] = connection.sql(...).fetchall()`, drop
  `assert row is not None` (design decision 4). Verify: the file fails under the guard before the fix and passes after.

## 4. Verification

- [ ] 4.1 Locally on the lock (1.5.2): 1.1's file, `tests/test_motherduck_nested_cells.py`, `tests/test_exact_decimals.py`
  and the DuckDB-touching files `la-affected-tests` prints all pass.
- [ ] 4.2 Same files with `duckdb==2.0.1` overlaid in the Poetry venv (`poetry run pip install duckdb==2.0.1`), then
  restore with `poetry install -E all` and confirm `duckdb.__version__ == "1.5.2"`.
- [ ] 4.3 CI: the regular unit tier passes with the guard on 1.5.2 (any further relation read it surfaces is fixed the
  same way); latest-deps dispatched on the PR branch (`workflow_dispatch`) passes on DuckDB 2.0.1.
