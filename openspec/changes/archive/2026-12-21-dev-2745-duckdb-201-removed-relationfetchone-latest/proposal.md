## Why

DuckDB 2.0.1 removed `fetchone`, `fetchmany`, `fetch_df_chunk` and `execute` from relations, so latest-deps is red:
`tests/test_motherduck_nested_cells.py:45` reads a relation with `fetchone()`. The lock stays on DuckDB 1.5.2, whose
relations still have those methods, so every PR's CI accepts such reads and only the nightly latest-deps run catches
them after merge — this is the fourth recurrence of the same break.

## What Changes

- `tests/test_motherduck_nested_cells.py:45` reads its row with `[row] = connection.sql(...).fetchall()`.
- The test process removes the four methods from `duckdb.DuckDBPyRelation` on DuckDB 1.x, raising 2.0.1's
  `AttributeError`, so a relation read fails on every PR, not only in the nightly; a no-op on 2.x.
- A test pins the guard: each removed method raises; cursor reads and the portable replacements still work.
- No production change: every production `fetchone`/`fetchmany` reads a cursor or a SQLAlchemy result.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

None — test-tree only; no spec-level behaviour changes (`skip_specs: true`).

## Impact

- `tests/conftest.py`, new `tests/_duckdb_relation_readers.py`, new `tests/test_duckdb_relation_readers_removed.py`,
  `tests/test_motherduck_nested_cells.py`.
- No dependency, lock, production or docs change.
