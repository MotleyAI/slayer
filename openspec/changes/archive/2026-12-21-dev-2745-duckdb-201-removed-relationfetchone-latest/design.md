## Context

See proposal.md — Why. DuckDB 2.0.1's `duckdb._relation._REMOVED_METHODS` lists the removed relation methods and the
replacement each error names:

| method | replacement named in 2.0.1's error |
|---|---|
| `fetchone` | `rel.limit(1).fetchall()` |
| `fetchmany` | `rel.limit(n).fetchall()` |
| `fetch_df_chunk` | `rel.to_arrow_reader() to read in batches, or rel.limit(n).df()` |
| `execute` | `rel.materialize() to run it once and keep its rows, or a method such as fetchall()` |

2.0.1's error text: `Relations no longer have <name>(): a relation keeps no result between calls, so every call runs it
again. Use <replacement> instead`. On 2.0.1 `DuckDBPyRelation` is a Python class removing them through instance
`__getattr__` (`hasattr(DuckDBPyRelation, "fetchone")` is False); on 1.1.0 (the floor) and 1.5.2 (the lock) it is a
pybind11 type that still has all four and accepts class-level `setattr` (probed). `to_arrow_reader` is absent on 1.1.0;
`materialize` is absent on 1.1.0 and 1.5.2; `limit`, `fetchall` and `df` exist on all three.

Production audit: an AST scan of `slayer/` finds every `fetchone`/`fetchmany` on a sqlite3 cursor, a DuckDB cursor
(`conn.execute(...)`) or a SQLAlchemy result (`exec_driver_sql`); the `.sql(` calls in `motherduck.py`, `jaffle_shop.py`,
`catalog_sql.py`, `naming.py`, `reserved_keywords.py` are sqlglot `Expression.sql()` rendering. In the test tree the only
relation reader is `tests/test_motherduck_nested_cells.py:45` (the other `super().fetchone()` wrappers subclass sqlite3
cursors). The latest latest-deps run on DuckDB 2.0.1 (PR #829) fails only that file's 42 cases per Python version.

Architecture: test-tree only; arc42 principles bind production code, so none applies, and no model or arc42 edit is
needed. No spec attaches (`skip_specs: true`).

## Goals / Non-Goals

**Goals:**
- latest-deps green on DuckDB 2.0.1.
- A relation read anywhere the in-process test suite reaches fails on the locked DuckDB 1.x, on every PR.

**Non-Goals:**
- `fetch_arrow_table()`: deprecated in 2.0.1, not removed; no uses.
- Notebook kernels: the guard does not reach them; latest-deps does not run notebooks.
- Isolated `pytester` / subprocess pytest runs that do not load `tests/conftest.py`: not covered by the guard; latest-deps
  covers them.
- A static AST law test over `.py`/`.ipynb` (rejected, decision 1).
- Bumping the lock to DuckDB 2.x or raising the 1.1 floor (DEV-2482's decision stands).

## Decisions

1. **Guard: emulate 2.0's relation-method removal at test time** (user). On DuckDB 1.x, the test process replaces the
   four methods on `duckdb.DuckDBPyRelation` with a stub raising 2.0.1's `AttributeError`. Alternatives: (B) a static
   AST law test rejecting `<relation constructor>(...).<removed>()` in every `.py`/`.ipynb` — syntactic only, misses
   non-chained receivers, keeps a hand-maintained syntax rule; (A+B) both — B adds only notebook coverage, where no
   instance has occurred.
2. **Installed in `pytest_configure` of `tests/conftest.py`, process-wide** (default). An autouse per-test fixture would
   miss session- and module-scoped fixtures and collection-time code; each xdist worker runs the hook.
3. **The stub copies 2.0.1's message and replacement table** (default), so the failure reads the same on 1.x and 2.x. A
   method is stubbed only while the class still has it, so `install()` is a no-op on 2.x.
4. **The fix at `tests/test_motherduck_nested_cells.py:45` is `[row] = connection.sql(...).fetchall()`** (default): the
   issue's prescribed form, as 6cb5e1589 fixed `test_exact_decimals`; the unpack also asserts exactly one row, so the
   `assert row is not None` goes.
5. **No production change** (default): the audit above finds no relation read.
6. **The removed set is 2.0.1's `_REMOVED_METHODS`, `execute` included** (default): the issue names `fetchone` "and any
   other removed reader", and 2.0.1 also removed relation `execute`.
7. **duckdb-engine is unaffected by the guard** (default): with the four stubbed on 1.5.2, `exec_driver_sql`, `text()`,
   `fetchone`/`fetchmany`/`scalar`/`mappings` and inspector `get_table_names`/`get_pk_constraint`/`get_schema_names`/
   `has_table` work (probed); the suite re-verifies it.
8. **The guard's test checks the portable replacements** (codex): `rel.fetchall()`, `rel.limit(1).fetchall()`,
   `rel.limit(n).fetchall()` and `rel.limit(n).df()`. `materialize()` (absent on the locked 1.5.2) and
   `to_arrow_reader()` (absent on the 1.1 floor) are not asserted.
9. **Rejected (codex): assert the stub's full message** — a wording test; the method name and error type are the contract.
10. **Isolated subprocess runs are a non-goal** (codex): `pytester`/subprocess pytest runs that skip `tests/conftest.py`
    are covered by latest-deps only; none reads a relation today.
11. **The install path works on the 1.1 floor** (codex): probed on DuckDB 1.1.0 — the class exists, has all four and
    accepts class-level `setattr`. No plan change.

## Risks / Trade-offs

- [A library calls a removed relation method on 1.x only, behind a version branch] → the guard fails it falsely; the
  duckdb-engine probe and the full unit tier under the guard surface it.
- [DuckDB adds removals beyond 2.0.1] → latest-deps catches them; the table is updated then.
