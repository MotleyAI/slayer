## Context

See proposal.md for motivation. Measured on DuckDB 1.5.2, 2.0.1 and 2.0.2.dev2611230823:

- 2.0 removes `fetchone()`, `fetchmany()`, `fetch_df_chunk()` and `execute()` from relations. Production reads through
  cursors (`conn.execute(...).fetchone()`), which 2.0 keeps; only `tests/dialects/test_exponent_decimal_text.py` and
  `docs/examples/15_duckdb/duckdb_python_nb.ipynb` use the removed methods.
- DuckDB's `PERCENTILE_CONT` / `QUANTILE_CONT` / `MEDIAN` over a DECIMAL operand interpolate in floating point and
  truncate to the operand's scale, on both lines (DECIMAL(10,1) grid p = 0..1 step 0.01 over 10, 20, 30, 40, 55.5, 71.3:
  68/202 wrong on 1.5.2, 42/202 on 2.0.1). 2.0 only moved which values are wrong: `PERCENTILE_CONT(0.9) WITHIN GROUP
  (ORDER BY x DESC)` over 10–40 gives 13.0 on 1.5.2 and 12.9 on 2.0.1 (exact 13.0) — the issue's split-test failure.
  Over a DOUBLE operand 2.0.x is exact on the whole grid (1.5.2 is wrong only at `p = 0 DESC`, which SLayer never emits).
- SLayer's DuckDB emission is `CAST(QUANTILE_CONT(x, p ORDER BY x) AS DOUBLE)`: the cast reads the already truncated
  value, so `percentile(x, 0.47)` = 33.4 (exact 33.5), `percentile(x, 0.61)` = 40.7 (exact 40.775) and `median` of
  1.0, 2.1 = 1.5 (exact 1.55), identically on 1.5.2 and 2.0.1.
- Aggregate `percentile` / `median` and Mode B `PERCENTILE_CONT … WITHIN GROUP` render through the dialect's
  `build_percentile`; the windowed forms render through `window_call` (`percentile_cont` as `quantile_cont`, `median`
  falling through to the base implementation).
- `duckdb-engine` 0.17.0 requires only `duckdb>=0.5.0` and runs the SLayer engine on 2.0.1.

Principles that apply: python.sql P1 (AST end to end) and P2 (dialect quirks only in `dialects/`) — the fix is DuckDB
dialect code building an `exp.Cast`; python.sql P14 and system P10 (one typing) — the result type stays DOUBLE; system
P4 (SQL built as AST). No arc42 or model edit; no new import edges. The capability `aggregations` is cross-cutting in
`architecture/index.yaml` (touches python.core, python.engine, python.sql); no new spec attaches.

## Goals / Non-Goals

**Goals:**
- `duckdb` 2.x admitted and green in `latest-deps` (Python 3.11 and 3.14, all four shards), 1.5.x still tested by the
  locked tiers.
- Every exact continuous percentile SLayer emits on DuckDB is exact over a DECIMAL operand, on both lines.

**Non-Goals:**
- Auditing the other Tier-1 databases for DECIMAL percentile truncation (not probed; DuckDB only).
- Changing SQL a user wrote that SLayer executes verbatim (author SQL is honoured), including a native
  `PERCENTILE_CONT … DESC`.
- `percentile_approx` (approximate by spec) and `percentile_disc` (returns an observed value, never truncates).
- Bumping the lock to 2.x or raising the 1.1 floor.

## Decisions

1. The DuckDB DECIMAL percentile / median truncation is in scope, fixed in the DuckDB dialect with tests; alternative:
   a separate issue. (user)
2. The lock stays on DuckDB 1.5.x (`poetry lock` without upgrade), so CI tests both lines until 1.5's end of support on
   1 March 2027; alternative: bump the lock to 2.0.1 (every job on the LTS line, nothing testing 1.x). (user)
3. `test_a_descending_order_keeps_its_direction` compares against exact hard-coded values instead of native DuckDB,
   which truncates a DECIMAL interpolation. (user, approved test alignment)
4. The DuckDB SQL goldens pinning `QUANTILE_CONT(x, p ORDER BY x)` are re-blessed for the operand cast only:
   `tests/dialects/test_byte_equivalence.py` (median, 0.95 percentile), `tests/golden/dev1841_sql_baseline.json` (1),
   `tests/golden/dev1915_sql_baseline.json` (2), `tests/golden/dev1934_dialect_hooks.json` (2). (user, approved test
   alignment)
5. Range `>=1.1,<3.0`: the untested 3.x line is excluded, as the pin test already excludes untested lines. (default)
6. The operand is cast to DOUBLE rather than emulating exact decimal interpolation: the result is DOUBLE either way, and
   Postgres (the reference) computes `percentile_cont` in double precision. (default)
7. The cast is unconditional, not gated on a DECIMAL type: a field's logical type can be FLOAT over a physical DECIMAL
   column, `percentile` / `median` are numeric-only (booleans lowered to integers first), and the result type is
   unchanged. (default)
8. `duckdb-engine` stays `>=0.13`, verified on 2.0.1. (default)
9. The 1.1 floor stays: no regression for installs on 1.1–1.4. (default)
10. `percentile_approx` on DuckDB is unchanged. (default)
11. Both override points are covered — `build_percentile` (aggregate, Mode B, re-aggregation) and `window_call`
    (`percentile_cont` and `median`) — and tests run each path separately: aggregate, windowed, Mode B `WITHIN GROUP`,
    re-aggregation, a stage consumed downstream, and a SLayer SQL statement. (codex)
12. `docs/examples/15_duckdb/duckdb_python_nb.ipynb` moves from `con.sql(...).fetchone()` to
    `con.execute(...).fetchall()` and is re-executed: on 2.0 a `fetchone()` leaves the result unfinished and the
    next `con.sql(...)` on that connection raises `ResourceInUseException`. (codex)
13. The `ConversionException` test in `test_exponent_decimal_text.py` asserts the error from `duckdb.execute(...)`.
    (codex)
14. The pin test's module docstring and test names describe the new range, not "capped below 2.0" / "1.x line".
    (codex)
15. Rejected (codex): an unconditional DOUBLE cast loses HUGEINT precision or fails on date / interval inputs. Probed on
    both lines: `QUANTILE_CONT` over HUGEINT and BIGINT already returns DOUBLE and gives the same value with or without
    the cast; `percentile` / `median` are numeric-only and Mode B `PERCENTILE_CONT … WITHIN GROUP` is their exact
    equivalent; an all-NULL DECIMAL operand stays NULL under the cast.

## Risks / Trade-offs

- [A DuckDB DOUBLE interpolation loses digits beyond ~15 significant figures of a wide DECIMAL] → the result type is
  already DOUBLE, so no precision the result could carry is lost.
- [`latest-deps` exposes further 2.x breakage not seen locally] → it runs on the PR (pyproject changes); its failures
  are fixed in this change.
