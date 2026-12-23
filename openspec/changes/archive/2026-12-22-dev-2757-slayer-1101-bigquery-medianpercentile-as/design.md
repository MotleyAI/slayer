## Context

See proposal.md (Why). The base dialect renders every built-in `median` / `percentile` through one hook pair:
`build_median` calls `build_percentile`, and `render_aggregate` (`slayer/sql/render/aggregates.py`) dispatches to it.
The result is `PERCENTILE_CONT(p) WITHIN GROUP (ORDER BY v)`, which BigQuery cannot parse. 1.x emits only ascending
`PERCENTILE_CONT` this way: the Ossie importer converts `PERCENTILE_DISC` and descending forms to SLayer's `median` /
`percentile`. A built-in aggregate never runs inside `OVER`. Trailing-window, cross-model and association medians
compile as GROUP BY producers (sql §3.10), and those producers already `CAST(… AS FLOAT64)`.

Principles that apply:
- `python.sql.arc42.md` §3.1: AST end to end; a hook takes typed operands (`tests/test_law_ast_dialect_hooks.py`).
- §3.2: dialect quirks only in `dialects/`, here `bigquery.py`.
- §3.9: fail closed, never silently-wrong SQL.
- `system.arc42.md` §3.6: SQL built as sqlglot AST.

The behaviour spec attaches to the cross-cutting `aggregations` spec group, which `index.yaml` already lists, so no
harness edit is needed.

Structural cause: BigQuery lacks the ordered-set aggregate, and `build_percentile` is the single place every built-in
percentile renders. Fixing it there, as an ordinary aggregate, covers every statement shape that can hold an aggregate
with one code path. The fix never depends on the GROUP BY keys' types, so no partition-key type problem can arise.

## Goals / Non-Goals

**Goals:**
- `BigqueryDialect.build_percentile(p, col_expr)` returns, as sqlglot AST, with `v` the value and `p` the literal
  fraction:
  ```
  a  = ARRAY_AGG(v IGNORE NULLS ORDER BY v)
  h  = p * (COUNT(v) - 1)
  f  = h - FLOOR(h)
  lo = a[SAFE_OFFSET(CAST(FLOOR(h) AS INT64))]
  hi = a[SAFE_OFFSET(CAST(CEIL(h) AS INT64))]
  →  IF(f = 0, lo, lo * (1 - f) + hi * f)
  ```
  `build_median` inherits it at `0.5`.
- With no non-NULL values, `a` is NULL (or `h < 0` makes `SAFE_OFFSET` miss), so the result is NULL.

**Non-Goals:**
- **Rewriting user-written `WITHIN GROUP` in custom aggregation formulas.** It stays as the author wrote it.
- **Other dialects.**
- **The 1.10.1 version bump and release.** They come after this PR merges, in their own bump PR, as 1.10.0 did (#708).
- **main.** The forward merge and main's FLOAT64 partition bug are DEV-2758.

## Decisions

1. **Strategy: inline `ARRAY_AGG` aggregate** (user). Options weighed:
   - main's analytic split (row-level `PERCENTILE_CONT(x, p) OVER (PARTITION BY <keys>)` under a `MAX` regroup);
   - that split with `TO_JSON_STRING` keys;
   - that split wrapping only FLOAT-typed keys;
   - the inline aggregate.

   The inline aggregate won. It is exact, groups natively for every key type, needs no types and no statement rewrite,
   and was faster in live probes on 50M generated rows:

   | Shape | Analytic split | Inline |
   |---|---|---|
   | Scalar | 43.6 s | 4.7 s |
   | Grouped, 10 groups | 13.7 s | 5.2 s |

   At 200M rows in one group, both forms exceed resources. Wrapping only FLOAT-typed keys would need the key types at
   about eight GROUP BY sites, and would still fail on an untyped float dimension (`Column.type` defaults to `TEXT`).
2. **`TO_JSON_STRING` partition keys rejected** (default, under 1). Live probes:
   - BigQuery refuses `PARTITION BY` on FLOAT64.
   - `TO_JSON_STRING` keys split groups that `GROUP BY` merges: collated `und:ci` strings (`'A'` / `'a'`) and
     INTERVAL (`30 DAY` / `1 MONTH`). The `MAX` regroup then returns a wrong value, which breaks §3.9.
3. **Interpolation `lo·(1−f) + hi·f` with an `f = 0` guard** (default). Against native `PERCENTILE_CONT` on live
   BigQuery, over NULL, NaN, ±inf, empty and ordinary groups at nine fractions:
   - `lo + f·(hi−lo)` gave NaN for ±inf results, with 14 diffs.
   - The lerp form differs only by last-digit rounding, with 6 diffs (e.g. 7.900000000000001 vs 7.9).
4. **Tests compare approximately** (default), treating NaN as equal to NaN.
5. **Result type FLOAT64** for INT64, NUMERIC and BIGNUMERIC inputs (default). `median` / `percentile` are
   `FLOAT_SOURCE_UNIT_AGGREGATIONS` (`slayer/core/enums.py`).
6. **User-written `WITHIN GROUP` formulas not rewritten** (default). Author SQL is honoured natively.
7. **The uncommitted split is dropped** (default): `slayer/sql/dialects/_ordered_set_split.py`,
   `tests/dialects/test_ordered_set_split.py`, and BigQuery's `_analytic`, `_percentile_columns` and
   `rewrite_statement`. Its `PERCENTILE_DISC` and descending branches are unreachable on 1.x.
8. **Golden re-bless** (user). The keys:
   - `tests/golden/dev1841_sql_baseline.json` `assoc/median_by_status::bigquery`;
   - `tests/golden/dev1915_sql_baseline.json` `median::bigquery` and `percentile_p09::bigquery`;
   - `tests/golden/dev1934_dialect_hooks.json` `bigquery|median` and `bigquery|percentile`.

   Each pins the broken `WITHIN GROUP` form. Re-bless through each module's `ALLOWED_DELTAS` manifest.
9. **main's FLOAT64 gap filed as DEV-2758** (user), framed as the 1.x → main merge plus the fix. Its worktree exists.
10. **Live coverage** (codex, replacing an emission-only default):
    - `bq_amounts`, scalar and grouped;
    - a new small table with a FLOAT64 key, a STRING group, a DATE column and FLOAT64 values including NaN and ±inf.
      It drives the FLOAT64-key expected values, parity with native `PERCENTILE_CONT OVER (PARTITION BY <STRING>)`
      (a FLOAT64 key cannot partition), and one trailing-window median.

    Cross-model is emission-checked only. Added BigQuery queries stay minimal (DEV-2750).
11. **Unit value oracle** (codex). sqlglot transpiles the hook's AST to DuckDB faithfully: `IGNORE NULLS` becomes
    `FILTER (WHERE … IS NOT NULL)` and `SAFE_OFFSET(i)` becomes `[i + 1]`. Checked on 2026-12-22: at p = 0.9 the
    output matched DuckDB's `quantile_cont` (a 37.0, b 6.8, a NULL-only group NULL, d 9.0). So the unit oracle runs it
    in-process on DuckDB against `quantile_cont`, unconditionally. DuckDB is only a test oracle here.
12. **Full-statement checks for producer paths** (codex). Trailing-window and cross-model statements on BigQuery are
    asserted free of `WITHIN GROUP` and to parse as BigQuery, not only the direct hook output.
13. **Release kept out of this PR** (rejected (codex): "include the release"). The issue orders it after the PR merges,
    and the repo bumps versions in a dedicated PR. The release stays on DEV-2757's done-when.
14. **DEV-2757 body updated, title kept** (default). The analytic approach is marked SUPERSEDED, the chosen approach and
    probe results are recorded, and the probe script is attached. A retitle would regenerate the branch name.

## Risks / Trade-offs

- [Each group's sorted values must fit one worker (50M rows passed, 200M exceeded resources). The analytic split has the
  same ceiling.] → `docs/database-support.md` states the bound.
- [The array expression is repeated three times; BigQuery appears to compute it once (the full form took 4.7 s, like a
  single bare `ARRAY_AGG`).] → Accepted, as measured.
- [Last-digit rounding differs from native.] → Spec says "up to floating-point rounding"; tests compare approximately.
- [1.x and main differ until DEV-2758 lands.] → DEV-2758 adopts this form on main.
