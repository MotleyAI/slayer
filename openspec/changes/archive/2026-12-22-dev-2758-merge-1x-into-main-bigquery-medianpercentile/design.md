## Context

See proposal.md (Why). Facts on main that shape the approach:

- The base builders (`build_percentile`, `build_percentile_disc`, `build_median`) emit the canonical
  `PERCENTILE_CONT|DISC(p) WITHIN GROUP (ORDER BY v)`, ascending only (Mode B refuses `DESC`). Each database without
  the aggregate lowers it in `rewrite_statement` (MySQL, Trino, ClickHouse, Redshift, SQL Server, Snowflake, Spark via
  `_ordered_set_split.py`).
- A second source of `WITHIN GROUP` nodes is author SQL in a custom aggregation formula (Mode A), e.g.
  `PERCENTILE_DISC(0.25) WITHIN GROUP (ORDER BY {value} DESC)` — the only source of `DESC`. Main's BigQuery split
  rewrites those too.
- BigQuery's split partitions `PERCENTILE_CONT|DISC(x, p) OVER (PARTITION BY <GROUP BY keys>)` and takes their `MAX`;
  BigQuery refuses FLOAT64 partition keys. `TO_JSON_STRING` keys group differently from `GROUP BY` (collated strings,
  INTERVAL), so they are no fix (issue probes).
- Author `PERCENTILE_CONT … WITHIN GROUP` formulas crash in `slayer/sql/template_type.py`: sqlglot's BigQuery type
  annotator assumes the analytic `PERCENTILE_CONT(x, p)` shape and raises `AttributeError`.
- An author formula with `WITHIN GROUP … OVER (…)` renders an empty inner `SELECT FROM …` through the split (probed),
  and sqlglot does not transpile the windowed form for BigQuery. Mode B already refuses holistic windows on BigQuery
  (`windowed_holistic` is empty → `WindowFunctionError`).
- 1.x (DEV-2757, v1.10.1) overrides BigQuery's `build_percentile` with the inline exact aggregate; it measured parity
  with native `PERCENTILE_CONT` (NULL, NaN, ±inf, empty groups, nine fractions: last-digit rounding only) and speed
  (50M rows: scalar 4.7 s vs 43.6 s, 10 groups 5.2 s vs 13.7 s; 200M in one group exceeds resources either way).

Principles that apply:
- `python.sql.arc42.md` §3.1 AST end to end; a hook takes typed operands. §3.2 quirks only in `dialects/bigquery.py`.
  §3.9 fail closed (no raw crash, no silently wrong grouping, no invalid SQL). §3.14 emitted types are logical types.
- `system.arc42.md` §3.4 SQL built as sqlglot AST; §3.10 one typing.
- The spec attaches to the cross-cutting `aggregations` group in `architecture/index.yaml`: no harness edit.

Structural cause: BigQuery lacks the ordered-set aggregate, and the split lowers it by partitioning on the GROUP BY
keys — correct only for partitionable key types and only for nodes that survive typing. The fix is one node-local
lowering of every ordered-set node into an aggregate over the native `GROUP BY`: no partition, so no key-type problem;
one entry point, so every source of the node (builders, author SQL, future producers) is covered.

## Goals / Non-Goals

**Goals:**
- `BigqueryDialect.rewrite_statement` replaces every `WithinGroup(PercentileCont | PercentileDisc)` node in place, as
  sqlglot AST, with `v` the ordered value, `p` the fraction and `a = ARRAY_AGG(v IGNORE NULLS ORDER BY v [DESC])`:
  ```
  PERCENTILE_CONT:  h  = p * (COUNT(v) - 1);  f = h - FLOOR(h)
                    lo = a[SAFE_OFFSET(CAST(FLOOR(h) AS INT64))];  hi = a[SAFE_OFFSET(CAST(CEIL(h) AS INT64))]
                    →  IF(f = 0, lo, lo * (1 - f) + hi * f)
  PERCENTILE_DISC:  a[SAFE_OFFSET(GREATEST(CAST(CEIL(p * COUNT(v)) AS INT64), 1) - 1)]   -- rank ⌈p·n⌉, 1 at p = 0
  ```
  `DESC` sorts `a` descending: for CONT that equals ascending at `1 − p`; for DISC ascending rank `n − r + 1`, which
  main's split also gives. No non-NULL values: `a` is NULL / `SAFE_OFFSET` misses → NULL.
- A `WithinGroup` ordered-set node under `exp.Window` is refused with `WindowFunctionError` (typed, before SQL is sent).
- Template typing types an ordered-set node identically on every dialect — `PERCENTILE_CONT` FLOAT,
  `PERCENTILE_DISC` its ordered value's type — so BigQuery's annotator never sees the `WITHIN GROUP` form; any other
  annotator exception there becomes a typed error.
- `_analytic`, `_percentile_columns` and BigQuery's unused `_ordered_set_split` imports are removed.

**Non-Goals:**
- **Other databases.** Their split and builders stay as they are.
- **Mode B `DESC`.** Still refused (`Ordered-set and DISTINCT spellings`).
- **Windowed BigQuery percentiles** (Mode B or author): refused as today; no native analytic rendering.
- **Exact NUMERIC interpolation.** `median` / `percentile` are FLOAT by main's typing; interpolation runs in FLOAT64.
- **The Tier-1 "any size" requirement** stays untouched; the BigQuery requirement states the resource failure.

## Decisions

1. **Lowering point: canonical builders, one in-place lowering in `rewrite_statement`** (user). Options:
   A — 1.x's inline builders plus a leftover rewrite for author nodes (hook output is final SQL; two entry points);
   B — builders stay canonical, `rewrite_statement` lowers every node (one entry point; main's pattern for every
   database without the aggregate). B taken. The merge is a git-level merge; the fix is re-implemented with main's
   patterns.
2. **Author `PERCENTILE_CONT` typing crash on BigQuery is in scope** (user). No existing issue covers it; xfail and
   narrowing rejected.
3. **Existing tests aligned** (user): `tests/dialects/test_ordered_set_split.py`
   `test_bigquery_reads_a_descending_percentile_as_its_literal_complement` and
   `test_bigquery_reads_an_analytic_percentile_per_group` assert the inline form;
   `tests/dialects/test_dev2458_emission.py::test_percentile_disc_on_bigquery_is_analytic_collapsed_by_max` becomes
   `test_percentile_disc_on_bigquery_is_an_inline_array_pick`; goldens `tests/golden/dev1841_sql_baseline.json`
   `assoc/median_by_status::bigquery` and `tests/golden/dev1915_sql_baseline.json` `median::bigquery`,
   `percentile_p09::bigquery` re-blessed via each module's `ALLOWED_DELTAS`. `tests/golden/dev1934_dialect_hooks.json`
   stays main's (hooks stay canonical). The bigquery cases of `test_a_bare_column_projection_keeps_its_output_name`
   and `_DESCENDING_REWRITES` stay as they are.
4. **Inline form = 1.x's** (default): `lo·(1−f) + hi·f` with the `f = 0` guard (1.x measured `lo + f·(hi−lo)` NaN for
   ±inf results), extended to `PERCENTILE_DISC` and `DESC`.
5. **`TO_JSON_STRING` partition keys and FLOAT-only key wrapping rejected** (default): wrong grouping for collated
   strings and INTERVAL; key types unknown at GROUP BY sites and for untyped float dimensions.
6. **Split stays for the other databases** (default); only BigQuery's builders of it go.
7. **Ordered-set node under `OVER` refused on BigQuery with `WindowFunctionError`** (codex): main renders invalid SQL
   for it; a windowed ordered-set formula is no aggregation measure (it fails grouped on Postgres too), and Mode B
   already refuses the same on BigQuery.
8. **Typing: one dialect-independent rule for ordered-set nodes** (codex) — the dialect string reaching
   `template_result_type` cannot run the dialect's lowering, and system §3.10 wants one typing. Tests cover CONT/DISC
   over INT, DECIMAL, BOOLEAN, and DISC over TEXT and DATE, ASC and DESC.
9. **DECIMAL inputs interpolate in FLOAT64** (codex, wording; rest rejected): the result is FLOAT and cast to FLOAT64
   as before, so the difference from native is FLOAT64 rounding; BIGNUMERIC's range fits FLOAT64; `percentile_disc`
   returns the observed NUMERIC exactly.
10. **DESC native parity** (codex): live parity runs the descending author formulas against native at `1 − p`; NaN/±inf
    already covered by 1.x's measurement and scenario 3.
11. **Mode A wording in the requirement** (codex): the custom-formula clause names Mode A, so it cannot read as
    contradicting Mode B's `DESC` refusal.
12. **Measure filter and FILTER mask coverage** (codex): an emission test and an oracle case for a filter on a median
    measure; an emission assertion that the FILTER mask sits inside both `COUNT` and `ARRAY_AGG`, and an oracle case
    whose FILTER matches no row. QUALIFY / scalar-subquery cases rejected (codex): SLayer emits no aggregate there, and
    the lowered node is valid exactly where the original aggregate is.
13. **Resource bound stated in the BigQuery requirement** (codex): a group exceeding BigQuery's resources fails the
    query, never answers approximately; docs state 50M ran, 200M exceeded.
14. **Ledger entry from the guard's output** (codex): title and hash copied from `scripts.forward_merge_specs` run on
    the committed HEAD. Merge-timing concern rejected (codex): the merge happens at the start of `pr-tests`, before
    implementation and verification.
15. **Conflict resolution** (default): `pyproject.toml` 2.4.0, `docs/reference/opentelemetry.md` main's,
    `openspec/specs/aggregations/formula-templates/spec.md` main's (1.x's `Median and percentile on BigQuery are exact`
    ledgered: main keeps it in `distinct-and-percentiles` as `Percentiles are exact on BigQuery`, adding
    `percentile_disc` and author formulas), `docs/database-support.md` main's then edited, goldens main's then
    re-blessed, `bigquery.py` main's then re-implemented; 1.x's tests re-expressed in main's API keeping their names
    where accurate.
16. **Merge commit at the start of `pr-tests`** (default), so the 1.x test files resolve in it.
17. **Requirement in `distinct-and-percentiles`** (default), sibling of `Percentiles are exact on Spark and
    Databricks`, in main's wording.
18. **Live queries minimal** (default): the BigQuery CI step is near its time limit (DEV-2750).

## Risks / Trade-offs

- [Each group's sorted values must fit one worker (200M rows in one group exceeded resources; the split had the same
  ceiling).] → Spec states the failure; `docs/database-support.md` states the bound.
- [The hook golden `bigquery|median` keeps pinning `WITHIN GROUP`, not what BigQuery runs.] → Full-statement goldens,
  emission tests and live tests pin the lowered form.
- [Last-digit rounding differs from native.] → Spec says "up to floating-point rounding"; tests compare approximately,
  NaN equal to NaN.
- [The array expression repeats per position read.] → Accepted: 1.x measured BigQuery computing it once.

## Migration Plan

None: rendering only. Rollback is reverting the PR.
