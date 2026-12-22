## 1. Discard the uncommitted analytic split

- [x] 1.1 Delete `slayer/sql/dialects/_ordered_set_split.py` and `tests/dialects/test_ordered_set_split.py`. Both are
  staged as new (`git rm -f`), so neither ever reaches a commit. Verify that `git status` no longer lists them.
- [x] 1.2 Revert the WIP `bigquery.py` additions: `_analytic`, `_percentile_columns`, `rewrite_statement`, the
  `_ordered_set_split` import, and the `Expr` / `Sequence` imports if they become unused. Verify that ruff is clean and
  `grep -n rewrite_statement slayer/sql/dialects/bigquery.py` prints nothing.

## 2. Tests (pr-tests): each fails before section 3

- [x] 2.1 `tests/dialects/test_bigquery.py`: replace the WIP analytic assertions in
  `test_median_and_percentile_emit_analytic_percentiles` with the inline form. Cover scalar, grouped by `team`, and
  grouped by a DOUBLE dimension. Assert: no `WITHIN GROUP`, no `PARTITION BY`,
  `ARRAY_AGG(tickets.hours IGNORE NULLS ORDER BY tickets.hours)` and `SAFE_OFFSET(` present, and the SQL parses as
  BigQuery. Rename the test to match.
- [x] 2.2 Unit value oracle (design decision 11): render `BigqueryDialect().build_percentile` /
  `build_median` into a GROUP BY SELECT, transpile it to DuckDB, and compare in-process with DuckDB's `quantile_cont`.
  Cover p ∈ {0, 0.25, 0.5, 0.9, 1}, grouped and scalar, a group with NULLs, a NULL-only group, and no rows (WHERE
  false). Compare approximately. Lives in `tests/dialects/test_bigquery.py`; it is a unit test, not marked
  integration.
- [x] 2.3 Boolean input: `median(flag)` / `percentile(flag, p=0.5)` on a BOOLEAN column, rendered for BigQuery, read
  a numeric value inside `ARRAY_AGG` (boolean-inputs spec) and parse as BigQuery.
- [x] 2.4 Spec scenario "Trailing-window and cross-model medians run on BigQuery", emission half: generate the full
  BigQuery statement for `median(x, window='90d')` over a month time dimension and for a cross-model `median` read
  through a join. Assert no `WITHIN GROUP`, the `ARRAY_AGG` form inside the producer's `CAST(… AS FLOAT64)`, and that
  the full statement parses as BigQuery.
- [x] 2.5 Live, `tests/integration/test_integration_bigquery.py`: keep the WIP `test_median_and_percentile`
  (scalar and grouped over `bq_amounts`). It is spec scenario 1, with expected values in `_MEDIANS`.
- [x] 2.6 Live: add one module-scoped fixture table (one CREATE + one INSERT + one ingest, to keep BigQuery CI time
  down; DEV-2750) with columns `g STRING`, `k FLOAT64`, `d DATE`, `x FLOAT64`. Rows give FLOAT64 keys 0.5, 0.5, 1.5,
  0.0, 0.0 and NULL. BigQuery stores -0.0 as 0.0 (probed 2026-12-22), so the model adds a DOUBLE dimension
  `k_signed` = `IF(id = 5, -k, k)` that carries the -0.0 at query time. Some `g` groups hold ordinary values plus
  NULLs; one holds NaN, +inf and -inf (in `CAST('nan' AS FLOAT64)` form); `d` dates span several months. Against it:
  - [x] 2.6.1 Spec scenario "A FLOAT64 dimension groups as GROUP BY does": `median(x)` grouped by `k_signed` gives
    hand-computed expected values. The ±0 rows form one group and the NULL key its own.
  - [x] 2.6.2 Spec scenario "Results equal BigQuery's own PERCENTILE_CONT": `median(x)` and `percentile(x, p)` for
    p ∈ {0, 0.25, 0.9, 1}, grouped by `g`. Compare with `PERCENTILE_CONT(x, p) OVER (PARTITION BY g)` queried directly
    on the same table, partitioned by the STRING key because a FLOAT64 key cannot partition. Compare approximately,
    with NaN equal to NaN.
  - [x] 2.6.3 Spec scenario "Trailing-window and cross-model medians run on BigQuery", live half:
    `median(x, window='90d')` over `d` at month grain returns each month's median over its trailing interval
    (hand-computed).
- [x] 2.7 Run the new and changed tests: the unit ones fail (or the live ones fail with the production
  `Expected "(" but got keyword GROUP`) on the code without section 3. Live:
  `GCP_PROJECT_ID=motley-test poetry run pytest tests/integration/test_integration_bigquery.py -m integration`.

## 3. Implementation (pr-implement)

- [ ] 3.1 `slayer/sql/dialects/bigquery.py`: override `build_percentile(p, col_expr)` with the design's inline AST,
  built with sqlglot nodes: `exp.ArrayAgg` with IGNORE NULLS and ORDER BY, `exp.Bracket` with `safe` + offset 0
  (renders `[SAFE_OFFSET(…)]`), `exp.If`. No text parsing. `build_median` stays inherited. Verify 2.1–2.4 pass and
  `tests/test_law_ast_dialect_hooks.py` passes.
- [ ] 3.2 Re-bless the five goldens (design decision 8). Per module: add each key to that module's `ALLOWED_DELTAS`
  with the reason "BigQuery percentile is the inline exact ARRAY_AGG form (DEV-2757); the old WITHIN GROUP form was
  invalid on BigQuery". Run `SLAYER_UPDATE_GOLDEN=1 poetry run pytest <module>`, then empty `ALLOWED_DELTAS` again. A
  bare `SLAYER_UPDATE_GOLDEN=1` re-blesses nothing without the manifest entries. Verify that the golden modules pass
  without the env var and that only the five BigQuery keys changed (`git diff tests/golden/`).
- [ ] 3.3 Live run: the whole `tests/integration/test_integration_bigquery.py` passes against `motley-test`.

## 4. Docs

- [ ] 4.1 `docs/database-support.md`: rewrite the WIP edits to the inline form. The BigQuery row of the
  statistical-aggregation table reads yes / yes: exact, from the group's values sorted with `ARRAY_AGG`, interpolated
  as `PERCENTILE_CONT`. The BigQuery caveat bullet says the same and states the bound: one group's values must fit a
  single worker (50M rows ran; 200M exceeded resources). Verify that no "analytic" / "PARTITION BY" / "APPROX_QUANTILES
  workaround" wording remains for BigQuery percentiles.

## 5. Gates

- [ ] 5.1 Local test scope (`la-affected-tests --base origin/1.x` plus the goldens), `poetry run ruff check slayer/
  tests/`, `poetry run basedpyright` (no new errors vs the baseline), `poetry run la-arch-check`, and `openspec validate
  dev-2757-slayer-1101-bigquery-medianpercentile-as --strict`. All green.
- [ ] 5.2 The PR targets `1.x`, not `main`. After it merges, the 1.10.1 bump and release are a separate bump PR (design
  non-goal), tracked on DEV-2757's done-when.
