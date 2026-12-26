## Why

On main, BigQuery `median` / `percentile` / `percentile_disc` grouped by a FLOAT64 dimension fail: the ordered-set
split partitions an analytic window by the GROUP BY keys, and BigQuery refuses `PARTITION BY` on FLOAT64. Author-written
`PERCENTILE_CONT … WITHIN GROUP` formulas crash with a raw `AttributeError` at typing, and a windowed one renders
invalid SQL. 1.x fixed the FLOAT64 case in 1.10.1 (DEV-2757) with an exact inline aggregate; main must merge 1.x and
take the same approach in its own patterns.

## What Changes

- Merge `origin/1.x` (v1.10.1) into main; conflicts resolve to main's side, and the BigQuery fix is re-implemented with
  main's patterns.
- BigQuery lowers every `PERCENTILE_CONT` / `PERCENTILE_DISC … WITHIN GROUP` node in place to an exact inline aggregate
  over the query's own GROUP BY (sorted `ARRAY_AGG` + interpolation or rank pick), ascending and descending; the
  builders keep emitting the canonical `WITHIN GROUP`. The analytic split for BigQuery is removed; other databases keep
  the split.
- An ordered-set node under `OVER` is refused on BigQuery with a typed `WindowFunctionError`.
- Template typing types an ordered-set node the same on every dialect, so author formulas no longer crash on BigQuery.
- Forward-merge ledger entry for 1.x's BigQuery requirement; docs state BigQuery's one-worker group bound.

## Capabilities

### New Capabilities

### Modified Capabilities
- `aggregations/distinct-and-percentiles`: adds "Percentiles are exact on BigQuery" — exact `median`, `percentile`,
  `percentile_disc` and author ordered-set formulas (ASC/DESC) on BigQuery for any grouping-key type.

## Impact

- `slayer/sql/dialects/bigquery.py` (lowering, removal of `_analytic` / `_percentile_columns`),
  `slayer/sql/dialects/_ordered_set_split.py` (docstring only), `slayer/sql/template_type.py` (ordered-set typing).
- Tests: `tests/dialects/test_bigquery.py`, `tests/dialects/test_ordered_set_split.py`,
  `tests/dialects/test_dev2458_emission.py`, typing tests, goldens `dev1841` / `dev1915`, live
  `tests/integration/test_integration_bigquery.py`.
- `openspec/forward-merge-ledger.yaml`, `docs/database-support.md`; merge-resolved `pyproject.toml`,
  `docs/reference/opentelemetry.md`, `openspec/specs/aggregations/formula-templates/spec.md`.
