## Why

On SLayer 1.10.0, every `median` and `percentile` on BigQuery fails with `Syntax error: Expected "(" but got keyword
GROUP`. The BigQuery dialect inherits the base `PERCENTILE_CONT(p) WITHIN GROUP (ORDER BY x)`, and BigQuery has
`PERCENTILE_CONT` only as an analytic function (DEV-2756). Production and storyline are pinned to 1.10.0, so the fix
ships in a 1.10.1 release from `1.x`.

## What Changes

- On BigQuery, `median` and `percentile(p=…)` render as an exact inline aggregate. It sorts the group's non-NULL
  values with `ARRAY_AGG(x IGNORE NULLS ORDER BY x)` and interpolates between the two positions around
  `p·(COUNT(x) − 1)`, as `PERCENTILE_CONT` does. The query's own `GROUP BY` forms the groups, so every groupable key
  type works, including FLOAT64, which BigQuery refuses to partition by.
- No statement rewrite: the uncommitted analytic split (`_ordered_set_split.py`, BigQuery `rewrite_statement`) is
  dropped.
- `docs/database-support.md`: BigQuery's `median` and `percentile` are supported and exact, and one group's values must
  fit a single worker.
- Not here: the 1.10.1 version bump and release (their own bump PR after this one merges), and main's forward merge
  plus its FLOAT64 partition bug (DEV-2758).

## Capabilities

### New Capabilities

### Modified Capabilities
- `aggregations/formula-templates`: adds "Median and percentile on BigQuery are exact", next to the Trino requirement.

## Impact

- Code: `slayer/sql/dialects/bigquery.py` only. It overrides `build_percentile`; `build_median` inherits it.
- Tests: `tests/dialects/test_bigquery.py`; `tests/integration/test_integration_bigquery.py` (a new small fixture
  table); goldens `tests/golden/dev1841_sql_baseline.json`, `tests/golden/dev1915_sql_baseline.json`,
  `tests/golden/dev1934_dialect_hooks.json` (BigQuery keys only).
- Docs: `docs/database-support.md`.
- No other dialect, API or stored format changes.
