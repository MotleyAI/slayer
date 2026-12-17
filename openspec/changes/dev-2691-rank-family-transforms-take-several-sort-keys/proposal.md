## Why

`rank`, `dense_rank`, `percent_rank` and `ntile` order by one value, so a query cannot say how ties break ("top 10
customers by revenue, ties by name"), and `ntile` / `percent_rank` cannot order descending (GitHub #577). The SQL
`OVER` form can, but with Ossie's NULL placement and without the function form's NULL rule and deterministic `ntile`.

## What Changes

- The four rank-family transforms take `order_by=[desc(k1), asc(k2), …]`: an ordered list of sort keys, each a measure,
  formula, dimension, row-level expression or nested transform with its own direction. A call gives either a positional
  value or `order_by=`, never both; every item is `asc(…)` or `desc(…)`.
- `direction=` is the one-key spelling of `order_by=` on all four: still required on `rank` / `dense_rank`, now
  accepted on `ntile` / `percent_rank` with `asc` the default. `ntile(x, n=2, direction='desc')`, refused today, works.
- The window orders by every key. A NULL first key ranks NULL as today; a NULL later key only sorts, as the largest
  value, on every dialect. `ntile` still breaks remaining ties by the cell's grain.
- Unnamed result keys append each later key and its direction; every existing name is unchanged.
- The stored-document `direction='desc'` fill-in never rewrites a call carrying `order_by=`.
- Docs: a top-N-per-group example with a tie-break, the new signatures and NULL rule.

## Capabilities

### New Capabilities

### Modified Capabilities
- `queries/transforms`: rank-family ordering takes several sort keys (new requirement); `direction=` becomes the
  one-key shorthand on all four transforms; the NULL rule names the first key; the stored fill-in skips `order_by=`
  calls.
- `queries/measure-naming`: unnamed rank-family names spell each later sort key and its direction.

## Impact

- `slayer/core/direction.py`, `slayer/core/keys.py` (rank-family `TransformKey` carries its sort keys), every reader of
  a transform's operands (`core/refs.py`, `engine/compile/*`, `engine/elaborate_env.py`, `engine/binding.py`),
  `slayer/sql/generator.py` (window rendering), `slayer/sql/naming.py`, `slayer/core/formula.py` (importer validator),
  `slayer/storage/rank_direction_migration.py`.
- Docs: `docs/concepts/expressions.md`, `slayer/memories/help_content/04_transforms.md`, and other pages showing the
  rank family.
- No API shape or storage format change; no new dependency.
