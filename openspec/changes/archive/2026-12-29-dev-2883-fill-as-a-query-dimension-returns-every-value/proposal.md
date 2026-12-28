## Why

A query returns only the dimension combinations that have data, but transition matrices, heatmaps and "every region by
every status" need the full grid, with 0 in the empty cells (GitHub #580). The population and the time spine decide
which cells exist; `fill` only fills an inner level and is refused as a dimension, so no query can ask for the grid.

## What Changes

- `fill(k, V)` and `fill(k)` (`fill(k)` ≡ `fill(k, k)`) are accepted as query dimensions and as a `time_dimensions`
  field. A filled dimension makes its fill set part of the population: the rows are `R ∪ F₁ × … × Fₙ × π(R)`, `R` the
  rows with each fill read as plain `k`, `π(R)` its tuples of the other dimensions (the unit when there are none).
- Transforms and windows evaluate over the filled domain; measure filters, order and limit apply over the filled rows.
- A fill key may be any row-level expression with a home, in every position (inner levels and SLayer SQL `WITH FILL`
  without `FROM` included); `fill(k)` works on an inner level too.
- SLayer SQL: `GROUP BY <key> WITH FILL [FROM (<query>)]`, also inside grouping sets; refused under `ossie`.
- The reported population names the fills (`fill(…) × … × P`); `row_sources` lists the fill sets' datasets.
- No `complete` and no `fill_value` setting: an empty cell takes the aggregation's empty value, and
  `coalesce(metric, X)` gives any other.
- The `fill` refusal narrows to a query-grain `partition_by` and transform/window partitions; its remedy names a filled
  dimension.

## Capabilities

### New Capabilities

### Modified Capabilities
- `queries/population`: a filled dimension lists every value of its fill set as a row.
- `queries/partitioned-aggregates`: `fill(k)`, expression keys, and the narrowed refusal.
- `queries/transforms`: a transform's domain under filled dimensions.
- `lang/extensions`: `WITH FILL` on a `GROUP BY` key; `WITH FILL` without `FROM` on an expression key.

## Impact

- Code: `slayer/core/syntax.py` (dimension `fill`, `GROUP BY … WITH FILL`, printer), `slayer/engine/binding.py`,
  `slayer/engine/relative_grains.py`, population inference and reporting (`slayer/engine/query_engine.py`,
  `slayer/engine/population/`), row supply and domain (`slayer/engine/compile/stages.py`, `row_supply.py`),
  SQL generation (`slayer/sql/generator.py`), SLayer SQL binding and lowering (`slayer/lang/`), remedies
  (`slayer/core/errors.py`, `slayer/lang/remedies.py`).
- Architecture: `architecture/semantics.arc42.md` Axioms 11.6, 12.6 (new) and 15.
- Docs and agent surface: `docs/concepts/queries.md`, `docs/concepts/expressions.md`, help topics
  `03_aggregations`, `07_json_queries`, `08_sql_queries`, MCP query texts.
- Contributor PR #866 (`f4e052030`) is merged into the branch and its implementation replaced; its tests are kept,
  reworked to this design.
