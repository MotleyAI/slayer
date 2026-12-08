## Why

An aggregate whose `partition_by=` key is not a field — an aggregate, or a computed scalar such as
`orders.status || orders.city` — gets a result key that spells the engine's internal key repr
(`orders.amount_sum_partition_by_source_ColumnKey_path_leaf_amount_agg_sum_…`). The same leak reaches
an aggregate-valued parameter's partition keys and a transform-valued parameter's input, and every
internal SQL alias built from them. The rows are correct; only the names are wrong.

## What Changes

- A derived name spells every partition key, parameter and transform input from the expression: an
  aggregate partition key by its own derived name (`amount_sum_partition_by_status`), any other
  non-field key by its sanitised expression text (`concat_status_city`).
- Every name that holds no internal spelling today is unchanged.
- Two metrics whose partition keys sanitise alike now derive one result key and fail loudly unless
  aliased, as colliding derived keys already do.

## Capabilities

### New Capabilities

### Modified Capabilities
- `queries/measure-naming`: a derived name never carries an internal key spelling; non-field partition
  keys, aggregate-parameter partition keys and transform inputs are spelled from the expression.

## Impact

- `slayer/core/refs.py`: one fragment renderer total over every key kind replaces the `legacy_key_str` /
  `str()` fallbacks; `legacy_key_str` is removed.
- `slayer/sql/naming.py`: takes over `partition_by_suffix` (an aggregate partition key is named by
  `canonical_aggregate_alias`).
- Result keys and emitted SQL aliases of the affected queries change; `tests/golden/dev1824_sql_baseline.json`
  (`lift/nested_attach`) is re-blessed.
- Docs: `docs/examples/07_aggregations/aggregations.md` result-column naming.
