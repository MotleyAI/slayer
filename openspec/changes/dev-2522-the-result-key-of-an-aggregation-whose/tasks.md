## 1. Tests (pr-tests)

- [x] 1.1 New `tests/test_dev2522_partition_key_names.py`, executing on `orders_engine` (`tests/_dev2420_fixtures.py`) for sqlite and duckdb: one test per spec scenario (aggregate partition key beside its own dimension; computed scalar key inline; via alias `k`; aggregate-valued parameter with a computed partition key; field keys unchanged; `iif(amount > 20 …)` vs `iif(amount < 20 …)` colliding unaliased and returning their own values aliased), asserting columns and rows
- [x] 1.2 In the same file, SQL tests: no identifier in the emitted SQL of those queries, nor of `sum(orders.amount, partition_by=iif(sum(orders.amount, partition_by=orders.city) >= 35, 1, 0))`, carries an internal key spelling (`ColumnKey`, `FieldKey`, `path_leaf`, `anchor_None`, `frozenset`, `Key_`)
- [x] 1.3 Unit sweep over every `ValueKey` kind (`VALUE_KEY_TYPES`) as a partition key, as the grain of an aggregate parameter and as a transform input: `partition_by_suffix` and `agg_kwarg_canonical_str` carry no internal spelling; a transform-valued parameter with a non-field input included
- [x] 1.4 Unit test: all four `canonical_aggregate_alias` profiles of an aggregate with a non-field partition key carry the clean suffix
- [x] 1.5 Align `tests/test_dev1871_alias_stability.py` (approved): `_IIF_SUFFIX` = `_partition_by_iif_sum_amount_partition_by_city_35_1_0`; import `partition_by_suffix` from `slayer.sql.naming`; remove `test_aggregate_key_legacy_str`; drop the `partition_keys_frozenset_…` example from the module docstring

## 2. Implementation (pr-implement)

- [x] 2.1 `slayer/core/refs.py`: one fragment renderer total over every key kind (field → path + leaf; aggregate → parameter form `_agg_key_canonical_str`; any other → `auto_name_from_expression(key_display(key))`), used by the grain of `_agg_key_canonical_str`, the input and partition/time keys of `_transform_key_canonical_str`
- [x] 2.2 Move `partition_by_suffix` into `slayer/sql/naming.py`; its aggregate branch calls `canonical_aggregate_alias(…, profile="declared_name")`, `TimeTruncKey` / `ListSetKey` unwrap to their source as today
- [x] 2.3 Remove `legacy_key_str` (no caller left)
- [x] 2.4 Re-bless `tests/golden/dev1824_sql_baseline.json` `lift/nested_attach` (bigquery, duckdb, postgres, sqlite, tsql) and check the diff touches only aliases
- [x] 2.5 Docs: `docs/examples/07_aggregations/aggregations.md` "Result column naming" — one sentence on non-field partition keys, rows for `sum(orders.revenue, partition_by=sum(orders.revenue, partition_by=orders.region))` and a computed key, using demo fields
- [x] 2.6 Gates: the local test scope, `ruff`, `basedpyright` against the baseline, `la-arch-check`
