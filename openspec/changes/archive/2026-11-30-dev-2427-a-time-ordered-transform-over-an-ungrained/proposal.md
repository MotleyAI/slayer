## Why

An ungrained aggregate inside an aggregation's source or parameters gets two keys when it also appears under a
transform there: the bare one keeps no grain, the transform-wrapped one the defaulted query grain. One value then
interns to two slots, and `max(change(sum(items.qty)))`, `max(change_pct(…))` and
`max(sum(items.qty) - time_shift(sum(items.qty), -1))` over another dataset fail with an internal duplicate-alias
error (DEV-2427). The same position rule also leaves an ungrained inner of a nested second-order aggregation read at
its layer's grouping under `to_many_handling: "broadcast"`, a wrong value.

## What Changes

- An aggregate with no `partition_by=` anywhere inside an aggregation's source or parameters takes the query grain,
  marked as defaulted, whether or not a transform encloses it. The `first` / `last` clause of the existing rule is
  subsumed; top-level positions and an aggregation's own `FILTER (WHERE …)` are unchanged.
- The crashes above return the values of their explicit-grain spelling.
- `sum(max(sum(items.qty), partition_by=orders.region))` under `"broadcast"` reads the per-region largest monthly
  total (5 / 6 on the three-dataset seed) instead of the region total, without a `degenerate_reaggregation` warning.
- A defaulted inner whose written twin (same aggregate, same grain) appears in the query resolves as written, as the
  requirement already states; its `associated` warning goes with it.
- Every other value, warning and error stays as it is; one golden case changes alias names only.

## Capabilities

### New Capabilities

### Modified Capabilities
- `queries/transforms`: "An ungrained inner aggregate types at the query grain" covers every position inside an
  aggregation's source or parameters, and gains scenarios on a three-dataset seed.

## Impact

- `slayer/core/keys.py` (`default_nested_grains`).
- Tests: `tests/test_transform_operand_grain.py`; golden `param/ungrained_reagg` of
  `tests/test_dev1859_golden_sql.py` re-blessed (alias names only, 7 dialects).
- No API, docs or architecture change.
