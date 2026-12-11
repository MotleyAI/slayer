## Why

A `first` / `last` aggregation with no explicit ranking key, bucketed as a time dimension, fails with an internal
`NotImplementedError` ("Ranked CTE cannot anchor a AggregateKey"), while the same query with `min` / `max` works. Its
default ranking key resolves to the time dimension's un-truncated source — the ranked aggregation itself — so it
ranks by its own value; nothing at plan time rules that cycle out.

## What Changes

- A default ranking-key candidate whose value contains the ranked aggregation itself, at any depth, is no candidate;
  resolution moves on to the next candidate (so `first(order_date, partition_by=customer)` as a cohort ranks by the
  default time dimension and equals the `min` cohort).
- The ranked and trailing-window producer kernels refuse, at plan time, a ranking key that still holds an
  aggregate or transform; SQL generation no longer decides on the key's shape (its raise becomes an internal
  invariant error).
- A time dimension reading a ranked aggregation's value is no default ranking key of that same aggregation.

## Capabilities

### New Capabilities

### Modified Capabilities
- `aggregations/functional-form`: Default ranking key — a candidate holding the ranked aggregation itself is skipped.
- `aggregations/functional-form`: Positional parameters fold onto declared parameter order — DEV-2436's explicit
  ranking-key wording restored over a stale re-statement.
- `queries/time-dimensions`: Time dimensions over attached values — the default-ranking-key clause excepts the ranked
  aggregation itself.

## Impact

- `slayer/engine/ranked_planner.py` (default ranking-key resolution), `slayer/engine/compile/stages.py` (kernel
  construction), `slayer/ir/planned.py` (kernel types), `slayer/sql/generator.py` (the render-time raise).
- `tests/test_law_guard_ratchet.py`: the expressiveness allowlist loses `^Ranked CTE cannot anchor`.
- No API, storage or dependency change.
