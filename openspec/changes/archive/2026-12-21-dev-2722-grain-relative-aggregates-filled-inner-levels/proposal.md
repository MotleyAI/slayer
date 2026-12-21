## Why

`partition_by=` names absolute keys, so a saved metric like "average revenue per customer" or "share of the period total" has to repeat the query's other dimensions and breaks in every other query. An inner level of a re-aggregation also only has the cells that have rows: "average daily revenue counting days without orders as 0" and "the biggest daily drop" need the inner days filled. MetricFlow v2 has both (`PARTITION BY EXCLUDING`, `PER (…)`, `PER (… WITH FILL [FROM (query)])`); SLayer has the machinery — partition resolution, re-aggregation, the time spine — but no spelling.

## What Changes

- **Grain-relative `partition_by`.** `partition_by=plus(k, …)` and `partition_by=except(k, …)` are the context grain — the nearest enclosing aggregation's grain, skipping a `first` / `last` whose grain is its operand's, else the query's dimensions — with the keys added or removed. Accepted on every aggregation, on the rank family's `partition_by=`, and in a measure-level window's `PARTITION BY`; refused in a row-level window, inside a key list, nested, and in top-level dimension position. A resolved relative aggregate is exactly its absolute twin.
- **Finer time buckets on an inner level.** A re-aggregation operand's partition key may be a time bucket that is not a query time dimension, finer than the query's bucket included. Today it is refused.
- **Filled inner levels.** A spine bucket that is an inner level finer than its consumer fills: the operand crosses every in-frame bucket with the other keys' tuples. `fill(k, V)` fills `k` from the distinct non-NULL values of the field reference `V` (a dataset field or a query stage column). Filled cells take the inner aggregate's empty value and change the outer's values, never the query's rows. A filled spine member needs a lower spine bound.
- **Time axis of an inner level.** A time-ordered transform's axis is the finest bucket of the active time column that its operand grain adds to its context grain, else the query's active time bucket; `max(change(…))` over a filled day level steps by day.
- **Dataset window fields** (the issue's third item) already hold: a field defined by a row-level window is computed over its dataset's rows before query filters. No change.

## Capabilities

### New Capabilities

(none)

### Modified Capabilities

- `queries/partitioned-aggregates`: relative `partition_by=`, finer time buckets on an inner level, filled inner levels.
- `queries/window-functions`: a measure-level window's `PARTITION BY` may be relative; a row-level window's may not.
- `queries/transforms`: the rank family's relative `partition_by=`; the time axis of an inner level.
- `queries/time-spine`: a filled spine member, its bounds and its fill set.
- `queries/type-errors`: the time-axis error names the inner level's axis, not only the query's active time bucket.

## Impact

- Code: `slayer/core/syntax.py` (parse nodes for `plus` / `except` / `fill`), `slayer/core/keys.py` (carrier of an unresolved relative grain and of a filled member), `slayer/engine/binding.py`, `slayer/engine/bind_inputs.py` (one top-down grain-typing pass), `slayer/engine/elaborate_env.py` (checks and refusals), `slayer/engine/compile/` (`spine.py`, `row_supply.py`, `stages.py`: the filled operand dataset, the inner axis), `slayer/sql/generator.py` (filled operand rows).
- Harness: `architecture/semantics.arc42.md` Axioms 2.4, 2.5, 5, 11.3, 11.7 and 15 (approved wording).
- Docs: `docs/concepts/expressions.md`, `docs/concepts/time.md`, help topics `slayer/memories/help_content/03_aggregations.md` and `04_transforms.md`, the `partition_by` wording in `slayer/core/query.py` field descriptions.
- Related: DEV-2721 lowers SLayer SQL's `PER`, `WITH FILL` and `PARTITION BY EXCLUDING` to these native forms.
