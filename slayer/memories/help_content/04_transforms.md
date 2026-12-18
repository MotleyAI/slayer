# Transforms

A transform wraps an aggregated value and computes across result rows. Transforms
work in metrics, filters and order, and nest in either order
(`cumsum(change(sum(orders.amount)))`, `change(cumsum(sum(orders.amount)))`).

## Catalogue

| Transform | Result |
|---|---|
| `cumsum(x)` | running total, starting at the first returned bucket |
| `change(x)` | `x` minus the previous bucket's value |
| `change_pct(x)` | `(x - previous) / previous`; NULL when the previous value is 0 or missing |
| `time_shift(x, n[, 'year'])` | the value `n` buckets (or another granularity's periods) away |
| `lag(x, n)` / `lead(x, n)` | the value `n` result rows back / ahead |
| `consecutive_periods(p)` | length of the current trailing run where the predicate `p` holds |
| `rank(x, direction=...)` | rank, ties share a rank, gaps after ties |
| `dense_rank(x, direction=...)` | rank without gaps |
| `percent_rank(x)` | relative rank in [0, 1], lowest value 0 |
| `ntile(x, n=N)` | bucket 1..N, bucket 1 holds the lowest values |

## Order and series

`cumsum`, `change`, `change_pct`, `time_shift`, `lag`, `lead` and `consecutive_periods` are ordered. With no
`order_by=` the order is the query's time dimension (with several, set `main_time_dimension`), and the transform
runs separately for every combination of the other dimensions: grouped by store, `cumsum` gives one running total
per store and `change` never compares one store with another.

`order_by=` states any other order and needs no time dimension: one SQL order item or a list of them,
`value [ASC|DESC] [NULLS FIRST|LAST]`, each value an aggregate or a query dimension. NULL sorts largest unless
placed; the dimensions not named break ties, ascending. `partition_by=` names the series (`[]` is the whole
result); omitted, a series is the dimensions that are not order keys. Pareto, the running revenue over customers
from the largest, grouped by `orders.customer_id`:
`cumsum(sum(orders.amount), order_by=sum(orders.amount) DESC, partition_by=[])`.

Ordered by one time dimension, a step is a calendar step. Under any other order a step is one result row:
`time_shift(x, -1)` is the previous row and takes no unit, and a missing value is no gap. `order_by=` naming one of
several time dimensions selects it for that transform.

`change`, `change_pct` and `time_shift` match buckets by calendar, so a missing
month gives NULL rather than comparing with an older one, and they read the bucket
before the query's date range. `lag` / `lead` shift by result row: NULL at the edges
and blind to gaps. Prefer `change_pct` for growth and `time_shift` for custom
arithmetic or a different grain (`time_shift(x, -1, 'year')` on months is
year-over-year; `time_shift(cumsum(x), -1, 'year')` is the running total over the query's
range moved back a year — the prior year-to-date under a year-to-date range).

`consecutive_periods` takes a predicate (`sum(orders.amount) > 0`) or a value (true when
non-NULL and non-zero); a false or missing bucket resets the run to 0.

## Ranking

`rank` and `dense_rank` require `direction='desc'` (highest is 1) or `'asc'`.
`partition_by=` ranks within groups; its keys are any values the ranked cells determine. A NULL value
ranks NULL, so a rank filter drops it. Top N per group is a filter:
`rank(sum(orders.amount), partition_by=stores.region, direction='desc') <= 3`. Ossie's SQL windows
also work: `RANK() OVER (PARTITION BY stores.region ORDER BY SUM(orders.amount) DESC)` ranks cells, and a window
with no aggregate inside (`ROW_NUMBER() OVER (PARTITION BY orders.region ORDER BY orders.ordered_at)`) is a column of
its dataset computed over the rows the query's field filters keep, as SQL's `WHERE` applies before its windows; a filter
on it applies after the windows. An unstated NULL placement sorts NULL largest.

## Limits

A `partition_by=` or `order_by=` key is any value the transform's cells determine (`lower(orders.city)` by
`orders.city`); the rank family takes no `order_by=`. Ordered by the time dimension alone, `change`, `change_pct`,
`time_shift` and `consecutive_periods` refuse a `partition_by=` that leaves several rows per bucket in a series:
add a second `order_by=` key. A row-level field that is not a query dimension cannot be
mixed into a transform's input. Whether a filter needs a stage around a transform:
the query object's `name` field.
