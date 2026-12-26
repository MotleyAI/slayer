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
| `percent_rank(x[, direction=...])` | relative rank in [0, 1], lowest value 0 unless `direction='desc'` |
| `ntile(x, n=N[, direction=...])` | bucket 1..N, bucket 1 holds the lowest values unless `direction='desc'` |

## Time axis

Every transform except the rank family (`rank`, `dense_rank`, `percent_rank`, `ntile`)
needs a time dimension. With several, set `main_time_dimension`. Over an inner level
with a finer bucket (`max(change(sum(x, partition_by=plus(date_trunc('day', ...)))))`) it
steps along that bucket when it is on the active time dimension's column or, with no time
dimension, on the operand's only time column. Time-ordered
transforms run separately for every combination of the other dimensions: grouped by
customer, `cumsum` gives one running total per customer and `change` never compares one
customer with another.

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

`rank` and `dense_rank` require `direction='desc'` (highest is 1) or `'asc'`; `ntile` and `percent_rank` default to
`'asc'`. To break ties, pass sort keys instead of the value: `order_by=[desc(sum(orders.amount)), asc(customers.name)]`,
each item `asc(…)` or `desc(…)` (aggregate, dimension or expression); never both a value and `order_by=`.
`partition_by=` ranks within groups; its keys are any values the ranked cells determine. A NULL value (the first sort
key) ranks NULL, so a rank filter drops it; a NULL later key sorts as the largest value. Top N per group is a filter,
here the top customer of each region:

```json flavor:json
{"population": "orders", "dimensions": ["customers.regions.name", "customers.name"],
 "metrics": ["sum(orders.amount)"],
 "filters": ["rank(sum(orders.amount), partition_by=customers.regions.name, direction='desc') <= 1"]}
```

```sql flavor:sql
SELECT customers.regions.name, customers.name, SUM(orders.amount) AS amount FROM orders GROUP BY 1, 2
QUALIFY RANK() OVER (PARTITION BY customers.regions.name ORDER BY SUM(orders.amount) DESC) <= 1
```

SQL windows also work in expressions: `RANK() OVER (PARTITION BY customers.regions.name ORDER BY
SUM(orders.amount) DESC)` ranks cells, and a window with no aggregate inside (`ROW_NUMBER() OVER (PARTITION BY
orders.status ORDER BY orders.order_date)`) is a column of its dataset computed over the rows the query's field
filters keep, as SQL's `WHERE` applies before its windows; a filter on it applies after the windows. An unstated
NULL placement sorts NULL largest.

## Limits

`partition_by=` is accepted on the rank family only; other transforms partition by
the query's dimensions. Its keys are any values the ranked cells determine (`lower(customers.name)` by
`customers.name`). A row-level field that is not a query dimension cannot be mixed into a transform's input. A
filter on a transform's value applies after it, which is computed over every row the other filters keep; to drop
rows a transform must still see, use a stage ([help:json_queries](help:json_queries),
[help:sql_queries](help:sql_queries)).
