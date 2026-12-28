# Compare revenue over time

In this tutorial you compare revenue over time: with the month before, with last year, and with the latest quarter.
At the end you can find the stores whose revenue fell last quarter, with one query.
[Time](../../concepts/time.md) and [Expressions](../../concepts/expressions.md#transform-functions) explain each part.

You need the demo: run `slayer datasources create demo --ingest`. Run each query with `slayer query '<query>'`, or
ask your agent to send it through the MCP `query` tool. The demo's dates follow the day you create it, so your
months differ from the ones below.

## 1. Revenue by month

A time dimension groups by a date cut to a period. `date_range` keeps the last six whole months.

```json
{
  "population": "orders",
  "metrics": ["sum(orders.order_total)"],
  "time_dimensions": [{"field": "orders.ordered_at", "granularity": "month", "date_range": "last 6 months"}]
}
```

| orders.ordered_at | orders.order_total_sum |
|-------------------|------------------------|
| 2026-06-01 | 182678.47 |
| 2026-07-01 | 186907.59 |
| 2026-08-01 | 190066.34 |
| 2026-09-01 | 238227.17 |
| 2026-10-01 | 217948.77 |
| 2026-11-01 | 202534.48 |

## 2. Compare with the month before

`change` subtracts the previous month, and `change_pct` gives the change as a fraction. Both read the month from the
time dimension.

```json
{
  "population": "orders",
  "metrics": [
    "sum(orders.order_total)",
    {"metric": "change(sum(orders.order_total))", "alias": "change"},
    {"metric": "change_pct(sum(orders.order_total))", "alias": "change_pct"}
  ],
  "time_dimensions": [{"field": "orders.ordered_at", "granularity": "month", "date_range": "last 6 months"}]
}
```

| orders.ordered_at | orders.order_total_sum | change | change_pct |
|-------------------|------------------------|--------|------------|
| 2026-06-01 | 182678.47 | 427.84 | 0.002347536466677783 |
| 2026-07-01 | 186907.59 | 4229.12 | 0.023150620869552937 |
| 2026-08-01 | 190066.34 | 3158.75 | 0.016900062752935822 |
| 2026-09-01 | 238227.17 | 48160.83 | 0.25338957965939685 |
| 2026-10-01 | 217948.77 | -20278.40 | -0.08512211264567346 |
| 2026-11-01 | 202534.48 | -15414.29 | -0.07072437252112045 |

The first month has a change too: SLayer reads May, even though `date_range` leaves it out.

## 3. Compare with last year

`time_shift` returns the value from another period, here one year back.

```json
{
  "population": "orders",
  "metrics": [
    "sum(orders.order_total)",
    {"metric": "time_shift(sum(orders.order_total), -1, 'year')", "alias": "last_year"}
  ],
  "time_dimensions": [{"field": "orders.ordered_at", "granularity": "month", "date_range": "last 6 months"}]
}
```

| orders.ordered_at | orders.order_total_sum | last_year |
|-------------------|------------------------|-----------|
| 2026-06-01 | 182678.47 | 49877.53 |
| 2026-07-01 | 186907.59 | 85921.89 |
| 2026-08-01 | 190066.34 | 94433.66 |
| 2026-09-01 | 238227.17 | 100033.23 |
| 2026-10-01 | 217948.77 | 104297.22 |
| 2026-11-01 | 202534.48 | 96735.33 |

Use `change` and `time_shift` to compare calendar periods. Use `lag` only to read the previous row, whatever its date.

## 4. Show the latest quarter on every row

`last` over an aggregate picks the value of the latest period. It repeats that value on each of the store's rows.

```json
{
  "population": "orders",
  "metrics": [
    "sum(orders.order_total)",
    {"metric": "last(sum(orders.order_total))", "alias": "latest_quarter"}
  ],
  "dimensions": ["stores.name"],
  "time_dimensions": [{"field": "orders.ordered_at", "granularity": "quarter", "date_range": "last 2 quarters"}]
}
```

| stores.name | orders.ordered_at | orders.order_total_sum | latest_quarter |
|-------------|-------------------|------------------------|----------------|
| Brooklyn | 2026-04-01 | 327253.96 | 336315.49 |
| Brooklyn | 2026-07-01 | 336315.49 | 336315.49 |
| Chicago | 2026-07-01 | 41494.49 | 41494.49 |
| Philadelphia | 2026-04-01 | 212781.97 | 209080.01 |
| Philadelphia | 2026-07-01 | 209080.01 | 209080.01 |
| San Francisco | 2026-07-01 | 28311.11 | 28311.11 |

## 5. Keep the stores whose revenue fell

Transforms nest, and filters can use them. This filter keeps each store whose latest quarter brought less than the
one before.

```json
{
  "population": "orders",
  "metrics": [
    "sum(orders.order_total)",
    {"metric": "change(sum(orders.order_total))", "alias": "change"}
  ],
  "dimensions": ["stores.name"],
  "time_dimensions": [{"field": "orders.ordered_at", "granularity": "quarter", "date_range": "last 2 quarters"}],
  "filters": ["last(change(sum(orders.order_total))) < 0"]
}
```

| stores.name | orders.ordered_at | orders.order_total_sum | change |
|-------------|-------------------|------------------------|--------|
| Philadelphia | 2026-04-01 | 212781.97 | 18776.28 |
| Philadelphia | 2026-07-01 | 209080.01 | -3701.96 |

## Next

- [Time](../../concepts/time.md): periods such as `2025-Q1`, relative ranges, time zones and custom granularities.
- [Expressions](../../concepts/expressions.md#transform-functions): every transform, such as `cumsum` and `rank`.
- [The companion notebook](https://github.com/MotleyAI/slayer/blob/main/docs/examples/04_time/time_nb.ipynb) runs these steps in Python.
