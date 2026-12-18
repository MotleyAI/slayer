# Time: compare periods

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
| 2026-06-01 | $181.16K |
| 2026-07-01 | $184.62K |
| 2026-08-01 | $210.20K |
| 2026-09-01 | $237.81K |
| 2026-10-01 | $204.49K |
| 2026-11-01 | $207.83K |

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
| 2026-06-01 | $181.16K | -4877 | -0.026 |
| 2026-07-01 | $184.62K | 3460 | 0.019 |
| 2026-08-01 | $210.20K | 25.6K | 0.139 |
| 2026-09-01 | $237.81K | 27.6K | 0.131 |
| 2026-10-01 | $204.49K | -33.3K | -0.140 |
| 2026-11-01 | $207.83K | 3338 | 0.016 |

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
| 2026-06-01 | $181.16K | 55.5K |
| 2026-07-01 | $184.62K | 93.6K |
| 2026-08-01 | $210.20K | 96.3K |
| 2026-09-01 | $237.81K | 105K |
| 2026-10-01 | $204.49K | 99.0K |
| 2026-11-01 | $207.83K | 99.6K |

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
| Brooklyn | 2026-04-01 | $330.40K | 334K |
| Brooklyn | 2026-07-01 | $334.46K | 334K |
| Chicago | 2026-07-01 | $51.76K | 51.8K |
| Philadelphia | 2026-04-01 | $211.71K | 208K |
| Philadelphia | 2026-07-01 | $208.42K | 208K |
| San Francisco | 2026-07-01 | $37.99K | 38.0K |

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
| Philadelphia | 2026-04-01 | $211.71K | 11.6K |
| Philadelphia | 2026-07-01 | $208.42K | -3289 |

## Next

- [Time](../../concepts/time.md): periods such as `2025-Q1`, relative ranges, time zones and custom granularities.
- [Expressions](../../concepts/expressions.md#transform-functions): every transform, such as `cumsum` and `rank`.
- [Make it dynamic](../01_dynamic/dynamic.md): other ways a query shapes its own answer.
- [The companion notebook](time_nb.ipynb) runs these steps in Python.
