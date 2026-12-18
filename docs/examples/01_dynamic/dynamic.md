# Make it dynamic

In this tutorial you ask four questions that no dataset was built for. You change only the query, never the dataset.
At the end you know four ways a query shapes its own answer.

You need the demo: run `slayer datasources create demo --ingest`. Run each query with `slayer query '<query>'`, or ask
your agent to send it through the MCP `query` tool. The demo's dates follow the day you create it, so your months
differ from the ones below.

## 1. Pick the aggregation in the query

The `orders` dataset has one `order_total` field. The query says how to add it up.

```json
{
  "population": "orders",
  "metrics": ["sum(orders.order_total)", "avg(orders.order_total)", "median(orders.order_total)"],
  "dimensions": ["stores.name"]
}
```

| stores.name | orders.order_total_sum | orders.order_total_avg | orders.order_total_median |
|-------------|------------------------|------------------------|---------------------------|
| Brooklyn | $1.45M | $10.95 | $6.24 |
| Chicago | $149.11K | $11.17 | $6.37 |
| Philadelphia | $1.30M | $11.04 | $6.36 |
| San Francisco | $121.97K | $11.24 | $6.44 |

## 2. Compare each month with the one before

`change` subtracts the previous month. It reads the month from the query's time dimension.

```json
{
  "population": "orders",
  "metrics": [
    {"metric": "sum(orders.order_total)", "alias": "revenue"},
    {"metric": "change(revenue)", "alias": "change"}
  ],
  "time_dimensions": [{"field": "orders.ordered_at", "granularity": "month", "date_range": "last 6 months"}]
}
```

| orders.ordered_at | revenue | change |
|-------------------|---------|--------|
| 2026-06-01 | $181.16K | -4877 |
| 2026-07-01 | $184.62K | 3460 |
| 2026-08-01 | $210.20K | 25.6K |
| 2026-09-01 | $237.81K | 27.6K |
| 2026-10-01 | $204.49K | -33.3K |
| 2026-11-01 | $207.83K | 3338 |

## 3. Group by a value the dataset does not have

A dimension can be an expression. This one splits orders into large and small.

```json
{
  "population": "orders",
  "metrics": ["count(orders.*)", "sum(orders.order_total)"],
  "dimensions": [
    {"field": "CASE WHEN orders.order_total > 20 THEN 'large' ELSE 'small' END", "alias": "size"}
  ]
}
```

| size | orders._count | orders.order_total_sum |
|------|---------------|------------------------|
| large | 32K | $1.12M |
| small | 244K | $1.90M |

## 4. Aggregate an aggregate

To average each store's monthly revenue, send two queries in a list. The second reads the first by its `name`, with `stores.name` spelled
`stores__name`.

```json
[
  {
    "name": "monthly_store_revenue",
    "population": "orders",
    "metrics": ["sum(orders.order_total)"],
    "dimensions": ["stores.name"],
    "time_dimensions": [{"field": "orders.ordered_at", "granularity": "month"}]
  },
  {
    "population": "monthly_store_revenue",
    "metrics": ["avg(monthly_store_revenue.order_total_sum)"],
    "dimensions": ["monthly_store_revenue.stores__name"]
  }
]
```

| monthly_store_revenue.stores__name | monthly_store_revenue.order_total_sum_avg |
|------------------------------------|-------------------------------------------|
| Brooklyn | $76.56K |
| Chicago | $29.82K |
| Philadelphia | $52.16K |
| San Francisco | $24.39K |

## Next

- [Aggregations](../07_aggregations/aggregations.md): every way to add up a field.
- [Time](../04_time/time.md): more comparisons over time.
- [Multistage queries](../06_multistage_queries/multistage_queries.md): more ways to chain queries.
- [Queries](../../concepts/queries.md) and [Expressions](../../concepts/expressions.md) explain each part.
