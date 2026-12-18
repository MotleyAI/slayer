# Metrics from joined datasets

In this tutorial you put metrics from two datasets in one query. At the end you have seen that the join changes
neither number. [Cross-dataset queries](../../concepts/cross-dataset-queries.md#cross-dataset-metrics) explains how.

You need the demo: run `slayer datasources create demo --ingest`. Run each query with `slayer query '<query>'`, or
ask your agent to send it through the MCP `query` tool.

## 1. Revenue by store

Start with one dataset. Note the revenue of each store.

```json
{
  "population": "orders",
  "metrics": ["sum(orders.order_total)"],
  "dimensions": ["stores.name"]
}
```

| stores.name | orders.order_total_sum |
|-------------|------------------------|
| Brooklyn | $1.45M |
| Chicago | $149.11K |
| Philadelphia | $1.30M |
| San Francisco | $121.97K |

## 2. Add a metric from items

An order has several items. A plain SQL join would repeat each order once per item, but the revenue here stays the
same.

```json
{
  "population": "orders",
  "metrics": ["sum(orders.order_total)", "count(items.*)"],
  "dimensions": ["stores.name"]
}
```

| stores.name | orders.order_total_sum | items._count |
|-------------|------------------------|--------------|
| Brooklyn | $1.45M | 197K |
| Chicago | $149.11K | 20K |
| Philadelphia | $1.30M | 174K |
| San Francisco | $121.97K | 16K |

## 3. Check the count from the other side

Count the items with `items` as the population. The numbers match step 2.

```json
{
  "population": "items",
  "metrics": ["count(items.*)"],
  "dimensions": ["orders.stores.name"]
}
```

| orders.stores.name | items._count |
|--------------------|--------------|
| Brooklyn | 197K |
| Chicago | 20K |
| Philadelphia | 174K |
| San Francisco | 16K |

## 4. Add a running total

Transforms work on a joined metric too. `cumsum` adds up the items month by month.

```json
{
  "population": "orders",
  "metrics": [
    "count(items.*)",
    {"metric": "cumsum(count(items.*))", "alias": "running_items"}
  ],
  "time_dimensions": [{"field": "orders.ordered_at", "granularity": "month", "date_range": "last 6 months"}]
}
```

| orders.ordered_at | items._count | running_items |
|-------------------|--------------|---------------|
| 2026-06-01 | 24K | 24.3K |
| 2026-07-01 | 24K | 48.8K |
| 2026-08-01 | 28K | 76.9K |
| 2026-09-01 | 32K | 109K |
| 2026-10-01 | 28K | 136K |
| 2026-11-01 | 29K | 165K |

The demo's dates follow the day you create it, so your months differ.

## Next

- [Cross-dataset queries](../../concepts/cross-dataset-queries.md): how SLayer picks the joins and keeps counts right.
- [Relationships](../05_relationships/relationships.md): follow relationships for dimensions.
- [The companion notebook](joined_metrics_nb.ipynb) runs similar steps with customers instead of items.
