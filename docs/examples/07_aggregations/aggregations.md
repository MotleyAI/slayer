# Aggregations

In this tutorial you add up the same field in many ways, all chosen in the query. At the end you also define an
aggregation of your own. [Expressions](../../concepts/expressions.md#aggregations) lists every aggregation and its
arguments.

You need the demo: run `slayer datasources create demo --ingest`. Run each query with `slayer query '<query>'`, or
ask your agent to send it through the MCP `query` tool.

## 1. Add up one field four ways

A field is a value on each row. The query picks how to add it up, so one field gives many metrics.

```json
{
  "population": "orders",
  "metrics": ["sum(orders.order_total)", "avg(orders.order_total)", "min(orders.order_total)", "max(orders.order_total)"],
  "dimensions": ["stores.name"]
}
```

| stores.name | orders.order_total_sum | orders.order_total_avg | orders.order_total_min | orders.order_total_max |
|-------------|------------------------|------------------------|------------------------|------------------------|
| Brooklyn | $1.45M | $10.95 | $0.00 | $102.96 |
| Chicago | $149.11K | $11.17 | $0.00 | $103.06 |
| Philadelphia | $1.30M | $11.04 | $0.00 | $106.00 |
| San Francisco | $121.97K | $11.24 | $0.00 | $101.05 |

## 2. Count rows and distinct values

`count(orders.*)` counts rows. `count_distinct` counts different values, here the customers of each store.

```json
{
  "population": "orders",
  "metrics": ["count(orders.*)", "count_distinct(orders.customer_id)"],
  "dimensions": ["stores.name"]
}
```

| stores.name | orders._count | orders.customer_id_count_distinct |
|-------------|---------------|-----------------------------------|
| Brooklyn | 133K | 701 |
| Chicago | 13K | 332 |
| Philadelphia | 118K | 450 |
| San Francisco | 11K | 301 |

## 3. Add up a calculation

An aggregation can read a calculation on each row. This one is revenue without tax.

```json
{
  "population": "orders",
  "metrics": [{"metric": "sum(orders.order_total - orders.tax_paid)", "alias": "net_revenue"}],
  "dimensions": ["stores.name"]
}
```

| stores.name | net_revenue |
|-------------|-------------|
| Brooklyn | 1398713.00 |
| Chicago | 140385.00 |
| Philadelphia | 1230218.00 |
| San Francisco | 113514.00 |

## 4. Median and percentiles

`p` is the fraction, from 0 to 1. Here 90% of orders cost less than the last column.

```json
{
  "population": "orders",
  "metrics": ["median(orders.order_total)", "percentile(orders.order_total, p=0.9)"],
  "dimensions": ["stores.name"]
}
```

| stores.name | orders.order_total_median | orders.order_total_percentile_p_0_9 |
|-------------|---------------------------|-------------------------------------|
| Brooklyn | $6.24 | $20.80 |
| Chicago | $6.37 | $21.25 |
| Philadelphia | $6.36 | $21.20 |
| San Francisco | $6.44 | $22.57 |

## 5. Weighted average

The demo's `orders` dataset weights `weighted_avg` by `subtotal`. So this is each store's tax rate, with large orders
counting more.

```json
{
  "population": "orders",
  "metrics": ["weighted_avg(orders.tax_paid / orders.subtotal)"],
  "dimensions": ["stores.name"]
}
```

| stores.name | orders.tax_paid_subtotal_weighted_avg |
|-------------|---------------------------------------|
| Brooklyn | 0.040 |
| Chicago | 0.062 |
| Philadelphia | 0.060 |
| San Francisco | 0.074 |

To use another weight, pass it: `weighted_avg(orders.tax_paid / orders.subtotal, weight=orders.order_total)`.

## 6. Divide one aggregate by another

Metrics take arithmetic. This one is the average order value.

```json
{
  "population": "orders",
  "metrics": [{"metric": "sum(orders.order_total) / count(orders.*)", "alias": "aov"}],
  "dimensions": ["stores.name"]
}
```

| stores.name | aov |
|-------------|-----|
| Brooklyn | 11.0 |
| Chicago | 11.2 |
| Philadelphia | 11.0 |
| San Francisco | 11.2 |

## 7. Share of the total

`partition_by=[]` adds up over all rows, and repeats the total on each one. Divide by it to get each store's share.

```json
{
  "population": "orders",
  "metrics": [
    {"metric": "sum(orders.order_total)", "alias": "revenue"},
    {"metric": "revenue / sum(orders.order_total, partition_by=[])", "alias": "share_of_total"}
  ],
  "dimensions": ["stores.name"]
}
```

| stores.name | revenue | share_of_total |
|-------------|---------|----------------|
| Brooklyn | $1.45M | 0.480 |
| Chicago | $149.11K | 0.049 |
| Philadelphia | $1.30M | 0.430 |
| San Francisco | $121.97K | 0.040 |

## 8. Define your own aggregation

A dataset can add aggregations, written as a SQL template. `{value}` is the value being aggregated, and `lo` and `hi`
are parameters with defaults.

```yaml
name: order_stats
data_source: jaffle_shop
sql_table: orders
fields:
  - {name: id, primary_key: true}
  - {name: order_total, datatype: Decimal}
aggregations:
  - name: trimmed_mean
    expression: "AVG(CASE WHEN {value} BETWEEN {lo} AND {hi} THEN {value} END)"
    params:
      - {name: lo, sql: "0"}
      - {name: hi, sql: "1000"}
```

Save it as `order_stats.yaml` and run `slayer datasets create order_stats.yaml`. Then call it like a built-in:

<!-- doc-check: needs-setup -->
```json
{"metrics": ["avg(order_stats.order_total)", "trimmed_mean(order_stats.order_total, lo=5, hi=50)"]}
```

| order_stats.order_total_avg | order_stats.order_total_trimmed_mean_hi_50_lo_5 |
|-----------------------------|-------------------------------------------------|
| 11.0 | 10.835355412377885 |

## 9. Limit what a field accepts

`allowed_aggregations` lists the aggregations a field takes. Change the field in `order_stats.yaml`, and run
`slayer datasets create order_stats.yaml` again.

```yaml
fields:
  - {name: order_total, datatype: Decimal, allowed_aggregations: [sum, avg, trimmed_mean]}
```

Now SLayer refuses `max(order_stats.order_total)`, and the error lists the aggregations it allows.

## Next

- [Expressions](../../concepts/expressions.md#aggregations): every aggregation, `window=` for trailing periods, and
  `partition_by=` in full.
- [Custom aggregations](../../concepts/datasets.md#custom-aggregations) and
  [aggregation eligibility](../../concepts/datasets.md#aggregation-eligibility): the dataset keys from steps 8 and 9.
- [Database support](../../database-support.md#aggregation-support): how each database computes percentiles and
  approximate counts.
- [The companion notebook](aggregations_nb.ipynb) runs similar steps in Python.
