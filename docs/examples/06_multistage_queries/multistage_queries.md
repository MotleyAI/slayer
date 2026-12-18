# Multistage queries

In this tutorial you chain queries: one query's rows become the dataset of the next. At the end you can average
monthly totals and group orders by a bucket computed from another query.
[Saved and multistage queries](../../concepts/saved-and-multistage-queries.md) explains each part.

You need the demo: run `slayer datasources create demo --ingest`. Run each query with `slayer query '<query>'`, or
ask your agent to send it through the MCP `query` tool.

## 1. Run the first stage alone

This query returns one row per store and month. The next step averages these rows.

```json
{
  "population": "orders",
  "metrics": ["sum(orders.order_total)"],
  "dimensions": ["stores.name"],
  "time_dimensions": [{"field": "orders.ordered_at", "granularity": "month", "date_range": "last 2 months"}]
}
```

| stores.name | orders.ordered_at | orders.order_total_sum |
|-------------|-------------------|------------------------|
| Brooklyn | 2026-10-01 | $90.29K |
| Brooklyn | 2026-11-01 | $82.26K |
| Chicago | 2026-10-01 | $31.80K |
| Chicago | 2026-11-01 | $39.41K |
| Philadelphia | 2026-10-01 | $55.36K |
| Philadelphia | 2026-11-01 | $51.34K |
| San Francisco | 2026-10-01 | $27.05K |
| San Francisco | 2026-11-01 | $34.82K |

## 2. Average the monthly revenue per store

Send a list of two queries. Give the first a `name`, and use that name as the second one's `population`.

```json
[
  {
    "name": "monthly_store_revenue",
    "population": "orders",
    "metrics": [{"metric": "sum(orders.order_total)", "alias": "revenue"}],
    "dimensions": ["stores.name"],
    "time_dimensions": [{"field": "orders.ordered_at", "granularity": "month"}]
  },
  {
    "population": "monthly_store_revenue",
    "metrics": ["avg(monthly_store_revenue.revenue)"],
    "dimensions": ["monthly_store_revenue.stores__name"]
  }
]
```

| monthly_store_revenue.stores__name | monthly_store_revenue.revenue_avg |
|------------------------------------|-----------------------------------|
| Brooklyn | $76.56K |
| Chicago | $29.82K |
| Philadelphia | $52.16K |
| San Francisco | $24.39K |

The `alias` names the first stage's column `revenue`. Its `stores.name` column becomes `stores__name`.

## 3. Group orders by a computed bucket

The first stage counts each customer's orders. The second joins it to `orders` for this query only, then groups by a
bucket of that count.

```json
[
  {
    "name": "customer_activity",
    "population": "orders",
    "metrics": ["count(orders.*)"],
    "dimensions": ["orders.customer_id"]
  },
  {
    "population": "orders",
    "extensions": [{
      "dataset": "orders",
      "relationships": [{"to": "customer_activity", "from_columns": ["customer_id"], "to_columns": ["customer_id"]}]
    }],
    "metrics": ["count(orders.*)", "sum(orders.order_total)"],
    "dimensions": [{"field": "CASE WHEN customer_activity._count >= 500 THEN 'High' WHEN customer_activity._count >= 200 THEN 'Medium' ELSE 'Low' END", "alias": "activity_bucket"}]
  }
]
```

| activity_bucket | orders._count | orders.order_total_sum |
|-----------------|---------------|------------------------|
| High | 6207 | $36.76K |
| Low | 95K | $1.52M |
| Medium | 174K | $1.48M |

## 4. Chain three stages

A stage can read any earlier stage. Here the second stage joins the first to `customers`, and the third takes the
largest customer total.

```json
[
  {
    "name": "kpis",
    "population": "orders",
    "dimensions": ["orders.customer_id"],
    "metrics": ["sum(orders.order_total)"]
  },
  {
    "name": "tagged",
    "population": "customers",
    "extensions": [{
      "dataset": "customers",
      "relationships": [{"to": "kpis", "from_columns": ["id"], "to_columns": ["customer_id"]}]
    }],
    "dimensions": ["customers.name", "kpis.order_total_sum"]
  },
  {
    "population": "tagged",
    "metrics": ["max(tagged.kpis__order_total_sum)"]
  }
]
```

| tagged.kpis__order_total_sum_max |
|----------------------------------|
| $9319.34 |

## Next

- [Saved and multistage queries](../../concepts/saved-and-multistage-queries.md): save a query and reuse it by name.
- [Query extensions](../../concepts/queries.md#query-extensions): add metrics or relationships for one query.
- [Make it dynamic](../01_dynamic/dynamic.md): other ways a query shapes its own answer.
- [The companion notebook](multistage_queries_nb.ipynb) runs these steps in Python.
