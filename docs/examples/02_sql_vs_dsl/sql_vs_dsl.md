# SQL or SLayer expressions?

In this tutorial you filter orders by weekday twice: in a query with SLayer's own functions, and in a dataset with
your database's SQL. At the end you know where each kind goes.

A query uses SLayer's functions, which work on every database. A dataset can also use your database's own SQL.
[SQL and query expressions](../../concepts/references.md#where-each-kind-is-written) has the full table.

You need the demo: run `slayer datasources create demo --ingest`. Run each query with `slayer query '<query>'`, or
ask your agent to send it through the MCP `query` tool.

## 1. Filter by a field name

A query names fields, never columns. `stores.name` is a field of the related `stores` dataset.

```json
{
  "population": "orders",
  "metrics": ["count(orders.*)", "sum(orders.order_total)"],
  "dimensions": ["stores.name"],
  "filters": ["stores.name in ('Brooklyn', 'Philadelphia')"]
}
```

| stores.name | orders._count | orders.order_total_sum |
|-------------|---------------|------------------------|
| Brooklyn | 133K | $1.45M |
| Philadelphia | 118K | $1.30M |

## 2. Call a SLayer function

`day_of_week` works on every database. Monday is 1 and Sunday is 7, so this keeps weekend orders.

```json
{
  "population": "orders",
  "metrics": ["count(orders.*)", "sum(orders.order_total)"],
  "dimensions": ["stores.name"],
  "filters": ["day_of_week(orders.ordered_at) IN (6, 7)"]
}
```

| stores.name | orders._count | orders.order_total_sum |
|-------------|---------------|------------------------|
| Brooklyn | 47K | $445.16K |
| Chicago | 4649 | $42.04K |
| Philadelphia | 42K | $396.50K |
| San Francisco | 3795 | $35.73K |

## 3. Use a transform

Transforms such as `change` work in queries only. `change` subtracts the previous month.

```json
{
  "population": "orders",
  "metrics": [
    {"metric": "sum(orders.order_total)", "alias": "revenue"},
    {"metric": "change(revenue)", "alias": "change"}
  ],
  "time_dimensions": [{"field": "orders.ordered_at", "granularity": "month", "date_range": "last 3 months"}]
}
```

| orders.ordered_at | revenue | change |
|-------------------|---------|--------|
| 2026-09-01 | $237.81K | 27.6K |
| 2026-10-01 | $204.49K | -33.3K |
| 2026-11-01 | $207.83K | 3338 |

## 4. Use your database's SQL in a dataset

`dayname` is a DuckDB function. A dataset's `filters` take it as written, and a field takes it in an entry for DuckDB.

```yaml
name: weekend_orders
data_source: jaffle_shop
sql_table: orders
fields:
  - {name: id, primary_key: true}
  - {name: order_total, datatype: Decimal}
  - name: weekday
    expression:
      nonportable_dialects:
        - {dialect: DUCKDB, expression: "dayname(ordered_at)"}
filters:
  - "dayname(ordered_at) IN ('Saturday', 'Sunday')"
```

Save it as `weekend_orders.yaml` and run `slayer datasets create weekend_orders.yaml`. Then query it by name:

<!-- doc-check: needs-setup -->
```json
{
  "dimensions": ["weekend_orders.weekday"],
  "metrics": ["count(weekend_orders.*)", "sum(weekend_orders.order_total)"]
}
```

| weekend_orders.weekday | weekend_orders._count | weekend_orders.order_total_sum |
|------------------------|-----------------------|--------------------------------|
| Saturday | 49K | 459559.01 |
| Sunday | 49K | 459858.48 |

## Next

- [SQL and query expressions](../../concepts/references.md): every function, and where each kind of expression goes.
- [Query-backed datasets](../../concepts/datasets.md#query-backed-datasets): save a query that uses a transform as a
  dataset.
- [The companion notebook](sql_vs_dsl_nb.ipynb) runs these steps in Python.
