# Relationships

In this tutorial you follow relationships from one dataset to the next: one step, two steps, and two relationships to
the same table. At the end you also use a relationship inside a dataset field.
[Cross-dataset queries](../../concepts/cross-dataset-queries.md) explains how SLayer joins.

You need the demo: run `slayer datasources create demo --ingest`. Run each query with `slayer query '<query>'`, or
ask your agent to send it through the MCP `query` tool.

## 1. Group by a related dataset

`orders` has a relationship to `customers`. Name a customer field, and SLayer adds the join.

```json
{
  "population": "orders",
  "metrics": ["count(orders.*)", "sum(orders.order_total)"],
  "dimensions": ["customers.name"],
  "order": [{"field": "orders.order_total_sum", "direction": "desc"}],
  "limit": 3
}
```

| customers.name | orders._count | orders.order_total_sum |
|----------------|---------------|------------------------|
| Theodore Anderson | 99 | $9319.34 |
| Rhonda Gomez | 100 | $9303.37 |
| Joshua Wells | 98 | $9087.15 |

## 2. Go two steps

`items` joins `orders`, which joins `customers`. Write the path from `orders`, one dot per step.

```json
{
  "population": "items",
  "metrics": ["count(items.*)"],
  "dimensions": ["orders.customers.name"],
  "order": [{"field": "items._count", "direction": "desc"}],
  "limit": 3
}
```

| orders.customers.name | items._count |
|-----------------------|--------------|
| Rhonda Gomez | 1000 |
| Theodore Anderson | 990 |
| Joshua Wells | 980 |

## 3. Use two relationships to the same table

`loyalty_accounts` joins `customers` twice: as `customer`, the account holder, and as `referrer`. Name each path, and
each gets its own join.

```json
{
  "population": "loyalty_accounts",
  "metrics": ["count(loyalty_accounts.*)"],
  "dimensions": ["loyalty_accounts.customer.name", "loyalty_accounts.referrer.name"],
  "filters": ["loyalty_accounts.referrer.name IS NOT NULL"],
  "limit": 3
}
```

| loyalty_accounts.customer.name | loyalty_accounts.referrer.name | loyalty_accounts._count |
|--------------------------------|--------------------------------|-------------------------|
| Aaron Smith | Ann Miranda | 1 |
| Adrian Tanner | Steven Lewis | 1 |
| Amanda Diaz | Jennifer Cunningham | 1 |

## 4. Use a relationship in a dataset field

A field's expression takes the same dotted names. This dataset gives each order its customer's name.

```yaml
name: named_orders
data_source: jaffle_shop
sql_table: orders
fields:
  - {name: id, primary_key: true}
  - {name: customer_id}
  - {name: order_total, datatype: Decimal}
  - {name: customer_name, expression: "customers.name"}
relationships:
  - {to: customers, from_columns: [customer_id], to_columns: [id], cardinality: many_to_one}
```

Save it as `named_orders.yaml` and run `slayer datasets create named_orders.yaml`. Then group by the new field:

<!-- doc-check: needs-setup -->
```json
{
  "dimensions": ["named_orders.customer_name"],
  "metrics": ["sum(named_orders.order_total)"],
  "order": [{"field": "named_orders.order_total_sum", "direction": "desc"}],
  "limit": 3
}
```

| named_orders.customer_name | named_orders.order_total_sum |
|----------------------------|------------------------------|
| Theodore Anderson | 9319.34 |
| Rhonda Gomez | 9303.37 |
| Joshua Wells | 9087.15 |

## Next

- [Joined metrics](../05_joined_metrics/joined_metrics.md): add up a related dataset without double counting.
- [Multistage queries](../06_multistage_queries/multistage_queries.md): add a relationship for one query only.
- [Datasets](../../concepts/datasets.md#relationships): every key of a relationship.
- [Cross-dataset queries](../../concepts/cross-dataset-queries.md): how SLayer picks the joins.
- [The companion notebook](relationships_nb.ipynb) runs these steps in Python.
