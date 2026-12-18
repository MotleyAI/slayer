# Ingestion: from database to datasets

In this tutorial you turn a database's tables into datasets with one command. Then you look at what it wrote and
query across three tables. [Auto-Ingestion](../../concepts/ingestion.md) explains what ingestion writes and why.

## 1. Ingest the demo database

This command builds the demo database, connects it as the datasource `jaffle_shop`, and ingests it.

```bash
slayer datasources create demo --ingest
```

You see one line per table:

```text
Created datasource 'jaffle_shop' (duckdb).
Created: customers (2 fields)
Created: items (3 fields)
Created: loyalty_accounts (5 fields)
Created: orders (9 fields)
...
```

For your own database, pass its connection URL instead of `demo`. The demo also adds metrics and descriptions, which
ingestion leaves to you.

## 2. Look at a dataset

Each foreign key became a relationship. `items` holds keys to `orders` and `products`.

```bash
slayer datasets show items
```

Part of the output:

```yaml
name: items
sql_table: items
fields:
- name: id
  datatype: String
  primary_key: true
- name: order_id
  datatype: String
- name: sku
  datatype: String
relationships:
- to: orders
  from_columns:
  - order_id
  to_columns:
  - id
  cardinality: many_to_one
- to: products
  from_columns:
  - sku
  to_columns:
  - sku
  cardinality: many_to_one
```

## 3. Query across three tables

`items` has no key to `customers`, but `orders` has. The name `orders.customers.name` follows both relationships.
Run it with `slayer query '<query>'`, or ask your agent to send it through the MCP `query` tool.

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

## 4. Run it again

Run ingestion again whenever the database changes. It adds new tables and columns, and keeps your edits.

```bash
slayer ingest --datasource jaffle_shop
```

Nothing changed in the demo database, so the command prints nothing.

## Next

- [Auto-Ingestion](../../concepts/ingestion.md): what ingestion writes, how to choose tables and schemas, and
  how to ingest each time the server starts.
- [Datasets](../../concepts/datasets.md): add the metrics and descriptions your agent needs.
- [Relationships](../05_relationships/relationships.md): more ways to follow relationships in a query.
- [The companion notebook](auto_ingest_nb.ipynb) runs these steps in Python.
