# CLI

The `slayer` command runs a query from your terminal. Use it to check what your agent gets, and to manage datasets and
datasources.

It runs the same query as your agent and returns the same rows.

## 1. Set it up

Install SLayer as in the [Quickstart](index.md#1-install-slayer). Then create the demo database:

```bash
slayer datasources create demo --ingest
```

This builds the database and prints one line for each dataset. Skip it if you ran the Quickstart: the demo exists
already.

## 2. Send the query

```bash
slayer query '{"metrics": ["orders.total_revenue"], "dimensions": ["stores.name"]}'
```

## 3. See the rows

```text
stores.name | orders.total_revenue
----------- | --------------------
Brooklyn | $1.45M
Chicago | $149.11K
Philadelphia | $1.30M
San Francisco | $121.97K

4 row(s)
```

Add `--dry-run` to see the SQL that SLayer writes, without running it:

```sql
SELECT
  stores.name AS "stores.name",
  CAST(SUM(orders.order_total) AS DOUBLE) AS "orders.total_revenue"
FROM orders AS orders
LEFT JOIN stores AS stores
  ON orders.store_id = stores.id
GROUP BY
  stores.name
ORDER BY
  "stores.name" ASC
```

## Other commands

| Task | Command |
|------|---------|
| Get the rows as JSON | `slayer query '<query>' --format json` |
| Run a query from a file | `slayer query @query.json` |
| List the datasets | `slayer datasets list` |
| Show one dataset | `slayer datasets show orders` |
| Find a field or metric | `slayer search --question "revenue"` |
| Connect a database | `slayer datasources create '<url>' --ingest` |

The [CLI reference](../reference/cli.md) lists every command and flag.
