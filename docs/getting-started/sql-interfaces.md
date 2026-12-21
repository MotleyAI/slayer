# SQL interfaces

BI tools and SQL clients query SLayer with SQL. They read the same datasets as your agent and get the same rows.

SLayer speaks two protocols:

| You have | Use | Start it with |
|----------|-----|---------------|
| A BI tool or a Postgres client, such as Metabase, Tableau or `psql` | [SQL API](../interfaces/pg-facade.md) | `slayer pg-serve` |
| An Arrow client, such as ADBC or the Flight SQL JDBC driver | [Flight SQL](../interfaces/flight-sql.md) | `slayer flight-serve` |

## 1. Start the server

Install SLayer as in the [Quickstart](index.md#1-install-slayer). Then start the SQL API with the demo database:

```bash
slayer pg-serve --demo
```

It listens on port 5145, as a Postgres server would.

## 2. Send the query

```bash
psql "host=127.0.0.1 port=5145 dbname=jaffle_shop user=me" -c "
  SELECT stores.name, AGG(total_revenue) AS revenue
  FROM jaffle_shop.orders
  GROUP BY stores.name
  ORDER BY stores.name"
```

Each dataset is a table, such as `jaffle_shop.orders`. A saved metric is a column that you read with `AGG(...)`.
You write no join: `stores.name` follows the relationship from `orders`.

## 3. See the rows

```text
     name      |  revenue
---------------+------------
 Brooklyn      |  1454657.9
 Chicago       |  149107.18
 Philadelphia  | 1303962.44
 San Francisco |  121970.28
(4 rows)
```

## Flight SQL

Flight SQL runs the same statement and returns Arrow data. Install the extra and start the server:

```bash
pip install 'motley-slayer[flight]' adbc-driver-flightsql adbc-driver-manager
slayer flight-serve --demo
```

Then query it on port 5144:

```python
import adbc_driver_flightsql.dbapi as flightsql

with flightsql.connect("grpc://127.0.0.1:5144") as conn, conn.cursor() as cur:
    cur.execute("SELECT stores.name, AGG(total_revenue) AS revenue "
                "FROM jaffle_shop.orders "
                "GROUP BY stores.name ORDER BY stores.name")
    for row in cur.fetchall():
        print(row)
```

```text
('Brooklyn', 1454657.9)
('Chicago', 149107.18)
('Philadelphia', 1303962.44)
('San Francisco', 121970.28)
```

## More

- **[SQL API](../interfaces/pg-facade.md)**: BI tool setup, passwords and data types.
- **[Flight SQL](../interfaces/flight-sql.md)**: drivers, tokens and data types.
- **[SLayer SQL](../interfaces/slayer-sql.md)**: the SQL that both accept. MCP, REST, the CLI and Python take it too.
