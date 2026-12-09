# SQL interfaces

SLayer serves [SLayer SQL](../interfaces/slayer-sql.md) over two wire protocols, so tools that speak SQL can query your
datasets without an SDK. Both run the same statements against the same catalog and are read-only.

| I want to... | Use | Start it with |
|---|---|---|
| Connect a BI tool or any Postgres client (`psql`, `psycopg`, Metabase, Superset, Tableau) | [SQL API](../interfaces/pg-facade.md) | `slayer pg-serve` (port 5145) |
| Read results as Arrow record batches (ADBC, Arrow Flight SQL JDBC, `pyarrow`) | [Flight SQL](../interfaces/flight-sql.md) | `slayer flight-serve` (port 5144) |

The examples below were run against the bundled demo; the output shown is what they printed.

## SQL API (Postgres wire)

```bash
slayer pg-serve --demo
```

In another terminal:

```bash
psql "host=127.0.0.1 port=5145 dbname=jaffle_shop user=me" \
  -c "SELECT status, AGG(total_revenue) AS revenue FROM jaffle_shop.orders GROUP BY status ORDER BY status"
```

```text
  status   |  revenue
-----------+------------
 cancelled |   92078.95
 completed | 2725433.72
 refunded  |  212185.13
(3 rows)
```

## Flight SQL

```bash
pip install 'motley-slayer[flight]' adbc-driver-flightsql adbc-driver-manager
slayer flight-serve --demo
```

In another terminal:

```python
import adbc_driver_flightsql.dbapi as flightsql

with flightsql.connect("grpc://127.0.0.1:5144") as conn, conn.cursor() as cur:
    cur.execute("SELECT status, AGG(total_revenue) AS revenue FROM jaffle_shop.orders "
                "GROUP BY status ORDER BY status")
    print(cur.fetchall())
```

```text
[('cancelled', 92078.95), ('completed', 2725433.72), ('refunded', 212185.13)]
```

## What to know

- A semantic model is a schema and each of its datasets a table: `jaffle_shop.orders`.
- A dataset metric is a **measure** column. Evaluate it with `AGG(<measure>)`; `DESCRIBE <relation>` lists a
  relation's fields, measures and relationships.
- Bind values with `$1` (SQL API) or `?` (Flight SQL); a bound value is always a literal, never statement text.

Next: the [SQL API](../interfaces/pg-facade.md) and [Flight SQL](../interfaces/flight-sql.md) pages cover
authentication, parameters, discovery, type mapping and errors.
