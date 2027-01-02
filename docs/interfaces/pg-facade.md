# SQL API

The SQL API makes SLayer look like a Postgres database. A tool connects with its normal Postgres connector and sees
your datasets as tables. SLayer turns each statement into a query and runs it on your real database.

Use it to connect BI tools and SQL clients: Metabase, Superset, Tableau, Power BI, `psql` or a notebook driver. They
send [SLayer SQL](slayer-sql.md) and get rows back over the standard Postgres protocol. Agents do not need it: they
use [MCP](../getting-started/mcp.md).

!!! example "How it works"

    ```bash
    slayer pg-serve --demo
    psql "host=127.0.0.1 port=5145 dbname=jaffle_shop user=me"
    ```

    ```sql
    SELECT stores.name AS store, AGG(total_revenue) AS revenue
    FROM jaffle_shop.orders GROUP BY 1 ORDER BY 1;
    ```

    | store | revenue |
    |-------|---------|
    | Brooklyn | 1454657.9 |
    | Chicago | 149107.18 |
    | Philadelphia | 1303962.44 |
    | San Francisco | 121970.28 |

    `total_revenue` is a metric saved on the `orders` dataset. `stores.name` follows the relationship from orders to
    stores, so you write no join.

## How SLayer looks from a SQL tool

- **Schemas** are [semantic models](../concepts/semantic-models.md), such as `jaffle_shop`.
- **Tables** are [datasets](../concepts/datasets.md).
- **Columns** are the dataset's fields, then its metrics.
- **Measures** are the metric columns. `AGG(total_revenue)` computes one for each group.
- **Foreign keys** come from relationships, so BI tools offer the joins.

The server is read-only. A write or a `CREATE` is refused.

## Examples

Every example runs on the bundled demo, started with `slayer pg-serve --demo`.

### List the tables

```sql
SELECT table_schema, table_name FROM information_schema.tables ORDER BY 1, 2;
```

| table_schema | table_name |
|--------------|------------|
| jaffle_shop | customers |
| jaffle_shop | items |
| jaffle_shop | … |

### Describe a table

`DESCRIBE` lists the fields, then the measures, then the relationships.

```sql
DESCRIBE jaffle_shop.stores;
```

| column_name | data_type | comment |
|-------------|-----------|---------|
| id | STRING | |
| name | STRING | Store name. |
| opened_at | DATE | When the store opened. |
| tax_rate | FLOAT | Local sales-tax rate. |
| region_id | STRING | Region the store belongs to. |
| store_count | INTEGER MEASURE | Number of stores. |
| regions | MANY_TO_ONE RELATIONSHIP TO jaffle_shop.regions ON region_id = id | |

### Group and count

Measures and ordinary aggregates mix freely.

```sql
SELECT status, AGG(total_revenue) AS revenue, COUNT(*) AS orders
FROM jaffle_shop.orders GROUP BY status ORDER BY status;
```

| status | revenue | orders |
|--------|---------|--------|
| cancelled | 92078.95 | 8300 |
| completed | 2725433.72 | 247716 |
| refunded | 212185.13 | 19149 |

### Bind a parameter

`$1`, `$2` and so on stand for values the client sends separately. In `psql` 16 or later, `\bind` sends them.

```sql
SELECT status, AGG(order_count) AS orders FROM jaffle_shop.orders
WHERE ordered_at >= $1 GROUP BY status ORDER BY status \bind '2025-01-01' \g
```

### Set a default for the session

A BI tool cannot add `WITH (…)` to its statements. A session setting does the same job.

```sql
SET slayer.time_zone = 'Europe/Berlin';
```

## Connect a BI tool

Any tool with a Postgres connector works. This recipe runs Metabase in Docker against the demo.

```bash
slayer pg-serve --demo --host 0.0.0.0 --token pick-a-secret

docker run -d -p 3000:3000 --name metabase \
  --add-host=host.docker.internal:host-gateway \
  metabase/metabase
```

In Metabase, open **Admin → Databases → Add database → PostgreSQL**:

| Field | Value |
|-------|-------|
| Host | `host.docker.internal` |
| Port | `5145` |
| Database name | Any name, such as `jaffle_shop`. |
| Username | Any non-empty name. |
| Password | The `--token` value. |
| SSL | Off, unless the server has `--tls-cert`. |

A container cannot reach `127.0.0.1` on your machine. That is why the server binds `0.0.0.0` and so needs a token.

Tested with Metabase 0.62, Superset 6.1.0 and Tableau Server 2023.1.20.

## Reference

### `slayer pg-serve` flags

| Flag | What it does |
|------|--------------|
| `--host` | The address to listen on. Default `0.0.0.0`, or `127.0.0.1` with `--demo` and no token. |
| `--port` | The port. Default `5145`. |
| `--token` | The password clients must send. Default `$SLAYER_PG_TOKEN`. |
| `--tls-cert` | A TLS certificate, as a PEM file. Needs `--tls-key`. |
| `--tls-key` | The TLS private key, as a PEM file. Needs `--tls-cert`. |
| `--demo` | Loads the bundled Jaffle Shop demo before starting. |
| `--storage` | Where datasets are stored. Default `$SLAYER_STORAGE`. |
| `--debug` | Shows the full traceback when the command fails. |

The SQL API comes with the base install. It needs no extra.

### Connection settings

| Setting | Value |
|---------|-------|
| Host, port | Where `pg-serve` listens. Default port `5145`. |
| Database | Any name. It is what `current_database()` returns. It does not limit which datasets you can read. |
| User | Any name. |
| Password | The token, when the server has one. Otherwise none. |
| SSL | Available when the server has a certificate. |

### Authentication and TLS

| Server setup | What clients need |
|--------------|-------------------|
| No token, loopback address | Nothing. Only local clients can connect. |
| No token, other address | The server refuses to start. |
| A token | The token as the password. |
| `--tls-cert` and `--tls-key` | A client can ask for TLS, such as `sslmode=require`. TLS 1.2 or later. |

### Statements

A statement is SLayer SQL, unless the server answers it itself. It answers these:

| Statement | What happens |
|-----------|--------------|
| `SELECT 1`, `version()`, `current_schema()`, `SHOW …`, `current_setting(…)`, `set_config(…)` | Answered as a Postgres server would. |
| A query over `pg_catalog` or `information_schema` only | Answered from the catalog. |
| `BEGIN`, `START TRANSACTION`, `COMMIT`, `ROLLBACK` | Accepted. |
| `SET`, `RESET`, `USE` | Accepted and ignored, except for `slayer.` settings. |
| A write or DDL | Refused as read-only, SQLSTATE `25006`. |

Every other statement runs as [SLayer SQL](slayer-sql.md). Joins, subqueries, CTEs, set operators, grouping sets and
SLayer SQL's own extensions all work. A message with several statements runs them one by one.

A refused statement that can mean only one thing runs as its fix, and each fix made arrives as a NOTICE with SQLSTATE
`01P01`.

A table name can be `<model>.<dataset>`, or a bare `<dataset>` when only one dataset has that name. One statement
reads datasets from one datasource.

### Parameters

| Rule | Detail |
|------|--------|
| Placeholders | `$1`, `$2` and so on, wherever a literal can go, `LIMIT` and `OFFSET` included. |
| Value types | Boolean, integer, numeric, float, text, date, time, timestamp, timestamp with time zone, and NULL. Other types are refused. |
| Type of an undeclared parameter | The type of what it is compared with, such as integer in `id = $1`. Otherwise text. |
| Safety | A value is always a literal. It never changes the statement. |
| Text | A `$1` inside a string or a comment is text, not a placeholder. |

### Conformance

A [conformance](slayer-sql.md#conformances) sets which SQL rules a statement follows:
`slayer`, the default, or `ossie`.

| How | Example |
|-----|---------|
| For the session | `SET slayer.conformance = 'ossie';` |
| At connect time | `options=-c slayer.conformance=ossie` |
| Read it | `SHOW slayer.conformance;` |
| Back to the start value | `RESET slayer.conformance;` |

Any other value is refused with SQLSTATE `22023`.

### Session settings

A session setting is a default for every statement on the connection. Set it with `SET`, or at connect time with
`options=-c slayer.time_zone=UTC`.

| Setting | What it sets |
|---------|--------------|
| `slayer.time_zone` | The time zone for dates and times. |
| `slayer.main_time_dimension` | The time dimension that `change` and similar functions follow. |
| `slayer.whole_periods_only` | Leaves out the current, unfinished period. |
| `slayer.distinct_dimension_values` | `off` returns every row instead of distinct values. |
| `slayer.to_many_handling` | `associate` or `error`. |
| `slayer.variables` | Values for `{variables}`, written as the body of `variables = (…)`, such as `'d = 10'`. |
| `slayer.population_inferred` | The statement setting of the same name. |
| `slayer.native_names` | Deprecated, with no effect, until 3.0. A statement run while it is on carries a warning. |

A flag takes `on`, `off`, `true`, `false`, `yes`, `no`, `1` or `0`. The statement's own `WITH (…)` wins over `SET`,
and `SET` wins over the connect-time value. `RESET ALL` and `DISCARD ALL` clear them all.

### Discovery

`information_schema` and `pg_catalog` describe the same tables a statement can read.

| SLayer | In the catalog |
|--------|----------------|
| Semantic model | A schema. A dataset outside any named model is in a schema named after its datasource. |
| Dataset | A table. |
| Field | A column. Its `column_kind` is `FIELD`. |
| Metric | A column after the fields. Its `data_type` ends in ` MEASURE` and its `column_kind` is `MEASURE`. |
| Relationship | A row in `information_schema.table_constraints` with `constraint_type = 'RELATIONSHIP'`. |
| Primary key | `<dataset>_pkey`, when the dataset has a `primary_key`. |
| Foreign key | `<relationship>_fkey`, when a relationship joins to a primary key. Not for many-to-many. |
| Description | A comment: `obj_description`, `col_description`, and the `description` column. |
| Label | The `label` column of `information_schema.columns`. |

Only `data_type` in `information_schema.columns` carries the ` MEASURE` marker. Other views give the plain type, so a
tool that knows nothing of measures still reads them as columns.

```sql
SELECT column_name, data_type, column_kind FROM information_schema.columns
WHERE table_name = 'orders' AND column_kind = 'MEASURE';
```

| column_name | data_type | column_kind |
|-------------|-----------|-------------|
| total_revenue | float8 MEASURE | MEASURE |
| order_count | int8 MEASURE | MEASURE |
| … | | |

`pg_catalog` has the tables and columns of Postgres 14. Hidden datasets and fields are not listed, but you can still
query them by name. A [model-scoped metric](../concepts/semantic-models.md#model-scoped-metrics) is not a column.

### Types

A tool gets each column's type before the statement runs.

| SLayer type | Postgres type |
|-------------|---------------|
| `Integer` | `int8` |
| `Decimal` | `numeric`, with every digit |
| `Float` | `float8` |
| `String` | `text` |
| `Boolean` | `bool` |
| `Date` | `date` |
| `Time` | `time` |
| `DateTime`, `DateTimeTz` | `timestamp` |
| `Array`, JSON, `Opaque` | `text` |

A list comes back as its JSON text, and a UUID as its string.

### Errors

A failed statement returns a Postgres error with a SQLSTATE code.

| Failure | SQLSTATE |
|---------|----------|
| Syntax error | `42601` |
| Unknown table, ambiguous table | `42P01`, `42P09` |
| Unknown column, ambiguous column | `42703`, `42702` |
| Set operation with mismatched columns | `42804` |
| Scalar subquery with more than one row | `21000` |
| A write or DDL | `25006` |
| Bad setting or conformance value | `22023` |
| Something SLayer SQL does not support yet | `0A000` |
| Any other refusal | `42000` |
| An error from your database | The database's SQLSTATE, else `XX000`. |

## Worth knowing

- **The database name does not pick a datasource.** Any name works. A statement can read any dataset in the store.
- **`SELECT *` returns the measures too.** The fields become the groups, so rows with the same field values become
  one row.
- **TLS is offered, not required.** With a certificate, a client can still connect without TLS.
- **A token is a password sent as plain text.** Pair it with TLS or keep the server on a trusted network.
- **`public` still works as a schema name.** It is not listed, but stored BI queries that use it keep running. So does
  a datasource's `postgres_schema`. See [Upgrading the SQL interfaces](../upgrading/sql-interfaces.md).

## See also

- [SLayer SQL](slayer-sql.md): the statements you can send.
- [Flight SQL](flight-sql.md): the same statements over Arrow Flight SQL.
- [Ossie compliance](ossie-compliance.md): what the `ossie` conformance changes.
