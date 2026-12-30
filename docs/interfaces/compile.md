# Compile offline

`slayer compile` turns an [Ossie](https://github.com/apache/ossie) model and an Ossie or SLayer query into SQL. It
needs no store, no stored datasource and no database connection. It runs straight from PyPI with `uvx`, with nothing
except `uv` installed first, for example

<!-- compile-check: no-output -->
```bash
uvx --from motley-slayer slayer compile --model shop.ossie.yaml --dialect postgres \
  --json '{"dimensions": ["customers.region"], "metrics": ["orders.revenue"]}'
```

for a Layer 3 query (use `--sql` instead of `--json` for Layer 2 queries).

Add `--conformance ossie` to follow strict Ossie semantics rather than the richer SLayer semantics. SLayer's default
answers every valid Ossie query with the same rows, with [one exception](ossie-layer-3.md#worth-knowing). Many SLayer
queries are not yet valid in Ossie.

You use it to see the SQL for any Layer 2 or Layer 3 query, for any
[Tier-1 database](../database-support.md#supported-databases), before you connect one. You get the SQL that
[`slayer query --dry-run`](../reference/cli.md#slayer-query) prints for the same query.

## The parts

- **Models**: one or more Ossie semantic-model documents, in YAML or JSON.
- **A query**: a JSON query with `--json`, or a [SLayer SQL](slayer-sql.md) statement with `--sql`.
- **A target**: a database type with `--dialect`, or a datasource document with `--datasource`.
- **Strict mode**: `--conformance ossie` accepts only a valid Ossie query, with Ossie's error codes. The query reads
  one model.

## Examples

The commands after the first one show `slayer compile` alone. Put `uvx --from motley-slayer` in front of it, or
install SLayer first. A [notebook](https://github.com/MotleyAI/slayer/blob/main/docs/interfaces/compile_nb.ipynb) runs
these examples.

Save a model as `shop.ossie.yaml`:

```yaml title="shop.ossie.yaml"
version: 0.3.0.dev0
name: shop
datasets:
  - name: customers
    source: shop.customers
    primary_key: [customer_id]
    fields:
      - name: customer_id
        datatype: Integer
        expression: {sql: customer_id}
      - name: region
        datatype: String
        expression: {sql: region}
  - name: orders
    source: shop.orders
    primary_key: [order_id]
    fields:
      - name: order_id
        datatype: Integer
        expression: {sql: order_id}
      - name: customer_id
        datatype: Integer
        expression: {sql: customer_id}
      - name: ordered_at
        datatype: DateTime
        expression: {sql: ordered_at}
      - name: amount
        datatype: Decimal
        expression: {sql: amount}
    metrics:
      - name: revenue
        datatype: Decimal
        expression: {sql: SUM(amount)}
relationships:
  - name: orders_to_customers
    from: orders
    to: customers
    from_columns: [customer_id]
    to_columns: [customer_id]
```

### Compile a query for PostgreSQL

```bash
uvx --from motley-slayer slayer compile --model shop.ossie.yaml --dialect postgres --conformance ossie \
  --json '{"dimensions": ["customers.region"], "metrics": ["orders.revenue"]}'
```

It prints the SQL:

```sql
SELECT
  orders_to_customers.region AS "ossie_column_1",
  SUM(orders.amount) AS "ossie_column_2"
FROM shop.orders AS orders
LEFT JOIN (
  SELECT DISTINCT
    orders_to_customers.customer_id AS customer_id,
    orders_to_customers.region AS region
  FROM shop.customers AS orders_to_customers
) AS orders_to_customers
  ON orders.customer_id = orders_to_customers.customer_id
GROUP BY
  orders_to_customers.region
ORDER BY
  "ossie_column_1" ASC
```

### One query, every database

Revenue by region and month, as PostgreSQL SQL:

```bash
slayer compile --model shop.ossie.yaml --dialect postgres --json '{
  "dimensions": ["customers.region"],
  "metrics": ["orders.revenue"],
  "time_dimensions": [{"field": "orders.ordered_at", "granularity": "month"}]
}'
```

```sql
SELECT
  orders_to_customers.region AS "customers.region",
  DATE_TRUNC('MONTH', CAST(orders.ordered_at AS TIMESTAMP)) AS "orders.ordered_at",
  SUM(orders.amount) AS "orders.revenue"
FROM shop.orders AS orders
LEFT JOIN (
  SELECT DISTINCT
    orders_to_customers.customer_id AS customer_id,
    orders_to_customers.region AS region
  FROM shop.customers AS orders_to_customers
) AS orders_to_customers
  ON orders.customer_id = orders_to_customers.customer_id
GROUP BY
  orders_to_customers.region,
  DATE_TRUNC('MONTH', CAST(orders.ordered_at AS TIMESTAMP))
ORDER BY
  "customers.region" ASC,
  "orders.ordered_at" ASC
```

Change `--dialect`, and each database truncates `ordered_at` to the month in its own way:

| Database | Month | Column name |
|----------|-------|-------------|
| PostgreSQL | `DATE_TRUNC('MONTH', CAST(orders.ordered_at AS TIMESTAMP))` | `orders.ordered_at` |
| BigQuery | `DATE_TRUNC(orders.ordered_at, MONTH)` | `orders___ordered_at` |
| Snowflake | `DATE_TRUNC('MONTH', CAST(orders.ordered_at AS TIMESTAMPNTZ))` | `orders.ordered_at` |
| SQL Server | `DATETRUNC(month, orders.ordered_at)` | `orders___ordered_at` |
| ClickHouse | `toDateTime64(dateTrunc('MONTH', toDateTime64(orders.ordered_at, 6)), 6)` | `orders.ordered_at` |
| Oracle | `CAST(TRUNC(orders.ordered_at, 'MM') AS TIMESTAMP)` | `orders.ordered_at` |

### A SQL-style query

An Ossie Layer 2 statement, as DuckDB SQL:

```bash
slayer compile --model shop.ossie.yaml --dialect duckdb \
  --sql 'SELECT customer_id, AGG(revenue) AS revenue FROM shop.orders GROUP BY customer_id'
```

```sql
SELECT
  orders.customer_id AS "orders.customer_id",
  SUM(orders.amount) AS "revenue"
FROM shop.orders AS orders
GROUP BY
  orders.customer_id
ORDER BY
  "orders.customer_id" ASC
```

### Running in strict Ossie mode

Under `--conformance ossie`, a query that is not a valid Ossie query fails with Ossie's code:

```bash
slayer compile --model shop.ossie.yaml --dialect duckdb --conformance ossie --json '{"dimensions": ["customers.country"]}'
```

```text
OssieQueryError: E_NAME_NOT_FOUND: 'customers.country' names no field or metric of the model 'shop' suggestion: reference a field or metric as dataset.name, or a model-scoped metric by its bare name
```

### A datasource document

`--datasource` takes a SLayer datasource definition as you would store it in yaml. Its `type` is the database. Its
`time_zone` and `granularities` change the SQL, and its connection details are never read without `--connect`.

Here the warehouse stores timestamps in UTC. The password is never looked up unless you add `--connect` (see below):

```yaml title="warehouse.yaml"
type: snowflake
host: acme-xy12345
database: ANALYTICS
username: analyst
password: ${SNOWFLAKE_PASSWORD}
time_zone: UTC
```

Revenue by month, on New York's clock:

```bash
slayer compile --model shop.ossie.yaml --datasource warehouse.yaml --json '{
  "metrics": ["orders.revenue"],
  "time_dimensions": [{"field": "orders.ordered_at", "granularity": "month"}],
  "time_zone": "America/New_York"
}'
```

```sql
SELECT
  DATE_TRUNC(
    'MONTH',
    CAST(CONVERT_TIMEZONE('UTC', 'America/New_York', orders.ordered_at) AS TIMESTAMPNTZ)
  ) AS "orders.ordered_at",
  SUM(orders.amount) AS "orders.revenue"
FROM shop.orders AS orders
GROUP BY
  DATE_TRUNC(
    'MONTH',
    CAST(CONVERT_TIMEZONE('UTC', 'America/New_York', orders.ordered_at) AS TIMESTAMPNTZ)
  )
ORDER BY
  "orders.ordered_at" ASC
```

With `--dialect snowflake` instead, SLayer does not know the stored zone. It reads `ordered_at` as stored and warns
that nothing was converted.

A [custom granularity](../concepts/time.md#add-your-own-granularity), such as a fiscal year, works the same way. Add
it to the datasource's `granularities`, and a query can group by it.

### Getting metadata from your database

Add `--connect` to get the SQL your own server will run. `slayer compile` then reads the server's version and the
types of fields without a `datatype`. It never runs your query.

<!-- compile-check: no-output -->
```bash
uvx --from 'motley-slayer[snowflake]' slayer compile --model shop.ossie.yaml --datasource warehouse.yaml --connect \
  --json '{"metrics": ["orders.revenue"], "dimensions": ["customers.region"]}'
```

Use it when the offline SQL is refused or warns. A time of day on ClickHouse needs the server's version, and an
untyped field needs its type.

`--connect` needs the database's driver. Run it with the extra that installs it:

| Database | Command |
|----------|---------|
| SQLite, DuckDB | `uvx --from motley-slayer slayer compile …` |
| PostgreSQL, MotherDuck | `uvx --from 'motley-slayer[postgres]' slayer compile …` |
| MySQL, MariaDB | `uvx --from 'motley-slayer[mysql]' slayer compile …` |
| ClickHouse | `uvx --from 'motley-slayer[clickhouse]' slayer compile …` |
| SQL Server | `uvx --from 'motley-slayer[sqlserver]' slayer compile …` |
| Trino | `uvx --from 'motley-slayer[trino]' slayer compile …` |
| Presto | `uvx --from 'motley-slayer[presto]' slayer compile …` |
| Snowflake | `uvx --from 'motley-slayer[snowflake]' slayer compile …` |
| BigQuery | `uvx --from 'motley-slayer[bigquery]' slayer compile …` |
| Spark | `uvx --from 'motley-slayer[spark]' slayer compile …` |
| Oracle | `uvx --from 'motley-slayer[oracle]' slayer compile …` |
| Redshift | `uvx --from 'motley-slayer[redshift]' slayer compile …` |

## Reference

### Options

| Option | What it does |
|--------|--------------|
| `--model FILE` | An Ossie model. For a model split across files, give its main file. Repeat it for several. `-` reads standard input, which may hold several documents split by `---`. |
| `--dialect TYPE` | The database to compile for, by its type or an alias. |
| `--datasource FILE` | A datasource document. Its type is the database, and its SQL settings apply. |
| `--json QUERY` | A JSON query: its text, `@file`, or `-` for standard input. |
| `--sql STATEMENT` | A SLayer SQL statement: its text, `@file`, or `-` for standard input. |
| `--conformance` | `slayer` (the default) or `ossie`. |
| `--connect` | With `--datasource`: compile for your server. It reads the server's version and the types of fields without a `datatype`. Needs the database's driver. |
| `--parameters` | With `--sql`: the values of its `$1`, `$2`, … placeholders. |
| `--result-binding` | With `--json` under `ossie`: `json` (the default) or `sql`. |
| `--variables`, `--variables-json` | Runtime variables, as on `slayer query`. |

Give one target and one query. Only one option may read standard input.

### Databases

`--dialect` takes `sqlite`, `duckdb`, `postgres` (or `postgresql`), `mysql`, `mariadb`, `clickhouse`, `mssql` (or
`sqlserver`, `tsql`), `trino`, `presto`, `snowflake`, `bigquery`, `motherduck`, `spark`, `oracle` and `redshift`. A
`--datasource` document has one of the same types.

### Output

The SQL goes to standard output, alone. Warnings go to standard error, each on a line that starts `warning: `. A
refused query prints one line on standard error and exits with status 1. A wrong option exits with status 2.

## Worth knowing

- **The server is not touched unless you add --connect.** The command writes nothing to your storage. Without
  `--connect`, it opens no network connection and reads no credentials. Where a database's SQL depends on its version,
  you get the SQL for an unknown version. A time of day on ClickHouse is refused for that reason. Use `--datasource`
  with `--connect` to compile for your server.
- **A field without a `datatype` in the yaml has an unknown type.** You get a warning naming each such field the query
  reads. A connected run may type them and print different SQL.
- **The SQL's column names are SLayer's own.** By default they are the quoted names, such as `"customers.region"`,
  with `___` for the dot on BigQuery and SQL Server. Strict mode numbers them: `ossie_column_1`, … When SLayer runs the
  query, the results get the right names.
- **MotherDuck compiles as DuckDB.** Presto and Trino are separate databases.
