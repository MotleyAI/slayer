# Compile offline

`slayer compile` turns an Ossie model and one query into SQL. It needs no store, no datasource and no database. It
runs straight from PyPI with `uvx`, with nothing installed first.

You use it to see the SQL a query becomes, for any Tier-1 database, before you connect one. You get the SQL that
[`slayer query --dry-run`](../reference/cli.md#slayer-query) prints for the same query.

!!! example "How it works"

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

    Compile a query for PostgreSQL:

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

## The parts

- **Models**: one or more Ossie semantic-model documents, in YAML or JSON.
- **A query**: a JSON query with `--json`, or a [SLayer SQL](slayer-sql.md) statement with `--sql`.
- **A target**: a database type with `--dialect`, or a datasource document with `--datasource`.
- **Strict mode**: `--conformance ossie` accepts only a standard Ossie query, with Ossie's error codes.

## Examples

### Another database

The same query as BigQuery SQL:

```bash
slayer compile --model shop.ossie.yaml --dialect bigquery --conformance ossie \
  --json '{"dimensions": ["customers.region"], "metrics": ["orders.revenue"]}'
```

```sql
SELECT
  orders_to_customers.region AS `ossie_column_1`,
  SUM(orders.amount) AS `ossie_column_2`
FROM shop.orders AS orders
LEFT JOIN (
  SELECT DISTINCT
    orders_to_customers.customer_id AS customer_id,
    orders_to_customers.region AS region
  FROM shop.customers AS orders_to_customers
) AS orders_to_customers
  ON orders.customer_id = orders_to_customers.customer_id
GROUP BY
  `ossie_column_1`
ORDER BY
  `ossie_column_1` ASC NULLS LAST
```

### A SQL statement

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

### A datasource document

`--datasource` takes a datasource as you would store it. Its time zone and custom granularities change the SQL.
Without `--connect`, its connection details are never read, so the password below is never looked up:

```yaml title="warehouse.yaml"
type: snowflake
host: acme-xy12345
database: ANALYTICS
username: analyst
password: ${SNOWFLAKE_PASSWORD}
```

```bash
slayer compile --model shop.ossie.yaml --datasource warehouse.yaml \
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

### A query strict mode refuses

Under `--conformance ossie`, a query that is not a valid Ossie query fails with Ossie's code:

```bash
slayer compile --model shop.ossie.yaml --dialect duckdb --conformance ossie --json '{"dimensions": ["customers.country"]}'
```

```text
OssieQueryError: E_NAME_NOT_FOUND: 'customers.country' names no field or metric of the model 'compile' suggestion: reference a field or metric as dataset.name, or a model-scoped metric by its bare name
```

## Reference

### Options

| Option | What it does |
|--------|--------------|
| `--model FILE` | An Ossie model. Repeat it for several. `-` reads standard input, which may hold several documents split by `---`. |
| `--dialect TYPE` | The database to compile for, by its type or an alias. |
| `--datasource FILE` | A datasource document. Its type is the database, and its SQL settings apply. |
| `--json QUERY` | A JSON query: its text, `@file`, or `-` for standard input. |
| `--sql STATEMENT` | A SLayer SQL statement: its text, `@file`, or `-` for standard input. |
| `--conformance` | `slayer` (the default) or `ossie`. |
| `--connect` | With `--datasource`: read the database, as `slayer query --dry-run` does. Needs the database's driver. |
| `--parameters` | With `--sql`: the values of its `$1`, `$2`, … placeholders. |
| `--result-binding` | With `--json` under `ossie`: `json` (the default) or `sql`. |
| `--variables`, `--variables-json` | Runtime variables, as on `slayer query`. |

Give one target and one query. Only one option may read standard input.

### Databases

`--dialect` takes `sqlite`, `duckdb`, `postgres` (or `postgresql`), `mysql`, `mariadb`, `clickhouse`, `mssql` (or
`sqlserver`, `tsql`), `trino`, `presto`, `snowflake`, `bigquery`, `motherduck`, `spark`, `oracle` and `redshift`. A
`--datasource` document has one of the same types.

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

### Output

The SQL goes to standard output, alone. Warnings go to standard error, each on a line that starts `warning: `. A
refused query prints one line on standard error and exits with status 1. A wrong option exits with status 2.

## Worth knowing

- **Nothing is opened.** The command writes nothing to your storage. Without `--connect`, it opens no network
  connection and reads no credentials.
- **The server is unknown.** Where a database's SQL depends on its version, you get the SQL for an unknown version. A
  time of day on ClickHouse is refused for that reason. Use `--datasource` with `--connect` to compile for your server.
- **A field without a `datatype` has an unknown type.** You get a warning naming each such field the query reads. A
  connected run may type them and print different SQL.
- **MotherDuck compiles as DuckDB.** Presto and Trino are separate databases.
