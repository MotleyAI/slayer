# Compile offline

`slayer compile` turns Ossie semantic-model documents and one query into SQL for a Tier-1 database. It needs no
store, no datasource and no connection, and it runs from PyPI with `uvx` on the base install:

```bash
uvx --from motley-slayer slayer compile --model shop.ossie.yaml --dialect postgres --conformance ossie \
  --json '{"dimensions": ["customers.region"], "metrics": ["orders.revenue"]}'
```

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

The SQL is exactly what [`slayer query --dry-run`](../reference/cli.md#slayer-query) prints for the same query over
a store holding the same documents and a datasource of that type whose database cannot be reached. The command
writes nothing to your storage, opens no network connection or database, reads no credentials and imports no
database driver.

## A worked example

The examples on this page use this model, saved as `shop.ossie.yaml`:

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

The same Layer 3 query as BigQuery SQL:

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

A Layer 2 statement, as DuckDB SQL:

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

## Inputs

- `--model FILE` (repeatable, at least one): an Ossie semantic-model document in YAML or JSON. `--model -` reads
  standard input, which may hold several documents separated by `---`. Each document loads as
  [`slayer import-osi`](../reference/cli.md#slayer-import-osi) loads it, under its own name; a document the import
  refuses fails the command with the import's reasons, and two documents of one name are refused.
- Exactly one query: `--json` (a JSON query: [Ossie Layer 3](ossie-layer-3.md) or native) or `--sql` (a
  [SLayer SQL](slayer-sql.md) statement: Ossie Layer 2 or native). Each takes the query's text, `@file`, or `-` for
  standard input. At most one argument reads standard input.
- `--parameters` (with `--sql`), `--result-binding` (with `--json`), `--variables` and `--variables-json` behave as on
  `slayer query`.

## Targets

Give exactly one target.

`--dialect TYPE` compiles for a Tier-1 database, named by its datasource type or any alias of it: `sqlite`,
`duckdb`, `postgres` (`postgresql`), `mysql`, `mariadb`, `clickhouse`, `mssql` (`sqlserver`, `tsql`), `trino`,
`presto`, `snowflake`, `bigquery` and `motherduck`. MotherDuck renders as DuckDB, and Presto and Trino are separate
dialects. Any other value is refused naming the accepted types; a type promoted to Tier-1 is accepted with no change
to the command.

`--datasource FILE` compiles for a datasource document (YAML or JSON, as a YAML store holds one) of a Tier-1
type. Its SQL settings apply as on a stored datasource: `time_zone` and `granularities`, for example.
Its connection fields are not read, so a document holding only `type` is enough, and a password in it is never
touched:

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

`--connect` (with `--datasource` only) reads the database exactly as `slayer query --dry-run` does on a store
holding that datasource, and executes no query: it types the fields the model leaves untyped and reads the server's
version. It needs the database's driver, which the base install lacks; without it the command fails naming the extra
to install. Run it with that extra:

| Database | `uvx` with its driver |
|---|---|
| SQLite, DuckDB | `uvx --from motley-slayer slayer compile …` |
| PostgreSQL, MotherDuck | `uvx --from 'motley-slayer[postgres]' slayer compile …` |
| MySQL, MariaDB | `uvx --from 'motley-slayer[mysql]' slayer compile …` |
| ClickHouse | `uvx --from 'motley-slayer[clickhouse]' slayer compile …` |
| SQL Server | `uvx --from 'motley-slayer[sqlserver]' slayer compile …` |
| Trino | `uvx --from 'motley-slayer[trino]' slayer compile …` |
| Presto | `uvx --from 'motley-slayer[presto]' slayer compile …` |
| Snowflake | `uvx --from 'motley-slayer[snowflake]' slayer compile …` |
| BigQuery | `uvx --from 'motley-slayer[bigquery]' slayer compile …` |

## Conformance and refusals

`--conformance` is `slayer` (the default) or `ossie`, as on `slayer query`. Under `slayer` the command compiles any
SLayer query; under `ossie` it accepts only an Ossie query (Layer 3 for `--json`, Layer 2 for `--sql`) and refuses
anything else with Ossie's error code:

```bash
slayer compile --model shop.ossie.yaml --dialect duckdb --conformance ossie --json '{"dimensions": ["customers.country"]}'
```

```text
OssieQueryError: E_NAME_NOT_FOUND: 'customers.country' names no field or metric of the model 'compile' suggestion: reference a field or metric as dataset.name, or a model-scoped metric by its bare name
```

## Output and exit codes

The SQL goes to standard output, alone. Advisories go to standard error, each on a line starting `warning: `. A
refusal prints one line on standard error, a strict refusal starting `OssieQueryError: <code>` and any other starting
`Error: `, and exits 1; an argument the parser refuses exits 2.

## What offline assumes

Without `--connect`, the compile assumes what a dry run against an unreachable database assumes:

- **An unknown server.** Where a database's SQL depends on its server version, the compile renders what an unknown
  server gets. A construct the server must be shown to support is refused: a time of day on ClickHouse needs
  ClickHouse 25.6, so it fails with `Error: ServerVersionError: …` (`OssieQueryError: E_UNSUPPORTED_QUERY` under
  `ossie`). Compile it with `--datasource … --connect` against the server.
- **Unknown types for untyped fields.** A field without a declared `datatype` compiles as a field of unknown type,
  and the compile prints one warning naming every such field the query reads: a connected run may type them and
  render different SQL. Declare the datatypes, or use `--connect`.
