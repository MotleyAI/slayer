# Datasources

A datasource is a connection to one database. It says what kind of database it is, where it runs and how to sign in.

You create one datasource per database, once. Each [dataset](../concepts/datasets.md) names its datasource in
`data_source`, and SLayer runs that dataset's queries there. Your agent asks for datasets and fields by name, and
SLayer reads the data through the datasource.

!!! example "What it looks like"

    This example connects to a Postgres server. The bundled demo is a DuckDB datasource named `jaffle_shop`:
    `slayer datasources create demo` creates it.

    ```yaml
    name: shop
    type: postgres
    host: db.example.com
    database: shop
    username: analyst
    password: ${DB_PASSWORD}
    ```

    ```bash
    slayer datasources test shop
    ```

    ```text
    OK — connected to 'shop' (postgres).
    ```

    A dataset on this database says `data_source: shop`.

## The parts of a datasource

- **Name**: what datasets and commands call it, such as `shop`.
- **Type**: the kind of database, such as `postgres` or `snowflake`. It picks the driver and the SQL dialect.
- **Connection**: where the database is and how to sign in. Give separate keys, or one `connection_string`.
- **Defaults**: settings its datasets share, such as the default schema and the time zone of stored timestamps.
- **Description**: what the database holds. Your agent reads it through `inspect`.

## Create a datasource

Every way below stores the same datasource. To change one later, create it again with the same name. The CLI asks
before it replaces one.

### Over MCP

Your agent can connect a database itself with the `create_datasource` tool. The tool tests the connection, then drafts
datasets from the tables. Pass `auto_ingest=false` to skip the drafts.

```text
create_datasource(name="shop", type="postgres", host="db.example.com", database="shop",
                  username="analyst", password="${DB_PASSWORD}")
```

The tool takes the common keys. For the others, write a YAML file or pass a `connection_string`. See the
[MCP reference](../reference/mcp.md#datasource-management).

### From the CLI

`slayer datasources create` takes a connection URL. It names the datasource after the database, unless you pass
`--name`.

```bash
slayer datasources create 'postgresql://analyst:${DB_PASSWORD}@db.example.com/shop' --name shop
```

Single quotes keep `${DB_PASSWORD}` as a reference, so the password itself is not stored. Add `--ingest` to draft
datasets from the tables right away. See [Ingestion](../concepts/ingestion.md).

### As a YAML file

With [YAML storage](storage.md#yamlstorage-default), each datasource is a file in the `datasources/` folder. Name the
file after the datasource, such as `datasources/shop.yaml`. A file can set every key.

SLayer rereads the file when it changes, so a running server picks up your edits.

### Over REST

`POST /datasources` takes the keys as JSON. See the [REST API](../reference/rest-api.md).

```bash
curl -X POST http://localhost:5143/datasources -H 'Content-Type: application/json' \
  -d '{"name": "shop", "type": "postgres", "host": "db.example.com", "database": "shop",
       "username": "analyst", "password": "${DB_PASSWORD}"}'
```

```json
{"status": "created", "name": "shop"}
```

## Examples

### Keep secrets out of the file

`${NAME}` in a value is read from the environment only when SLayer connects. An unset variable fails there, naming
the datasource and the variable.

```yaml
name: shop
type: postgres
host: ${DB_HOST}
database: shop
username: ${DB_USER}
password: ${DB_PASSWORD}
```

- **Saving keeps the reference.** Creating, editing (`edit_datasource`) and ingesting store `${DB_PASSWORD}`, never
  its value.
- **Not in `name`, `type` or `description`.** `name` and `type` refuse a reference. `description` is kept as written.
- **Showing a datasource** (`slayer datasources show`, `GET /datasources/{name}`) prints a secret that is one whole
  reference as written, and masks every other secret: `password`, `connection_string`, `credentials_json`,
  `oauth_credentials_json`, `client_secret` and `ca_certificate`.
- **A referenced value's form is checked on connect.** A `${DB_URL}` connection string saves on every type. A
  malformed URL in `DB_URL` is refused when SLayer connects.

### One connection string

A `connection_string` replaces the separate keys.

```yaml
name: shop
type: postgres
connection_string: postgresql://analyst:${DB_PASSWORD}@db.example.com:5432/shop
```

### A default schema

Ingestion reads this schema when you name none.

```yaml
schema_name: analytics
```

### Time zone and custom periods

`time_zone` is the zone the database stores timestamps in. A custom granularity, here a fiscal year starting in April,
works in every query on this datasource.

```yaml
time_zone: UTC
granularities:
  - {name: fiscal_year, base: year, origin: "2000-04-01"}
```

<!-- doc-check: needs-setup -->
```json
{
  "metrics": ["count(orders.*)"],
  "time_dimensions": [{"field": "orders.ordered_at", "granularity": "fiscal_year"}]
}
```

### The demo database

`slayer datasources create demo --ingest` builds the database of a small sandwich shop, and a datasource named `jaffle_shop`.
Every example in these docs runs on it.

- It has ten datasets, such as `orders`, `customers`, `stores` and `products`, with descriptions and saved metrics.
- It is a DuckDB file in your store, with two years of orders.
- You get the same rows as these docs show. Only the dates differ: they move with the day you build it.
- `--years 4` builds more history. `--demo` on `slayer mcp` and `slayer serve` builds the demo when the server starts.

## Reference

### Keys

A datasource needs a `name`, and a `type` or a `connection_string`.

| Key | Type | What it does |
|-----|------|--------------|
| `name` | string | Required. Unique. It cannot contain `.`, `/`, `\` or `:`. |
| `type` | string | The database type. See [Database drivers](#database-drivers). |
| `host` | string | The server. Default `localhost`. |
| `port` | int | The port. Default: the database's own. |
| `database` | string | The database name, or the file for DuckDB and SQLite. |
| `username` | string | The user to sign in as. |
| `password` | string | The password, or the token on Databricks and MotherDuck. |
| `connection_string` | string | A full URL, instead of the keys above. |
| `schema_name` | string | The default schema. Ingestion reads it when you name none. |
| `description` | string | What the database holds. Your agent reads it through `inspect`. |
| `time_zone` | string | The IANA zone its timestamps are stored in. A field's own `time_zone` wins. See [Time zones](../concepts/time.md#time-zones). |
| `granularities` | list | Custom periods, each `{name, base, multiple, origin}`. See [Custom granularities](../concepts/time.md#custom-granularities). |
| `transaction_pooler` | bool | Postgres: set it behind a transaction-mode pooler such as PgBouncer. Default `false`. |
| `connection_name` | string | Snowflake: a profile in `~/.snowflake/connections.toml`. See [Snowflake](#snowflake). |
| `warehouse`, `role` | string | Snowflake: the warehouse and role to use. |
| `credentials_json` | string | BigQuery: a service-account key file's contents. See [BigQuery](#bigquery). |
| `oauth_credentials_json` | string | BigQuery: an end user's OAuth grant. |
| `catalog` | string | Databricks, Athena, Presto: the catalog. |
| `http_path` | string | Databricks: the warehouse's HTTP path. Spark: the path over `transport: http`. |
| `client_id`, `client_secret` | string | Databricks: a service principal's OAuth sign-in. |
| `service_name`, `sid` | string | Oracle: the service name or the SID. Give exactly one. |
| `tls` | bool | Oracle, Presto, Spark: connect over TLS and verify the server. |
| `ca_certificate` | string | Oracle, Presto, Spark, MotherDuck: the CA to verify TLS against, as PEM text. |
| `region` | string | Athena: the AWS region. MotherDuck: its region, such as `eu-central-1`. |
| `s3_staging_dir`, `workgroup` | string | Athena: where results go, and the workgroup. Give at least one. |
| `transport` | string | Spark: `binary` (default) or `http`. |
| `auth_mechanism` | string | Spark: `nosasl`, `plain` (default) or `ldap`. |
| `connect_timeout` | number | Databricks, Oracle, Athena, Presto, Spark, MotherDuck, Redshift: seconds a connection may take to open. Default 30. |
| `postgres_schema` | string | An older schema name the [Postgres endpoint](../interfaces/pg-facade.md) still accepts for this datasource. |
| `version` | int | The format version. SLayer sets it, so you can leave it out. |

### Database drivers

Install the extra for your database, such as `uv tool install 'motley-slayer[postgres]'`. DuckDB and SQLite need none.

Each install replaces the one before it. For several databases, list them in one command:
`uv tool install 'motley-slayer[postgres,snowflake]'`. `uv tool install 'motley-slayer[all]'` installs every extra.

If SLayer runs inside your Python project, install the extra in that project's environment instead:
`uv pip install 'motley-slayer[postgres]'`.

| Type | Tier | Install | Connection string |
|------|------|---------|-------------------|
| `sqlite` | 1 | Built in | `sqlite:///path/to/db.sqlite` |
| `duckdb` | 1 | Built in | `duckdb:///path/to/db.duckdb` |
| `postgres`, `postgresql` | 1 | `motley-slayer[postgres]` | `postgresql://user:pass@host:5432/db` |
| `mysql` | 1 | `motley-slayer[mysql]` | `mysql://user:pass@host:3306/db` |
| `mariadb` | 1 | `motley-slayer[mysql]` | `mysql://user:pass@host:3306/db` |
| `clickhouse` | 1 | `motley-slayer[clickhouse]` | `clickhouse+http://user:pass@host:8123/db` |
| `mssql`, `sqlserver`, `tsql` | 1 | `motley-slayer[sqlserver]`, plus ODBC Driver 18 | `mssql+pyodbc://user:pass@host:1433/db?driver=ODBC+Driver+18+for+SQL+Server` |
| `snowflake` | 1 | `motley-slayer[snowflake]` | `snowflake://?connection_name=default` |
| `bigquery` | 1 | `motley-slayer[bigquery]` | `bigquery://project/dataset` |
| `trino` | 1 | `motley-slayer[trino]` | `trino://user@host:8080/catalog/schema` |
| `presto` | 1 | `motley-slayer[presto]` | `presto://user@host:8080/catalog/schema` |
| `motherduck` | 1 | `motley-slayer[postgres]` | `postgresql://postgres:TOKEN@pg.eu-central-1-aws.motherduck.com:5432/db?sslmode=verify-full` |
| `redshift` | 1 | `motley-slayer[redshift]` | `redshift+redshift_connector://user:pass@workgroup.123456789012.eu-central-1.redshift-serverless.amazonaws.com:5439/db` |
| `oracle` | 1 | `motley-slayer[oracle]` | `oracle+oracledb://user:pass@host:1521/?service_name=svc` |
| `spark` | 1 | `motley-slayer[spark]` | `impala://host:10000/database` |
| `databricks` | 2 | `motley-slayer[databricks]` | `databricks://token:TOKEN@host?http_path=/sql/1.0/warehouses/abc` |
| `athena` | 2 | `motley-slayer[athena]` | `awsathena+rest://KEY_ID:SECRET@athena.eu-west-1.amazonaws.com:443/schema?work_group=primary` |

[Database support](../database-support.md#what-a-tier-means) says what a tier means and what each database can do.

A URL that names no driver, such as `postgresql://`, gets the default one: psycopg for Postgres, pymysql for MySQL.
To use another driver, name it in the URL and install it yourself.

A type that is not listed gets Postgres-style SQL. It may still work.

### Snowflake

The recommended sign-in is a profile in `~/.snowflake/connections.toml`. It is also the only way to use key-pair, OAuth,
SSO or MFA.

```toml
# ~/.snowflake/connections.toml
[default]
account = "jp13593"
user = "YOUR_USER"
password = "YOUR_PASSWORD"
warehouse = "COMPUTE_WH"
database = "SLAYER_DEMO"
schema = "PUBLIC"
```

```yaml
name: sf
type: snowflake
connection_name: default
```

Or give the keys inline. `host` is the account identifier, not a hostname.

```yaml
name: sf
type: snowflake
host: jp13593
username: YOUR_USER
password: ${SNOWFLAKE_PASSWORD}
database: SLAYER_DEMO
schema_name: PUBLIC
warehouse: COMPUTE_WH
role: PUBLIC
```

Keys you set on the datasource override the profile's.

### BigQuery

The dataset in `bigquery://project/dataset` is the default schema. SLayer signs in one of three ways:

| Key | Signs in as |
|-----|-------------|
| `oauth_credentials_json` | One end user, with their own permissions. The project comes from the URL or the grant's `quota_project_id`. |
| `credentials_json` | A service account, shared by every caller. |
| Neither | Application Default Credentials, such as `GOOGLE_APPLICATION_CREDENTIALS`. |

Setting both keys is an error. An OAuth grant does not work in `credentials_json`.

### SQL Server

A URL built from separate keys trusts any server certificate (`TrustServerCertificate=yes`). That is fine for local
development. In production, give a `connection_string` that verifies the certificate.

### Databricks, Oracle, Athena, Presto, Spark, MotherDuck and Redshift

<a id="typed-field-connections"></a><a id="tier-2-connections"></a><a id="tier-2-with-an-install-extra"></a>These types connect from the keys below, or
from a `connection_string`. SLayer checks the keys when you save the datasource. It refuses a missing key, or a key
the type does not read.

| Type | Needs | Also reads |
|------|-------|------------|
| `databricks` | `host`, `http_path`, and a token in `password` or `client_id` with `client_secret` | `port`, `catalog`, `schema_name`, `connect_timeout` |
| `oracle` | `host`, `username`, `password`, and `service_name` or `sid` | `port`, `schema_name`, `tls`, `ca_certificate`, `connect_timeout` |
| `athena` | `region`, the access key ID in `username`, the secret key in `password`, and `s3_staging_dir` or `workgroup` | `catalog`, `schema_name`, `connect_timeout` |
| `presto` | `host`, `username` | `port`, `catalog` (default `hive`), `schema_name`, `password`, `tls`, `ca_certificate`, `connect_timeout` |
| `spark` | `host`, and `username` unless `auth_mechanism` is `nosasl` | `port` (default 10000, or 10001 over HTTP), `schema_name`, `password`, `tls`, `ca_certificate`, `transport`, `http_path`, `auth_mechanism`, `connect_timeout` |
| `motherduck` | `region`, the access token in `password`, `database` | `schema_name`, `ca_certificate`, `connect_timeout` |
| `redshift` | `host`, `database`, `username`, `password` | `port` (default 5439), `schema_name`, `connect_timeout` |

```yaml
name: dbx
type: databricks
host: adb-123.4.azuredatabricks.net
http_path: /sql/1.0/warehouses/abc
catalog: main
schema_name: sales
client_id: ${DATABRICKS_CLIENT_ID}
client_secret: ${DATABRICKS_CLIENT_SECRET}
```

- **Connect limit.** Opening a connection may take 30 seconds, or `connect_timeout`. It does not limit how long a
  query runs. A stopped Databricks warehouse takes about four minutes to start, so raise it there.
- **TLS.** With `tls: true`, the server's certificate is always verified. MotherDuck always uses TLS.
- **Presto** sends a password only over TLS. Set `tls: true` with `password`.
- **Spark** needs `password` with `auth_mechanism: ldap`. Its `connection_string` starts with `impala://`.
- **Athena** signs in only with the keys you give, never with the server's own AWS identity.
- **Oracle, MotherDuck and Redshift** use `schema_name` as each connection's current schema. All three connections
  are [read-only](../database-support.md#read-only-connections).
- **Redshift** works with a Serverless workgroup or a provisioned cluster, and password sign-in. It connects through
  `redshift_connector`, or a `redshift+psycopg2://` URL. It always verifies the server's certificate, and refuses a
  URL that turns that off. It does not read `tls` or `ca_certificate`.
- **MotherDuck** on a server needs `type: motherduck`. A `duckdb` datasource with `database: md:sales` also opens it,
  but only use that on your own machine.

### Manage datasources

| Task | MCP tool | CLI | REST |
|------|----------|-----|------|
| Create or replace | `create_datasource` | `slayer datasources create` | `POST /datasources` |
| List | `list_datasources` | `slayer datasources list` | `GET /datasources` |
| Show, with secrets masked | `describe_datasource` | `slayer datasources show` | `GET /datasources/{name}` |
| Test the connection | `describe_datasource` | `slayer datasources test` | |
| Change the description, time zone or granularities | `edit_datasource` | | |
| Delete | `delete_datasource` | `slayer datasources delete` | `DELETE /datasources/{name}` |
| Draft datasets from the tables | `ingest_datasource` | `slayer ingest` | `POST /ingest` |
| Pick between datasources that share a dataset name | `set_datasource_priority` | | `PUT /datasources/priority` |

`describe_datasource` also lists the schemas and tables. To ingest every datasource each time the server starts, see
[Ingesting at startup](../concepts/ingestion.md#ingesting-at-startup).

## Worth knowing

- **A `${NAME}` that is not set is an error** when SLayer uses the datasource. It is never read as empty.
- **In a `connection_string`, percent-encode special characters in credentials:** `p@ss` becomes `p%40ss`. Separate
  keys take them as they are.
- **A missing DuckDB or SQLite file is an error.** SLayer never creates one. Leave out `database` for an in-memory
  database.
- **Secrets stay hidden.** `show` and `GET /datasources/{name}` mask passwords and connection strings.

## See also

- [Datasets](../concepts/datasets.md): what you build on a datasource.
- [Ingestion](../concepts/ingestion.md): draft datasets from a datasource's tables.
- [Database support](../database-support.md): what each database can do.
- [Storage](storage.md): where datasources are kept.
