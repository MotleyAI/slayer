# Datasources

Datasources configure database connections. They are stored as individual YAML files in the `datasources/` directory.

## YAML Format

```yaml
# slayer_data/datasources/my_postgres.yaml
name: my_postgres
type: postgres
host: localhost
port: 5432
database: myapp
username: myuser
password: mypassword
schema_name: public          # Optional: default schema
```

Or with a connection string:

```yaml
name: my_db
type: postgres
connection_string: postgresql://user:pass@host:5432/dbname
```

When configuring individual connection fields, enter credentials exactly as issued. SLayer URL-encodes
reserved characters when building the connection string. When supplying `connection_string` directly,
percent-encode reserved characters within credential components yourself; do not encode the URL's
structural delimiters.

## Environment Variables

Use `${VAR_NAME}` references for credentials — resolved at read time from the process environment:

```yaml
name: my_postgres
type: postgres
host: ${DB_HOST}
port: 5432
database: ${DB_NAME}
username: ${DB_USER}
password: ${DB_PASSWORD}
```

## Supported Database Types

SLayer uses [sqlglot](https://github.com/tobymao/sqlglot) for dialect-aware SQL generation. Databases are supported at two tiers:

### Database Drivers

#### First-class support

These databases are verified by integration tests and, except Presto and MotherDuck (a managed service), runnable
Docker examples. Regressions are caught in CI. MotherDuck connects from typed fields (see
[Typed-field connections](#typed-field-connections)) or a `connection_string`.

| Type | Install Extra | Connection String |
|------|---------------|-------------------|
| `sqlite` | (built-in, no extra needed) | `sqlite:///path/to/db.sqlite` |
| `postgres` / `postgresql` | `motley-slayer[postgres]` (psycopg, the default driver) | `postgresql://user:pass@localhost:5432/db` |
| `mysql` / `mariadb` | `motley-slayer[mysql]` (pymysql, the default driver) | `mysql+pymysql://user:pass@localhost:3306/db` |
| `clickhouse` | `motley-slayer[clickhouse]` | `clickhouse+http://user:pass@localhost:8123/db` |
| `duckdb` | (built-in, no extra needed) | `duckdb:///path/to/db.duckdb` |
| `snowflake` | `motley-slayer[snowflake]` | `snowflake://?connection_name=default` (TOML-driven) or `snowflake://user:pw@account/db/schema?warehouse=wh&role=role` (inline). See [Snowflake](#snowflake) below. |
| `mssql` / `sqlserver` / `tsql` | `motley-slayer[sqlserver]` (plus the system ODBC Driver 18) | `mssql+pyodbc://user:pass@host:1433/db?driver=ODBC+Driver+18+for+SQL+Server` |
| `bigquery` | `motley-slayer[bigquery]` | `bigquery://project/dataset` |
| `trino` | `motley-slayer[trino]` | `trino://user@host:8080/catalog/schema` |
| `presto` | `motley-slayer[presto]` (PyHive) | `presto://user@host:8080/catalog/schema`, or typed fields (see [Typed-field connections](#typed-field-connections)) |
| `motherduck` | `motley-slayer[postgres]` (psycopg, the only driver) | `postgresql://postgres:TOKEN@pg.eu-central-1-aws.motherduck.com:5432/db?sslmode=verify-full` |
| `redshift` | `motley-slayer[redshift]` (sqlalchemy-redshift with redshift_connector, the default driver) | `redshift+redshift_connector://user:pass@workgroup.123456789012.eu-central-1.redshift-serverless.amazonaws.com:5439/db`, or typed fields (see [Typed-field connections](#typed-field-connections)) |

A `connection_string` naming no driver (`postgresql://`, `mysql://`) uses the type's default driver (psycopg for Postgres, pymysql for MySQL/MariaDB); name one explicitly to use another.
SLayer runs every statement and metadata read on the driver your `connection_string` names, and the extras install only the default driver, so install any other (psycopg2, asyncpg, aiomysql) yourself.
On BigQuery the dataset in `bigquery://project/dataset` is the default schema, so a bare table `source` resolves there however many datasets the project holds.

`duckdb` has no install extra because `duckdb` and `duckdb-engine` are core
dependencies — the bundled demo datasource and the SQL API both need
them, so they are always present.

A `duckdb` or `sqlite` datasource with no `database` and no `connection_string` is an in-memory database, as one
with `database: ":memory:"` is; it creates no file.

#### Tier 2 with an install extra

SQL generation is covered by unit tests; Oracle also has a connection smoke test against a live server, and Spark
runs the full live suite on Spark 3.5 and Spark 4. Each connects from typed fields (see [Typed-field connections](#typed-field-connections)) or a `connection_string`.

| Type | Install Extra | Connection String |
|------|---------------|-------------------|
| `databricks` | `motley-slayer[databricks]` (databricks-sqlalchemy, databricks-sdk) | `databricks://token:dapi…@adb-123.azuredatabricks.net?http_path=/sql/1.0/warehouses/abc&catalog=main&schema=sales` |
| `oracle` | `motley-slayer[oracle]` (oracledb, thin mode: no Oracle client) | `oracle+oracledb://user:pass@host:1521/?service_name=svc` |
| `athena` | `motley-slayer[athena]` (PyAthena) | `awsathena+rest://KEY_ID:SECRET@athena.eu-west-1.amazonaws.com:443/schema?s3_staging_dir=s3%3A%2F%2Fbucket%2F` |
| `spark` | `motley-slayer[spark]` (impyla) | `impala://host:10000/database` |

!!! warning "SQL Server — requires SQL Server 2022+"
    SLayer uses `DATETRUNC` for time-dimension queries, which was introduced in SQL Server 2022 (version 16.0).
    SQL Server 2019 and earlier will return an error on time-dimension queries.
    The Docker example uses `mcr.microsoft.com/mssql/server:2022-latest`.

!!! warning "SQL Server — TrustServerCertificate"
    Auto-generated SQL Server connection strings include `TrustServerCertificate=yes`, which disables
    TLS certificate validation. This is correct for local development and Docker environments that use
    self-signed certificates, but **must not be used in production** — it allows a man-in-the-middle
    attack on the database connection. For production, supply a `connection_string` field directly with
    a valid CA certificate chain, or configure your SQL Server instance with a certificate signed by a
    trusted CA and omit `TrustServerCertificate`.

!!! note
    BigQuery, ClickHouse, and similar analytical warehouses typically don't have foreign keys, so auto-ingestion won't discover relationships. Define relationships manually in your dataset YAML. Snowflake and Redshift are exceptions — they store declarative (non-enforced) FK constraints AND expose them via the Inspector, so auto-ingestion discovers relationships like Postgres / MySQL / SQLite.

!!! note "Statement timeouts"
    SLayer sends ClickHouse's timeout as a per-request `max_execution_time` setting (a `SETTINGS` clause in your SQL wins), skips it for a `readonly = 1` user with a `statement_timeout_skipped` warning (grant `readonly = 2` to keep it), sets MariaDB's timeout with `max_statement_time`, and sends Trino's as the `query_max_run_time` session property of the query alone. A timeout set by a statement (Postgres, MySQL, MariaDB, Snowflake, Redshift) is sent once per connection, and again only when the value a query needs changes (a `transaction_pooler` datasource sets it in each statement's transaction instead). MotherDuck's endpoint accepts a timeout statement and does not enforce it, so SLayer sends none and cancels an over-time statement itself; the query fails with `StatementTimedOut` and is not retried.

### Snowflake

The recommended path is the named-connection form, which delegates auth to
`snowflake.connector.connect(connection_name=...)` reading
`~/.snowflake/connections.toml`. This is the only path that supports key-pair,
OAuth, SSO, and MFA.

```toml
# ~/.snowflake/connections.toml
[default]
account = "jp13593"           # Snowflake account identifier, NOT a hostname
user = "YOUR_USER"
password = "YOUR_PASSWORD"
warehouse = "COMPUTE_WH"
database = "SLAYER_DEMO"
schema = "PUBLIC"
```

```yaml
# datasources/sf.yaml
name: sf
type: snowflake
connection_name: default
```

Or the inline form (host stores the Snowflake account identifier):

```yaml
name: sf
type: snowflake
host: jp13593
username: YOUR_USER
password: YOUR_PASSWORD
database: SLAYER_DEMO
schema_name: PUBLIC
warehouse: COMPUTE_WH
role: PUBLIC
```

Both forms flow through a shared engine factory that sends
`USE ROLE / USE WAREHOUSE / USE DATABASE / USE SCHEMA` once, when each connection opens, when those
typed fields are set. The `connection_name` profile's defaults are overridden
by anything you set on the DatasourceConfig.

Statement-level timeout is enforced via
`ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS = N` on the connection.

!!! warning "Snowflake identifier casing"
    Snowflake stores unquoted identifiers in uppercase but resolves them
    case-insensitively. sqlglot's snowflake dialect emits bare lowercase
    identifiers, which resolve correctly against uppercase storage.
    Mixed-case names like `"Revenue"` get double-quoted by sqlglot and
    become case-sensitive — they must match the stored case exactly.

### Typed-field connections

Databricks, Oracle, Athena, Presto, Spark, MotherDuck and Redshift connect from the typed fields below. Their fields are checked when the
datasource is saved and again when it connects: a missing or conflicting field, or one the type does not read, is
refused with an error naming the fields (never their values). With a `connection_string` the URL replaces the fields
that form one; `connect_timeout` still applies, as do `ca_certificate` on Oracle, Presto, Spark and MotherDuck and `schema_name`
on Oracle, MotherDuck and Redshift. Databricks, Athena and Redshift do not read `ca_certificate` and refuse it with or
without a `connection_string`. On every other type such a field only warns at save. `schema_name` is the default namespace on
all seven.

**Connect limit.** Establishing a connection, and each single exchange with an HTTP-based server, is bounded by 30
seconds unless `connect_timeout` (positive seconds) says otherwise; it does not bound how long a statement runs. A
failure names the datasource and its limit. On Oracle it bounds reaching each address: a server that accepts the
connection and then never answers the Oracle handshake is not bounded.

**Retries.** A statement whose connection is refused or reset is retried as on every other type: up to 3 attempts,
waiting 1 second and then 2. A retry starts only if its wait ends within the connect limit, and an attempt that got
no answer within the limit is not retried, nor are refused credentials. Metadata reads and pings make one attempt.

**TLS.** With `tls: true` the driver verifies the server's certificate and that it matches the host, against
`ca_certificate` (PEM text) when set and the host's trust store otherwise. No setting turns verification off, and a
`connection_string` that skips it (impyla's `use_ssl=true` without `verify_cert=true`, Presto's `verify=false`,
Oracle's `ssl_server_dn_match=false`) is refused. MotherDuck always connects over TLS and does not read `tls`.

**Databricks** reads `host`, `http_path` (both required), `port`, `catalog`, `schema_name`, and exactly one sign-in:
`password` (a personal access token) or `client_id` with `client_secret` (a Databricks-managed service principal,
signed in through OAuth). A classic or pro warehouse that has stopped takes about four minutes to start, longer than
the default limit: the first connection fails and a later one succeeds, or raise `connect_timeout`.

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

**Oracle** reads `host`, `username`, `password` and exactly one of `service_name` and `sid` (required), `port`,
`schema_name`, `tls` and `ca_certificate`. It needs no Oracle client library and Oracle Database 12.1 or later. Every
connection is read-only (see [Read-only connections](../database-support.md#read-only-connections)).

`schema_name` becomes the current schema of every connection, so unqualified names resolve there and an ingestion
given no schema ingests it; without it the connecting user's own schema is used. A plain name (a letter, then
letters, digits, `_`, `$` or `#`) is read as Oracle reads an unquoted identifier, so `sales` is `SALES`; any other
name is taken exactly as written. A schema the user cannot use fails the connection with an error naming
`schema_name`.

**Athena** reads `region`, `username` (the access key ID), `password` (the secret access key), at least one of
`s3_staging_dir` and `workgroup`, `catalog` and `schema_name`. It signs in only with those keys: never the server's
AWS identity, environment, shared configuration or a role, so a datasource or `connection_string` without both keys,
or naming `profile_name` or `role_arn`, is refused.

**Presto** reads `host` and `username` (required), `port`, `catalog` (default `hive`), `schema_name`, `tls`,
`ca_certificate` and `password`. A password travels only over TLS: one without `tls: true` is refused.

**Spark** (a Thrift server) reads `host` (required), `port` (default 10000, or 10001 over HTTP), `schema_name`, `username`, `password`, `tls`,
`ca_certificate`, `transport` (`binary`, the default, or `http`), `http_path` (with `transport: http` only) and
`auth_mechanism` (`nosasl`; `plain`, the default, which needs `username`; or `ldap`, which needs `username` and
`password`). Its
`connection_string` must name `impala://`: PyHive's `hive://` takes no connect limit and no CA, so it is refused.

**MotherDuck** reads `region`, `password` (the access token) and `database` (all required), `schema_name`,
`ca_certificate` and `connect_timeout`. It connects to MotherDuck's Postgres endpoint,
`pg.<region>-aws.motherduck.com`, with psycopg, and generates DuckDB's SQL; no DuckDB runs in the SLayer process.

```yaml
name: md
type: motherduck
region: eu-central-1
password: ${MOTHERDUCK_TOKEN}
database: sales
schema_name: shop
```

- **This is the route for a server.** A `duckdb` datasource with `database: md:sales` also opens a MotherDuck
  database, inside an in-process DuckDB: use that on your own machine only. DuckDB keeps one instance per database
  name in a process, so two accounts' same-named databases cannot both be open there, and it downloads and loads a
  native extension into the process.
- **TLS** always verifies the server's certificate and host name, against `ca_certificate` when set and the host's
  default CA file otherwise; a host with no such file is refused naming `ca_certificate`. A `connection_string` must
  set `sslmode=verify-full` and name psycopg or no driver; its own `sslrootcert` is replaced by that CA.
- **`schema_name`** becomes the current schema of every connection, so unqualified names resolve there and an
  ingestion given no schema ingests it; without it the current schema is `main`.
- **Read-only.** Every statement runs in a transaction that begins read-only (see
  [Read-only connections](../database-support.md#read-only-connections)).
- **`connect_timeout`** is rounded up to a whole second and is at least 2. It also bounds how long a statement
  cancelled at its timeout may take to end; after that its connection is dropped.
- **Other databases.** The connection sees every database the token can read, by three-part name.

**Redshift** reads `host`, `database`, `username` and `password` (all required), `port` (default 5439), `schema_name`
and `connect_timeout`, for a Serverless workgroup or a provisioned cluster, with password sign-in.

```yaml
name: rs
type: redshift
host: workgroup.123456789012.eu-central-1.redshift-serverless.amazonaws.com
database: dev
username: ${REDSHIFT_USER}
password: ${REDSHIFT_PASSWORD}
schema_name: sales
```

- **Drivers.** `redshift_connector` by default; a `redshift+psycopg2://` URL also works. Any other driver, and a
  URL of another backend (`postgresql://`), is refused.
- **TLS** always verifies the server (`verify-full`, against the Amazon CA the driver bundles); a
  `connection_string` setting another `sslmode`, `ssl=false` or `ssl_insecure=true` is refused. Redshift does not
  read `tls` or `ca_certificate`.
- **`schema_name`** becomes the `search_path` of every connection; a schema it cannot be set to fails the connection
  naming `schema_name`.
- **Read-only.** Every connection is read-only (see
  [Read-only connections](../database-support.md#read-only-connections)), and runs each statement in autocommit:
  one request per statement.

!!! tip
    If your database isn't listed but is supported by sqlglot, it may already work — SLayer falls back to Postgres-style SQL by default. Try it and [open an issue](https://github.com/MotleyAI/slayer/issues) if you hit a problem.

## Field Reference

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `name` | string | Yes | Unique datasource name |
| `type` | string | No | Database type (see above) |
| `host` | string | No | Database host (default: localhost) |
| `port` | int | No | Database port |
| `database` | string | No | Database name (MotherDuck: required) |
| `username` | string | No | Database username |
| `password` | string | No | Database password (MotherDuck: the access token) |
| `connection_string` | string | No | Full connection string (alternative to individual fields) |
| `credentials_json` | string | No | BigQuery service-account key JSON |
| `oauth_credentials_json` | string | No | BigQuery OAuth authorized-user grant JSON |
| `schema_name` | string | No | Default schema name |
| `catalog` | string | No | Databricks, Athena, Presto: the catalog |
| `http_path` | string | No | Databricks: the warehouse's HTTP path; Spark: the path over `transport: http` |
| `client_id` / `client_secret` | string | No | Databricks: a service principal's OAuth client ID and secret |
| `service_name` / `sid` | string | No | Oracle: the service name or the SID (exactly one) |
| `tls` | bool | No | Oracle, Presto, Spark: connect over TLS, verifying the server |
| `ca_certificate` | string | No | Oracle, Presto, Spark, MotherDuck: PEM text of the CA to verify TLS against |
| `region` | string | No | Athena: the AWS region; MotherDuck: its region, such as `eu-central-1` |
| `s3_staging_dir` / `workgroup` | string | No | Athena: the query results location and the workgroup (at least one) |
| `transport` | string | No | Spark: `binary` (default) or `http` |
| `auth_mechanism` | string | No | Spark: `nosasl`, `plain` (default) or `ldap` |
| `connect_timeout` | number | No | Databricks, Oracle, Athena, Presto, Spark, MotherDuck, Redshift: seconds a connection may take to establish (default 30) |
| `transaction_pooler` | bool | No | Postgres only: set it when the datasource is reached through a transaction-mode pooler (e.g. PgBouncer `pool_mode = transaction`), so the statement timeout is set per transaction instead of once per connection (default `false`) |
| `granularities` | list | No | [Custom granularities](../concepts/time.md#custom-granularities) `{name, base, multiple, origin, renamed_from}` |
| `time_zone` | string | No | IANA zone its datasets' `DateTime` columns are stored in, unless a field declares its own; see [Time zones](../concepts/time.md#time-zones) (CLI: `--time-zone`) |

!!! note
    Both `username` and `user` field names are accepted. The `user` alias is automatically mapped to `username` for compatibility with common database tooling conventions.

### BigQuery credentials

Three ways to authenticate, in the order SLayer prefers them:

1. **`oauth_credentials_json`** — an OAuth *authorized user* grant, the shape `google.oauth2.credentials.Credentials.from_authorized_user_info` accepts (`token`, `refresh_token`, `client_id`, `client_secret`, `token_uri`). Queries run as that end user, against that user's own BigQuery permissions. An OAuth grant carries no project of its own, so one must come from the connection string — `bigquery://<project>/<dataset>` — or from a `quota_project_id` in the grant, which SLayer falls back to when the connection string omits it.
2. **`credentials_json`** — a service-account key file's contents. One shared identity for every caller.
3. **Neither** — Application Default Credentials (`GOOGLE_APPLICATION_CREDENTIALS`, or the attached compute identity).

Setting both (1) and (2) is an error rather than a silent precedence win: they name different identities, and guessing is how a per-user query quietly runs as the shared service account.

An authorized-user grant will **not** work in `credentials_json` — `sqlalchemy-bigquery` routes that field to `service_account.Credentials.from_service_account_info`, which only understands key files. SLayer detects the mix-up and says so.

!!! note "Engine caching and credentials"
    Cached engines are keyed by credentials as well as by URL, so two identities never share a connection pool. The cache is bounded (default 64 engines, `SLAYER_MAX_CACHED_ENGINES`) and evicts least-recently-used, which matters once per-user credentials make its size track *users* rather than datasources. For OAuth grants the key uses the durable part of the grant, so a refreshed access token reuses its engine instead of leaking a new one. An engine whose credentials get rejected — a revoked grant, a rotated key — is dropped and rebuilt on the next call.

## Ingesting at Startup

To run idempotent auto-ingestion across every configured datasource each time `slayer serve` or `slayer mcp` boots, pass `--ingest-on-startup` (or set `SLAYER_INGEST_ON_STARTUP=1`). See [Ingesting at Startup](../concepts/ingestion.md#ingesting-at-startup) for the full contract.

## Connection Testing

When creating a datasource via MCP (`create_datasource`) or `describe_datasource`, SLayer automatically tests the connection and reports success or failure with actionable error hints.

Common error hints:

| Error | Hint |
|-------|------|
| No password supplied | Check that username and password are correct |
| Database does not exist | Verify the database name |
| Connection refused | Check that the server is running and the port is correct |
| Host not found | Check the host address |
