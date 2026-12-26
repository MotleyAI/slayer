# Database support

SLayer runs on 17 databases. It writes the SQL in each database's own dialect, so a query does not change from one
database to another.

You pick a database when you add a [datasource](configuration/datasources.md) and install its driver. Your agent
then queries it through MCP, and apps through REST, Python or the CLI. They get the same columns back on every
database.

Where a database lacks a feature, the query fails before it runs. The error names the feature and the database.

## Supported databases

| Database | Datasource `type` | Tier | Install |
|----------|-------------------|------|---------|
| SQLite | `sqlite` | 1 | Built in. |
| DuckDB | `duckdb` | 1 | Built in. |
| Postgres | `postgres`, `postgresql` | 1 | `uv tool install 'motley-slayer[postgres]'` |
| MySQL | `mysql` | 1 | `uv tool install 'motley-slayer[mysql]'` |
| MariaDB | `mariadb` | 1 | `uv tool install 'motley-slayer[mysql]'` |
| ClickHouse | `clickhouse` | 1 | `uv tool install 'motley-slayer[clickhouse]'` |
| SQL Server | `sqlserver`, `mssql`, `tsql` | 1 | `uv tool install 'motley-slayer[sqlserver]'`, plus the system ODBC Driver 18. |
| Trino | `trino` | 1 | `uv tool install 'motley-slayer[trino]'` |
| Presto | `presto` | 1 | `uv tool install 'motley-slayer[presto]'` |
| Snowflake | `snowflake` | 1 | `uv tool install 'motley-slayer[snowflake]'` |
| BigQuery | `bigquery` | 1 | `uv tool install 'motley-slayer[bigquery]'` |
| MotherDuck | `motherduck` | 1 | `uv tool install 'motley-slayer[postgres]'` |
| Redshift | `redshift` | 1 | `uv tool install 'motley-slayer[redshift]'` |
| Oracle | `oracle` | 1 | `uv tool install 'motley-slayer[oracle]'` |
| Spark | `spark` | 1 | `uv tool install 'motley-slayer[spark]'` |
| Athena | `athena` | 2 | `uv tool install 'motley-slayer[athena]'` |
| Databricks | `databricks` | 2 | `uv tool install 'motley-slayer[databricks]'` |

Each install replaces the one before it. For several databases, list them in one command:
`uv tool install 'motley-slayer[postgres,snowflake]'`. `uv tool install 'motley-slayer[all]'` installs every extra.

If SLayer runs inside your Python project, install the extra in that project's environment instead:
`uv pip install 'motley-slayer[postgres]'`.

[Datasources](configuration/datasources.md#database-drivers) shows the connection settings for each type.

### What a tier means

- **Tier 1: fully supported.** Every feature in these docs works, except those listed under
  [Feature support](#feature-support). We test SLayer on a real instance of each of these databases.
- **Tier 2: supported, less tested.** SLayer writes the database's own SQL, but we test fewer features on a real
  instance. Queries should work. If one fails, please
  [open an issue](https://github.com/MotleyAI/slayer/issues).

## Feature support

Most features work on every database. These do not:

| Feature | Works on | Not on |
|---------|----------|--------|
| [List fields](concepts/filters.md#list-fields), list functions and `collect` | Postgres, DuckDB, BigQuery, Snowflake, ClickHouse, Trino, Presto, Spark, Databricks, Redshift | SQLite, MySQL, MariaDB, SQL Server, Oracle |
| `array_agg` | Postgres, DuckDB, Snowflake, Trino, Presto, Spark, Databricks, Redshift | Every other database |
| `median`, `percentile`, `stddev_*`, `var_*`, `corr`, `covar_*` | Every Tier 1 database, Databricks | See [Aggregation support](#aggregation-support) |
| The portable function library | Tier 1, Athena, Databricks, with a few gaps | See [Portable library support](#portable-library-support) |
| [Time of day](#time-of-day) | Tier 1, Athena. ClickHouse needs server 25.6 or later. | Parts of a time and `current_time()` on Databricks |
| Windowed `COUNT(DISTINCT …)`, `MEDIAN`, `PERCENTILE_CONT` | DuckDB, Snowflake, Oracle. Spark and Databricks run the last two. | See [Window functions](#window-functions) |
| A filter on a related dataset that can match a missing row, such as `customers.tier = 'gold' or orders.status = 'ok'` | Postgres, SQLite, DuckDB, MySQL 8.0.14 or later, MariaDB | ClickHouse, BigQuery, older MySQL |
| A [read-only connection](#read-only-connections) | SQLite, DuckDB, Postgres, MySQL, MariaDB, ClickHouse, Oracle, MotherDuck, Redshift | Every other database |
| A [relationship condition](concepts/datasets.md#relationship-conditions) | Every database. ClickHouse needs server 24.12 or later, and at least one key field. | |
| The native as-of join for an [as-of key](concepts/datasets.md#as-of-keys) | DuckDB, MotherDuck, ClickHouse, Snowflake | Every other database joins on the computed end instead, with the same rows. |

MotherDuck runs DuckDB's SQL, so it supports what DuckDB supports.

## Read-only connections

SLayer only reads your data. It sends a statement only when it knows the statement is a read. See
[SQL clients](configuration/sql-clients.md#the-contract).

On many databases, the connection itself is read-only too, so the database refuses any write. If you pass your own
SQLAlchemy engine in Python, SLayer does not change its connections. Make them read-only yourself.

| Database | Read-only | How |
|----------|-----------|-----|
| SQLite, file | Yes | `PRAGMA query_only = ON` on every connection. |
| DuckDB, file | Yes | The file is opened read-only. |
| SQLite or DuckDB, in memory | No | Stays writable. |
| Postgres | Yes | The session is read-only from the start. Works with psycopg, psycopg2, asyncpg and pg8000. Other drivers are refused. |
| MySQL, MariaDB | Yes | The session is read-only through `init_command`. A URL with its own `init_command` is refused. |
| ClickHouse | Yes | Each request sets `readonly = 2`, unless the user is read-only already. Only the `clickhouse+http` driver is accepted. |
| Oracle | Yes | From 23ai, the session is read-only. Before 23ai, each transaction is read-only, but a DDL statement ends the transaction and is not refused. |
| MotherDuck | Yes | Each transaction starts read-only. Only psycopg is accepted. |
| Redshift | Yes | The session is read-only from the start, with `redshift_connector` and with psycopg2. |
| SQL Server, Snowflake, BigQuery, Trino, Presto, Athena, Databricks, Spark | No | The database has no read-only connection mode. |

SLayer refuses a SQLite or DuckDB file that does not exist. It does not create one.

## Portable library support

A [portable library function](concepts/references.md) works on the databases marked ✓. Elsewhere the query fails
before it runs. To run it anyway, give the field its own SQL for that database.

| Function | Postgres | DuckDB | SQLite | MySQL | MariaDB | ClickHouse | SQL Server | Trino | Presto | Snowflake | BigQuery | Redshift | Databricks | Spark | Oracle |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| `acos` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `ascii` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `asin` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `atan` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `atan2` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `cbrt` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `chr` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `concat_ws` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `contains` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `cos` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `current_time` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ |
| `degrees` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `div` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `ends_with` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `greatest` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `ilike` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `instr` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `json_value` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `least` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `left` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `like` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `lpad` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `ltrim` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `pi` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `radians` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `regexp_count` | ✓ | ✓ | ✓ | — | — | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `regexp_extract` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `regexp_like` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `regexp_replace` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `repeat` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `replace` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `reverse` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `right` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `rpad` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `rtrim` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `sin` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `split_part` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `starts_with` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `strpos` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `tan` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `trim` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `try_cast` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |

- The regex and JSON operators, such as `~` and `->>`, follow their function's row.
- Comparing text with a number goes through `try_cast`, so it follows that row.
- MotherDuck follows DuckDB, and Athena follows Presto.
- On Oracle an empty string is NULL, so these functions read `''` as NULL.
- `regexp_count` of a pattern that can match the empty string, such as `'x*'`, runs only on Postgres.
- On Redshift, `json_value` and the JSON operators read only a `SUPER` column, and a path key with an upper-case
  letter fails. See [Redshift](#redshift).
- Some functions need a recent server. See [Notes per database](#notes-per-database).

## Time of day

A [time of day](concepts/references.md#time-of-day) works on every Tier 1 database, and on Athena.

- **Most Tier 1 databases** store it in their own time type, to the microsecond.
- **Presto** and **Athena** store it to the millisecond.
- **SQLite** and **Spark** store it as text, `HH:MM:SS.ffffff`. SQLite also reads stored text such as `09:30:00` or
  `17:00:00.250`.
- **ClickHouse** needs server 25.6 or later. On 25.6 to 25.11, the user must be allowed to set
  `enable_time_time64_type`.
- **MariaDB** behaves as MySQL.
- **Oracle** has no time type. It stores a time of day as an `INTERVAL DAY(0) TO SECOND(6)`, and such a column
  ingests as `Time`.
- **Databricks** refuses `current_time()` and the parts of a time of day. It also refuses a time literal and
  a cast to a time.

## Exact decimals

A `Decimal` field stays exact on every database. Sums and products of decimals lose nothing to float rounding.

- **SQLite** has no decimal type, so SLayer computes decimals as text there.
- **Trino, SQL Server, Oracle, Spark and Databricks** drop fractional digits from a result that would need more than 38
  digits. **Presto** fails such a query instead.

## Aggregation support

These aggregations work on every database: `sum`, `avg`, `min`, `max`, `count`, `count_distinct`, `sum_distinct`,
`avg_distinct`, `count_distinct_approx`, `first`, `last` and `weighted_avg`.

The statistical ones depend on the database. On the Tier 1 databases and Databricks:

| Database | `median`, `percentile` | `stddev_*`, `var_*` | `corr`, `covar_*` | `collect` |
|----------|------------------------|---------------------|-------------------|-----------|
| Postgres | yes | yes | yes | yes |
| DuckDB | yes | yes | yes | yes |
| SQLite | yes | yes | yes | no |
| ClickHouse | yes | yes | yes | yes |
| Snowflake | yes | yes | yes | yes |
| MySQL | yes | yes | yes | no |
| SQL Server | yes | yes | yes | no |
| Trino, Presto | yes | yes | yes | yes |
| Spark, Databricks | yes | yes | yes | yes |
| BigQuery | yes | yes | yes | yes |
| Redshift | yes | yes | yes | yes |
| Oracle | yes | yes | yes | no |

`median` and `percentile` are exact on every database in this table, on groups of any size. BigQuery limits the group
size: see [BigQuery](#bigquery).

### Discrete and approximate percentiles

`percentile_disc(x, p)` returns a value that is in the data. It is exact, and works on any type you can sort.

`percentile_approx(x, p)` uses the database's own approximate percentile. Where there is none, it returns the exact
`percentile`. The result is always a float.

| Database | `percentile_approx` is |
|----------|------------------------|
| DuckDB, Snowflake, Trino, Presto, ClickHouse, SQL Server, Oracle, Spark, Databricks | Approximate. |
| Postgres, SQLite, MySQL, BigQuery, Redshift | Exact. |

### Approximate distinct counts

`count_distinct_approx` uses the database's own approximate count. Where there is none, it counts exactly.

| Database | `count_distinct_approx` is |
|----------|----------------------------|
| DuckDB, Spark, Databricks, ClickHouse, BigQuery, Snowflake, SQL Server, Oracle, Trino, Presto, Redshift | Approximate. |
| Postgres, SQLite, MySQL | Exact. |

## Window functions

Every Tier 1 database runs the [window functions](concepts/expressions.md#sql-window-functions-over): ranking,
offset, and windowed `SUM`, `COUNT`, `AVG`, `MIN`, `MAX`, `STDDEV` and `VARIANCE`, with or without a frame. Where a
database lacks one, SLayer writes an exact equivalent. These cases are refused or differ:

- **SQL Server** runs `NTH_VALUE` only over the default frame, a running frame, or `ROWS BETWEEN 1 PRECEDING AND 1
  FOLLOWING`.
- **Snowflake** runs `NTH_VALUE` under a `RANGE` frame only over a running frame or the whole partition.
- **BigQuery** needs an `ORDER BY` in the window for ranking functions other than `ROW_NUMBER`, for offset and value
  functions, and for a `ROWS` frame other than the whole partition.
- **ClickHouse** returns NULL, not NaN, for a sample statistic over one row.
- **Redshift** refuses a `RANGE` frame with an offset, such as `RANGE BETWEEN 1 PRECEDING AND CURRENT ROW`.
- **MySQL, SQL Server and BigQuery**: under a `RANGE` frame with an offset, an order item must keep the database's own
  NULL placement.

`COUNT(DISTINCT …)`, `MEDIAN` and `PERCENTILE_CONT` under `OVER` run only where the database supports them:

| Database | `COUNT(DISTINCT …) OVER` | `MEDIAN(…) OVER` | `PERCENTILE_CONT(…) OVER` |
|---|---|---|---|
| DuckDB | yes | yes | yes |
| Snowflake | yes | yes, with only `PARTITION BY` | yes, with only `PARTITION BY` |
| Oracle | yes, with only `PARTITION BY` | yes, with only `PARTITION BY` | yes, with only `PARTITION BY` |
| Spark, Databricks | refused | yes | yes |
| SQLite, Postgres, MySQL, ClickHouse, SQL Server, Trino, BigQuery | refused | refused | refused |

## How names compare

When SLayer reads your schema, it compares catalog, schema and table names the way the database does. So a spelling
that the database accepts never counts as a changed table.

| Database | Names compare |
|----------|---------------|
| Postgres, Oracle, ClickHouse | Exactly. |
| SQLite, DuckDB | Ignoring the case of ASCII letters: `Shop` = `shop`, but `Äpfel` ≠ `äpfel`. |
| MySQL | Exactly with `lower_case_table_names=0`. Database and table names lower-cased with `1` or `2`. |
| Trino, Presto | Lower-cased. |
| Spark | Database and table names lower-cased. |
| SQL Server | By the collation: the server's for database names, the database's for schema and table names. |
| Snowflake | Exactly. Case-folded when the session has `QUOTED_IDENTIFIERS_IGNORE_CASE` on. |
| Redshift | Ignoring the case of ASCII letters while `enable_case_sensitive_identifier` is off, the default. Exactly when it is on. |
| BigQuery | Exactly, except in a dataset created with `is_case_insensitive=TRUE`. |
| Every other database | Exactly. |

SLayer reads the setting on each ingest and drift check. If it cannot, names compare exactly.

## Identifier length limits

Some databases limit the length of a name in SQL. Postgres has the tightest limit, 63 bytes, and cuts longer names
without warning.

SLayer shortens its own long names in the SQL it writes, such as `orders.customers.regions.name`. Names you write
yourself are not changed. The column names in the result never change, but the SQL in `sql` and `dry_run` shows the
short form.

## Notes per database

### Postgres

- `try_cast`, comparing text with a number, and `json_value` on bad JSON return NULL from Postgres 16. On an older
  server, one bad row fails the query.
- `regexp_count` needs Postgres 15.
- Before Postgres 16, some queries fail on a column whose type cannot be sorted: `json`, `xml` or a geometric type.
- With the `asyncpg` driver, a `NUMERIC` result column is typed `Float`.

### MySQL and MariaDB

- The regex functions, `~` and `try_cast` to a number need MySQL 8.0. `json_value` needs 8.0.21.
- If SLayer cannot read the server version, it does not refuse these functions. An older server then fails the query
  with its own error.
- A server with `sql_mode=NO_BACKSLASH_ESCAPES` cannot take string values that contain a backslash.
- MariaDB works as MySQL does, with these differences:
    - Its regex is case-sensitive, whatever the column's collation, unless the query asks otherwise.
    - The MySQL version requirements above do not apply.
    - A JSON column ingests as text.

### SQL Server

- Time dimensions need SQL Server 2022 or later.
- `greatest` and `least` need SQL Server 2022. The regex functions need 2025.
- On 2022 or later, `json_value` fails on a value over 4,000 characters. Before 2022, it returns NULL for that value,
  and for a document that is a single value such as `"x"`.
- Under a query `time_zone`, zones map to Windows zone names. `America/Vancouver`, `America/Edmonton` and
  `America/Winnipeg` need the Windows time zone update on the host.

### SQLite

- SQLite has few math and statistical functions. SLayer adds its own on every connection: `median`, the percentiles,
  `stddev_*`, `var_*`, `corr`, `covar_*`, `ln`, `log`, `log10`, `log2`, `exp`, `sqrt`, `pow` and the portable library.
- These functions return NULL for a NULL input and for an input out of range, such as `ln(0)`.
- The async driver cannot take these functions, so use `sqlite://`, not `sqlite+aiosqlite://`.
- SQL from `dry_run` can call these functions. That SQL runs through SLayer, but not in another SQLite tool.
- SQLite has no table or column comments, so [ingestion](concepts/ingestion.md#comments-and-descriptions) imports no
  descriptions.

### ClickHouse

- A [relationship condition](concepts/datasets.md#relationship-conditions) needs server 24.12 or later. A relationship
  with a condition and no key fields does not run on any version.
- A filter across a to-many relationship needs server 25.4. So does a filter on a list in a related dataset.
- A query that reads a list's items and filters across a to-many relationship needs 25.8.
- `json_value` reads `JSON` and `Object` columns directly. Re-ingest datasets ingested before this was added.
- ClickHouse has no NULL list or map. In a [joined population](concepts/queries.md#joined-population), a missing row
  reads as `[]` or `{}`.
- Under a query `time_zone`, adding hours across a daylight-saving change adds elapsed time: 01:30 plus 1 hour can
  give 03:30.

### Snowflake

- Reading a query's column types uses a little warehouse compute. SLayer runs the query with `LIMIT 0`, and
  Snowflake still compiles it.
- Unquoted names are case-insensitive. A mixed-case name such as `"Revenue"` must match the stored case exactly.
- A table or schema name with a `$`, such as `ORDERS$HIST`, is stored in lower case: `sales.orders$hist`.
- Snowflake exposes foreign keys, so ingestion finds relationships.
- Ingestion reads the item type of an untyped `ARRAY` column from a sample, with one query per column.
- `json_value` reads `VARIANT`, `OBJECT` and `ARRAY` columns directly.
- [Datasources](configuration/datasources.md#snowflake) shows how to connect.

### Trino

- Set the datasource's `database` to `<catalog>/<schema>`, such as `memory/default`.
- Trino exposes no foreign keys, so ingestion finds no relationships. Table and column comments are imported.
- A statement timeout sets Trino's `query_max_run_time` for that query alone. Your own value of it applies again
  afterwards.
- `timestamp with time zone` reads as `DateTimeTz`. Truncation follows the session's time zone.
- SLayer connects over HTTPS when the URL has credentials. `?http_scheme=http` or `?http_scheme=https` overrides it.
- A dataset can read a table in another catalog: `source: postgresql.public.customers`.

### BigQuery

- BigQuery exposes no foreign keys, so ingestion finds no relationships.
- Ingestion imports table and column descriptions, and the BigQuery dataset's description into an empty datasource
  description.
- In a field's own SQL for BigQuery, quote each part of a table path: `` `project`.`dataset`.`table` ``.
- `now()`, timestamp literals, casts to a timestamp and the date functions return `DATETIME` values in UTC. A
  `TIMESTAMP` column reads as its UTC time, unless the query has a `time_zone`.
- BigQuery stores a NULL list as `[]`. So `length` returns 0 and `IS NULL` is false.
- A dataset whose source is `SELECT * FROM GRAPH_EXPAND('<graph>')` can use BigQuery's graph measures. See
  [engine compliance](interfaces/engine-compliance.md).
- BigQuery has no `EXPLAIN`. Use `dry_run` to see the SQL.
- `median`, `percentile` and `percentile_disc` sort each group's values with `ARRAY_AGG`. One group's values must fit
  one worker: 50M rows in one group ran, 200M exceeded BigQuery's resources.

### Presto

- Timestamps and times of day hold milliseconds. A literal or time with a digit past the millisecond fails the query.
- Column comments are imported from every connector. Table comments come only from Hive-family connectors.

### Spark

- SLayer connects to a Spark Thrift server. It works with Spark 3.5 and Spark 4.
- A `TIMESTAMP` column is an instant and ingests as `DateTimeTz`. A query `time_zone` converts it. Databricks refuses
  a `time_zone`.
- A time of day is text, `HH:MM:SS.ffffff`, so a `Time` field reads a text column.
- A decimal overflow in your own SQL is NULL on Spark 3.5 and an error on Spark 4. SLayer's own SQL returns the same
  values on both.
- A database name cannot contain a dot. Spark has no JSON column type.
- Spark exposes no foreign keys, so ingestion finds no relationships. Add them to the dataset yourself.

### MotherDuck

- SLayer connects through MotherDuck's Postgres endpoint, so it needs the `postgres` extra, not a DuckDB driver.
- A statement timeout works.
- A result with a `STRUCT`, `MAP` or nested list costs a second request, and returns what DuckDB returns. A `UNION`
  value, and a nested value holding an `INTERVAL`, `BLOB`, `BIT`, `JSON` or zoned timestamp, fail the query.

### Redshift

- A `SUPER` column that holds only arrays, and NULLs, ingests as a list field, its item type read from the data. Any
  other `SUPER` column is JSON, which `json_value` and the JSON operators read. Ingestion reads each `SUPER` column
  with one query.
- Re-ingest checks each `SUPER` column again. A JSON column whose values are now all arrays becomes a list field. A
  list field never becomes JSON.
- `json_value` and the JSON operators cannot read JSON stored as text: the query fails before it runs. Store it as
  `SUPER`.
- Redshift folds a `SUPER` key to lower case, so a `json_value` path key with an upper-case letter, such as
  `$.orderId`, fails. A top-level JSON `null` reads as NULL.
- A list that SLayer builds, by `collect`, `array_agg` or a list's distinct items, holds at most 16,000,000 bytes. A
  larger one fails, and is never cut short. Dates and timestamps in it read back as dates and timestamps.
- Redshift reads the items only of a stored list. Reading the items of a list computed from a row's columns fails
  before the query runs, naming Redshift. List functions over it work.
- Redshift reports primary, unique and foreign keys without enforcing them. Ingestion finds relationships from them,
  and treats no key as enforced.
- With `enable_case_sensitive_identifier` off, the default, Redshift lower-cases result names. SLayer returns them as
  your query wrote them, and fails a query whose result names differ only in case.
- [Datasources](configuration/datasources.md#typed-field-connections) shows how to connect.

### Oracle

- SLayer works with Oracle 18c, 21c and 23ai. Older releases from 12.1 connect, but are not tested.
- Oracle has no empty string: it reads `''` as NULL. A function whose result would be `''`, such as
  `replace('aaa', 'a', '')`, returns NULL.
- `||` and `concat` return NULL when an input is NULL, and `concat_ws` skips NULLs. `code = ''` matches no row.
- A `DATE` column holds a time of day too, so it ingests as `DateTime`. A `Date` field over one returns its day.
- Before 23ai, a `Boolean` field can read a `NUMBER` column of 1 and 0. Results return booleans on every release.
- Oracle has no statement timeout, so SLayer cancels a slow statement itself. Before 21c, a cancelled query fails only
  after the timeout plus the connect limit.
- `reverse` fails on text over about 1,000 characters.
- [Datasources](configuration/datasources.md#typed-field-connections) shows how to connect.

## Adding a new dialect

This section is for contributors. A database that is not on this page needs a new dialect in SLayer's source code,
sent as a pull request.

1. Subclass `SqlDialect` in `slayer/sql/dialects/base.py`. Set `sqlglot_name` and `ds_type_aliases`.
2. Import the subclass in `slayer/sql/dialects/__init__.py`.
3. Add it to `_ALL_DIALECTS`. If it shares another dialect's `sqlglot_name`, as MariaDB does, add it to
   `_DS_TYPE_ONLY_DIALECTS` instead.
4. Add tests to `tests/dialects/test_multi_dialect_generation.py`.

## See also

- [Datasources](configuration/datasources.md): how to connect each database.
- [SQL clients](configuration/sql-clients.md): how SLayer runs SQL.
- [Expressions](concepts/expressions.md): the functions and aggregations you can write.
