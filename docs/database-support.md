# Database support

SLayer uses [sqlglot](https://github.com/tobymao/sqlglot) for dialect-aware
SQL generation. Databases are supported at two tiers.
The extra each type needs is listed under [Datasources](configuration/datasources.md#database-drivers).

## Tier 1 — fully tested

Live-instance integration tests must not regress. Where Docker images exist,
the suites spin up the engine via `testcontainers`; the cloud-only engines
(BigQuery, Snowflake, MotherDuck) skip cleanly when credentials aren't available and run
against the live service in CI when they are.

| Engine | Live test | Docker example |
|---|---|---|
| **SQLite** | `tests/integration/test_integration.py` (in-process) | `examples/embedded/` |
| **Postgres** | `tests/integration/test_integration_postgres.py` (pytest-postgresql, spawned temp instance) | `examples/postgres/` |
| **DuckDB** | `tests/test_duckdb_family.py` (in-process) | `examples/embedded/` (DuckDB mode) |
| **MySQL** | `tests/integration/test_integration_mysql.py` (`testcontainers[mysql]`) | `examples/mysql/` |
| **MariaDB** | `tests/integration/test_integration_mariadb.py` (the MySQL suite on MariaDB 10.6 and 11.8, `testcontainers[mysql]`) | — |
| **ClickHouse** | `tests/integration/test_integration_clickhouse.py` (`testcontainers[clickhouse]`) | `examples/clickhouse/` |
| **SQL Server** | `tests/integration/test_integration_sqlserver.py` (`testcontainers`, `msodbcsql18` + `unixodbc-dev` on the runner) | `examples/sqlserver/` |
| **Trino** | `tests/integration/test_integration_trino.py` (`testcontainers[trino]`, `memory` catalog) | `examples/trino/` |
| **Presto** | `tests/integration/test_integration_presto.py` (`testcontainers`, `memory` and file-metastore `hive` catalogs; nightly on `main`) | — |
| **Snowflake** | `tests/integration/test_integration_snowflake.py` (skips without `~/.snowflake/connections.toml`; profile name overridable via `$SLAYER_SNOWFLAKE_CONNECTION`) | `examples/snowflake/` (no Docker) |
| **Oracle** | `tests/integration/test_integration_oracle.py` (`testcontainers[oracle]`; Oracle 18c XE, 21c XE and 23ai Free, one job each, nightly) | — |
| **BigQuery** | `tests/integration/test_integration_bigquery.py` (live ingestion against a temp dataset in the billing project; skips without `GCP_PROJECT_ID` + ADC) plus `examples/bigquery/verify.py` driven by CI against `bigquery-public-data.thelook_ecommerce` (gated on `GCP_PROJECT_ID` / `GCP_SA_KEY_B64` repo secrets) | `examples/bigquery/` (no Docker — managed service) |
| **MotherDuck** | `tests/integration/test_integration_motherduck.py` (DuckDB's suite over the Postgres endpoint, in a database of the run's own; skips without `SLAYER_MOTHERDUCK_TOKEN`, `SLAYER_MOTHERDUCK_REGION` and `SLAYER_MOTHERDUCK_DATABASE`) | — (managed service) |

A filter whose predicate can hold on a null-extended related row (`customers.tier = 'gold'
or orders.status = 'ok'`) renders its semi-join from a one-row derived table
carrying the outer keys — supported on Postgres, SQLite, DuckDB and MySQL 8.0.14+, and on MariaDB, where each
related join reads the outer keys in its `ON` instead;
ClickHouse, BigQuery and older MySQL reject it with the engine's own error.

On a Postgres datasource whose URL names `asyncpg`, a column-type probe gets no exact-numeric scale from the driver, so a `NUMERIC` result column is typed `Float` (named `numeric`), even at scale 0.

BigQuery CI coverage has two layers, both in the `bigquery-example` job of
`.github/workflows/ci.yml`: the example's `verify.py` exercises query
execution against the public dataset (basic projection, joins, time-grain
dimensions, and the cardinality / sum-of-grouped-equals-total invariants),
and `test_integration_bigquery.py` exercises live schema ingestion — creating
a temporary dataset with table/column/dataset descriptions in the billing
project, asserting comment import and idempotent re-ingest semantics, then
deleting it. The service account therefore needs dataset create/delete rights
in the billing project (e.g. `roles/bigquery.user`), not just `jobUser`.

BigQuery and Snowflake bill per query, so on a pull request their CI jobs run
only on the first push, on the push that archives the PR's OpenSpec change,
and after a failed run (`.github/workflows/expensive-job-gate.yml`). Every push
to `main` runs them.

[List fields](concepts/filters.md#list-fields), the list functions and `collect` run on Postgres, DuckDB, BigQuery, Snowflake, ClickHouse, Trino, Presto, Spark and Databricks, and fail at plan time on SQLite, MySQL, MariaDB, SQL Server, Redshift and Oracle. `ARRAY_AGG` runs on Postgres, DuckDB, Snowflake, Trino, Presto, Spark and Databricks; ClickHouse and BigQuery also refuse it, since their lists cannot hold its NULLs.
On ClickHouse, an element filter on a list reached through a relationship, like any filter across a to-many hop, needs server 25.4 or later, while a list field of the query's own dataset filters on every version. A filter across a to-many hop in a query that also reads a list's elements needs 25.8 or later. A dataset filter that reads a joined dataset across a hop not proven to-one also needs 25.4 or later.

## Tier 2 — code-covered

Code-covered; Spark also runs the live suite every Tier-1 database runs (see [Spark caveats](#spark-caveats)).

Redshift, Athena (its own type, generating Presto's SQL), Databricks, Spark. Every one
but Redshift connects from typed fields with an install extra; see [Datasources](configuration/datasources.md#tier-2-with-an-install-extra).

Athena translates the portable library as Presto does; Spark translates the whole library, and Databricks generates Spark's SQL (tested by emission only) without `current_time()`; Redshift translates only `LIKE` / `ILIKE`, `trim` / `ltrim` / `rtrim`, `replace`, `strpos` / `instr`, `greatest` and `least` (see [below](#portable-library-support)).

## Read-only connections

SLayer only reads your data. Its default SQL client sends only statements it can classify as reads
(see [SQL Clients](configuration/sql-clients.md#the-contract)), and on every backend below that
allows it, the database itself refuses writes on the connections SLayer opens, sync and async alike;
an engine you pass to a client keeps its own settings.

| Backend | Read-only | How |
|---|---|---|
| **SQLite** (file) | Yes | `PRAGMA query_only = ON` on every connection, covering attached and temporary databases |
| **DuckDB** (file) | Yes | The file is opened `read_only` |
| **SQLite / DuckDB** (in memory) | No | Stays writable |
| **Postgres** | Yes | `default_transaction_read_only` from connection start (psycopg, psycopg2, asyncpg, pg8000), kept alongside the URL's own `options`; on a `transaction_pooler` datasource each transaction begins `READ ONLY` instead. Other drivers are refused |
| **MySQL / MariaDB** | Yes | The session is made read-only by the connection's `init_command`; a URL that sets its own `init_command` is refused |
| **ClickHouse** | Yes | Each request carries `readonly = 2` when the user's own level is 0; a user at 1 or 2 is already read-only. Only the `clickhouse+http` driver is accepted |
| **Oracle** | Yes | From 23ai the session is read-only from connection start (`ALTER SESSION SET READ_ONLY = TRUE`); before 23ai each transaction begins `SET TRANSACTION READ ONLY`, one extra request per transaction; there a DDL statement, which Oracle commits implicitly, ends that transaction and is not refused by the database, nor is a later write in the same transaction |
| **MotherDuck** | Yes | Each transaction begins `READ ONLY` (the endpoint has no session read-only mode), so each statement costs a transaction start and end as well. Only psycopg is accepted |
| **SQL Server, Snowflake, BigQuery, Trino, Presto, Athena, Databricks, Spark** | No | No connection-level read-only mode |
| **Redshift** | No | Not yet |

A local SQLite or DuckDB file that does not exist is refused rather than created. A database that
rejects the read-only setting fails the connection with its own error.

## Portable library support

Each database runs a [portable library function](concepts/references.md) only where SLayer translates it for that database; anywhere else the query fails at plan time naming the function and the database (express the computation in a field's entry for that database's dialect instead). `TRY_CAST` also covers comparing or computing text with numbers, which reads through it, and the regex and JSON operators (`~`, `->>`, …) share their function's row.

| Function | Postgres | DuckDB | SQLite | MySQL | MariaDB | ClickHouse | SQL Server | Trino | Presto | Snowflake | BigQuery | Redshift | Databricks | Spark | Oracle |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| `acos` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |
| `ascii` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |
| `asin` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |
| `atan` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |
| `atan2` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |
| `cbrt` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |
| `chr` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |
| `concat_ws` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |
| `contains` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |
| `cos` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |
| `current_time` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | — | ✓ | ✓ |
| `degrees` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |
| `div` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |
| `ends_with` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |
| `greatest` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `ilike` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `instr` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `json_value` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |
| `least` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `left` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |
| `like` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `lpad` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |
| `ltrim` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `pi` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |
| `radians` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |
| `regexp_count` | ✓ | ✓ | ✓ | — | — | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |
| `regexp_extract` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |
| `regexp_like` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |
| `regexp_replace` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |
| `repeat` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |
| `replace` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `reverse` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |
| `right` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |
| `rpad` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |
| `rtrim` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `sin` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |
| `split_part` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |
| `starts_with` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |
| `strpos` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `tan` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |
| `trim` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `try_cast` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | — | ✓ | ✓ | ✓ |

`regexp_count` of a pattern that can match the empty string (`'x*'`) runs only on Postgres; elsewhere it fails at plan time.

## Time of day

A [time of day](concepts/references.md#time-of-day) is the database's own microsecond time type on DuckDB, PostgreSQL, MySQL, SQL Server, Trino, Snowflake and BigQuery, its millisecond time type on Presto, and canonical text `HH:MM:SS.ffffff` on SQLite, where stored time text is read in any of the literal's forms, and on Spark, which has no `TIME` type before 4.1 and leaves it off by default from 4.1 (`spark.sql.timeType.enabled`). Oracle has no time type: a stored or literal time of day is an `INTERVAL DAY(0) TO SECOND(6)`, a computed one an `INTERVAL DAY TO SECOND`, and `INTERVAL DAY(0) TO SECOND(p)` columns ingest as `Time`.

On ClickHouse it needs server 25.6 or later: from 25.12 the query runs as written, on 25.6 to 25.11 SLayer sends `enable_time_time64_type = 1` with the statement (a `readonly = 1` user without that setting is refused), and an older or unknown server is refused before the query runs; computed values are `Time64(6)`.

MariaDB behaves as MySQL; Redshift keeps the `TIME` cast for the literal and the cast, Athena behaves as Presto, and every other Tier-2 database but Spark refuses `current_time()` and the parts of a time of day (Databricks also refuses the literal and the cast).

## Exact decimals

An [exact decimal](concepts/datasets.md#exact-decimals) is the database's own decimal type everywhere except SQLite, which holds it as decimal text computed by registered functions. On ClickHouse a decimal product is widened to `Decimal256` and a remainder's operands take one scale, and a fractional literal beside a decimal is written as a decimal (on BigQuery as `NUMERIC`). Trino, SQL Server, Oracle, Spark and Databricks cut fractional digits from a result whose precision would pass 38 digits, as their own decimal rules do; Presto fails such a result with its own `Decimal overflow` error.

## Presto limits

- Presto holds timestamps and times of day at millisecond precision: a literal, a cast string literal or a time point with a non-zero digit past the millisecond fails at plan time, and `date_part('epoch', …)` keeps milliseconds.
- A table's comment is imported only from a connector that keeps a `"<table>$properties"` table (Hive-family); column comments come from every connector.
- `offset` is emulated by numbering the rows, since a stock Presto server refuses `OFFSET`.

## How names compare

SLayer compares catalog, schema and table names the way the connected database does, so a spelling the database resolves to an existing table never reads as drift:

| Database | Names compared |
|---|---|
| Postgres, Oracle, ClickHouse | exactly |
| SQLite, DuckDB | ignoring the case of ASCII letters (`Shop` = `shop`, `Äpfel` ≠ `äpfel`) |
| MySQL | exactly with `lower_case_table_names=0`; database and table names lower-cased with `1` or `2` |
| Trino, Presto | lower-cased |
| Spark | database and table names lower-cased |
| SQL Server | database names by the server's collation, schema and table names by the current database's catalog collation (a contained database's own): ignoring case and accents where the collation does (kana type and width compare exactly) |
| Snowflake | exactly; case-folded when the session has `QUOTED_IDENTIFIERS_IGNORE_CASE` on |
| BigQuery | exactly, except a dataset created with `is_case_insensitive=TRUE`, whose own and tables' names are case-folded |
| every other database | exactly |

The setting is read from the connection on each ingest and drift check; where it cannot be read, names compare exactly.

## Identifier length limits

Some databases cap identifier length (Postgres is the tightest at 63 bytes, and
truncates over-limit names *silently*). SLayer's relationship-path aliases like
`orders.customers.regions.name` can exceed that on a deep chain, so any
over-limit alias is trimmed at emission to `<head>_<hash>_<tail>`. The same
trimming applies to internal query-generated identifiers (e.g. CTE column
aliases), while identifiers you write yourself pass through untouched. This does
**not** affect output column names — `response.data` / `response.columns` keep
the canonical dotted alias — but `response.sql` (and `dry_run` / `EXPLAIN`)
shows the trimmed form, so account for it if you introspect the SQL.

## Aggregation support

Most aggregations (`sum`, `avg`, `min`, `max`, `count`, `count_distinct`,
`sum_distinct`, `avg_distinct`, `count_distinct_approx`, `first`, `last`, `weighted_avg`) work on every
supported database. `count_distinct_approx` is dialect-aware (see
[below](#count_distinct_approx-by-dialect)) but always available — it falls
back to an exact `COUNT(DISTINCT)` where there's no native function.
`median`, `percentile`, `percentile_disc` (see [below](#discrete-and-approximate-percentiles-by-dialect)),
the variance/stddev family (`stddev_samp`,
`stddev_pop`, `var_samp`, `var_pop`), and the paired statistics
(`corr`, `covar_samp`, `covar_pop`) need dialect-specific handling
because no standard syntax works everywhere:

| Engine | `median` | `percentile(p=...)` | `stddev_*` / `var_*` | `corr` / `covar_*` (`other=...`) | `collect` | How |
|---|---|---|---|---|---|---|
| Postgres | yes | yes | yes | yes | yes | Native `PERCENTILE_CONT(p) WITHIN GROUP (ORDER BY x)`, native `STDDEV_*`/`VAR_*`/`CORR`/`COVAR_*`. |
| DuckDB | yes | yes | yes | yes | yes | sqlglot rewrites ordered-set percentiles to `QUANTILE_CONT`. Native `STDDEV_*`/`VAR_*`/`CORR`/`COVAR_*` (sqlglot may emit `VARIANCE` for `var_samp`). |
| SQLite | yes | yes | yes | yes | **no** | Python aggregate UDFs registered on every connection — see "SQLite caveats" below. |
| ClickHouse | yes | yes | yes | yes | yes | The exact `quantileExactInclusive(p)(x)`, NULL over no values; native `stddev_*`/`var_*`/`corr`/`covar*` (camelCase variants emitted by sqlglot for `var_samp`). |
| Snowflake | yes | `PARTITION BY` only | `PARTITION BY` only | yes | yes | Native `MEDIAN`, `PERCENTILE_CONT(p) WITHIN GROUP`, `STDDEV_*`/`VAR_*`/`CORR`/`COVAR_*`. No native `LOG10` or `LOG2`; both render as `LOG(base, x)`. |
| MySQL | yes | yes | yes | **no** | **no** | `MEDIAN`/`PERCENTILE_CONT` interpolate over `ROW_NUMBER`/`COUNT` windows in a subquery. No native `CORR`/`COVAR_*` and no Python-UDF mechanism — SLayer raises `NotImplementedError` for those. `STDDEV_SAMP`/`STDDEV_POP`/`VAR_SAMP`/`VAR_POP` are native on MySQL. |
| SQL Server (T-SQL) | yes | yes | yes | yes (decomposed) | **no** | T-SQL's `PERCENTILE_CONT` is window-only: SLayer computes it per row in a subquery and regroups. Native `STDEV`/`STDEVP`/`VAR`/`VARP` (slayer renames the canonical `STDDEV_*`/`VAR_*` names at emit time). `CORR`/`COVAR_*` use the same variance-decomposition formula as MySQL (`cov(x,y) = (var(x+y) − var(x) − var(y)) / 2`, `corr = cov / (stddev(x) · stddev(y))`). |
| Trino, Presto | yes | yes | yes | yes | yes | `MEDIAN`/`PERCENTILE_CONT` interpolate over `ROW_NUMBER`/`COUNT` windows in a subquery, exactly. Native `STDDEV_*`/`VAR_*`/`CORR`/`COVAR_*`. |
| Oracle | yes | yes | yes | yes | **no** | Native `MEDIAN`, `PERCENTILE_CONT(p) WITHIN GROUP`, `STDDEV_SAMP`/`STDDEV_POP`/`VAR_SAMP`/`VAR_POP` (spelled so: Oracle's own `VARIANCE` and `STDDEV` are 0 over one row) and `CORR`/`COVAR_*`. |
| Spark / Databricks | yes | yes | yes | yes | yes | The exact `PERCENTILE(x, p)`. Native `STDDEV_*`/`VAR_*`/`CORR`/`COVAR_*`. |
| BigQuery | yes | yes | yes | yes | yes | BigQuery's `PERCENTILE_CONT` is analytic-only: SLayer computes it per row in a subquery and regroups. Native `STDDEV_SAMP`/`STDDEV_POP`/`VAR_SAMP`/`VAR_POP`/`CORR`/`COVAR_SAMP`/`COVAR_POP` (sqlglot may emit `VARIANCE` for `var_samp`). |

`median` and `percentile` are exact on every database above, on groups of any size.

### Discrete and approximate percentiles by dialect

`percentile_disc(x, p)` returns an observed value of any ordered type, exactly; `percentile_approx(x, p)` uses the
database's own approximate percentile where one takes any fraction, else the exact `percentile`, and is a float
everywhere.

| Engine | `percentile_disc` | `percentile_approx` |
|---|---|---|
| Postgres | `PERCENTILE_DISC(p) WITHIN GROUP (ORDER BY x)` | `percentile` (exact) |
| Snowflake | `PERCENTILE_DISC(p) WITHIN GROUP (ORDER BY x)` over a number, the ranked subquery otherwise | `APPROX_PERCENTILE(x, p)` |
| DuckDB | `QUANTILE_DISC` | `APPROX_QUANTILE(x, p)` |
| SQLite | the `percentile_disc(x, p)` UDF | `percentile` (exact) |
| MySQL / Trino / ClickHouse / Spark / Databricks | the value ranked ⌈p·n⌉ over `ROW_NUMBER`/`COUNT` windows in a subquery | exact on MySQL; `approx_percentile(x, p)` on Trino; `quantile(p)(x)` on ClickHouse; `percentile_approx(x, p)` on Spark and Databricks |
| SQL Server (T-SQL) | windowed `PERCENTILE_DISC` over a number, the ranked subquery otherwise | `APPROX_PERCENTILE_CONT(p) WITHIN GROUP (ORDER BY x)` |
| BigQuery | analytic `PERCENTILE_DISC(x, p)` per row, regrouped | `percentile` (exact) |
| Oracle | `PERCENTILE_DISC(p) WITHIN GROUP (ORDER BY x)` | `APPROX_PERCENTILE(p) WITHIN GROUP (ORDER BY x)` |

### `count_distinct_approx` by dialect

`count_distinct_approx` emits each database's native approximate-distinct
function where one exists, and falls back to an **exact** `COUNT(DISTINCT)`
where it does not. The fallback is exact (more accurate, never approximate),
so results are always at least as precise as requested. The per-dialect
mapping lives in `SqlDialect.build_approx_count_distinct`.

| Engine | Emitted SQL |
|---|---|
| DuckDB / Spark / Databricks | `approx_count_distinct(x)` |
| ClickHouse | `uniq(x)` |
| BigQuery / Snowflake / SQL Server (T-SQL) / Oracle | `APPROX_COUNT_DISTINCT(x)` |
| Trino / Presto | `approx_distinct(x)` |
| Redshift | `APPROXIMATE COUNT(DISTINCT x)` |
| Postgres / SQLite / MySQL | `COUNT(DISTINCT x)` (exact fallback) |

### SQLite caveats

SQLite has no table or column comments, so ingestion imports no descriptions
there (every other Tier 1 database's comments are imported — see
[Ingestion — Comments and descriptions](concepts/ingestion.md#comments-and-descriptions)).

SQLite has a much smaller built-in math/stat catalog than the other supported
engines. SLayer registers Python aggregate and scalar UDFs on every new SQLite
connection via SQLAlchemy's `connect` event (see
`slayer/sql/dialects/sqlite.py`). An asynchronous SQLite driver cannot take them, so a
`sqlite+aiosqlite://` URL is refused with an `UnsupportedDriverError`; use `sqlite://`.

**Aggregate UDFs:**

- `median(x)` — 1-arg, average of the two middle values for even N.
- `percentile_cont(x, p)` — 2-arg, linear interpolation (matches Postgres).
- `percentile_disc(x, p)` — 2-arg, smallest value v with `cume_dist(v) >= p`.
- `stddev_samp(x)` — sample stddev; NULL when N ≤ 1 (matches Postgres).
- `stddev_pop(x)` — population stddev; NULL at N=0, 0 at N=1.
- `var_samp(x)` — sample variance; NULL when N ≤ 1. Also registered as
  `variance(x)` because sqlglot rewrites `var_samp` → `VARIANCE` on SQLite.
- `var_pop(x)` — population variance; NULL at N=0, 0 at N=1. Also registered
  as `variance_pop(x)` (same sqlglot rewrite reason).
- `corr(x, y)` — Pearson correlation. NULL when fewer than 2 non-null pairs
  OR either side has zero variance. NULL pairs are skipped entirely.
- `covar_samp(x, y)` — sample covariance (Bessel-corrected); NULL when N ≤ 1.
- `covar_pop(x, y)` — population covariance; NULL at N=0, 0 at N=1. NULL
  pairs are skipped for both covariance variants.

**Scalar UDFs:**

- `ln(x)`, `log10(x)`, `log2(x)`, `exp(x)`, `sqrt(x)` — single-arg, registered on **every** SQLite version (overriding ≥3.35's built-ins).
- `log(B, X)` — base-first 2-arg logarithm (log_B(X)), registered on **every** SQLite version, in the same argument order as SQLite ≥3.35's built-in and Postgres's `LOG(b, x)`.
- `pow(x, n)` and `power(x, n)` — both spellings registered (sqlglot may emit
  either).
- The portable library's own `slayer_*` functions: `slayer_like_glob`, `slayer_regexp_like` / `_extract` / `_replace` / `_count`, `slayer_try_cast`, `slayer_date_add`, `slayer_lpad` / `_rpad` / `_reverse` / `_repeat` / `_split_part` / `_concat_ws`, `slayer_trunc` (one and two arguments), `slayer_fmod`, `slayer_pi`, `slayer_cbrt`, `slayer_radians`, `slayer_degrees` and the trigonometric `slayer_sin` … `slayer_atan2`.

NULL inputs return NULL on every UDF, and so do math-domain inputs (`ln(0)`,
`sqrt(-1)`, `pow(0, -1)`), as on every database (overflow still raises).
A Mode-B `LIKE` renders as `GLOB slayer_like_glob(…)` and `ILIKE` as SQLite's own case-insensitive `LIKE`, so dry-run SQL that uses the library runs only on a connection with these functions registered, not on a plain `sqlite3` one.

These are registered automatically as long as connections go through
`SlayerSQLClient` (which uses the cached SQLAlchemy engine). If you open a
SQLite connection directly outside SLayer, the UDFs will not be available —
import and call the registration helper manually if you need them:

```python
from slayer.sql.dialects.sqlite import register_sqlite_udfs
register_sqlite_udfs(connection)
```

### MySQL caveats

MySQL has no `PERCENTILE_CONT`, `PERCENTILE_DISC` or `MEDIAN`: SLayer ranks each group's values with `ROW_NUMBER` and `COUNT` windows in
a subquery and interpolates between the two ranks either side of the requested percentile, exactly. It has no native `CORR` or `COVAR_SAMP` /
`COVAR_POP` and no Python-UDF mechanism (UDFs are loadable C `.so` files requiring server-side install); SLayer raises
`NotImplementedError` for those at SQL generation time.

**String-literal escaping** (`{variable}` substitution and generated SQL
generally) assumes MySQL's **default** `sql_mode` where a backslash escapes
the following character. A server running with `sql_mode=NO_BACKSLASH_ESCAPES`
treats backslash as an ordinary char; SLayer's entire sqlglot-based MySQL
emission — not just variable substitution — assumes that mode is off, so
backslash-bearing string values are not supported on such servers.

**Version gates.** SLayer reads `VERSION()` when a query needs it: the regex functions and `~` operators, and `TRY_CAST` to a number (so comparing or computing text with numbers), need MySQL 8.0, and `json_value` 8.0.21; an older server fails at plan time, and an unreadable version emits the SQL and lets the server decide.

**MariaDB** renders as MySQL, with its own translations where the engines differ: regex runs on MariaDB's PCRE, case-sensitive unless the query asks otherwise whatever the column's collation; `regexp_count` is refused, as on MySQL; MySQL's version gates do not apply, and `INTERSECT` / `EXCEPT` run natively from 10.5, emulated below it or when the version cannot be read; a JSON column ingests as text.

### SQL Server (T-SQL) caveats

Under a query `time_zone`, zones map to Windows zone names by CLDR 49; `America/Vancouver`, `America/Edmonton` and `America/Winnipeg` map to the 2026 Windows zones British Columbia, Alberta and Manitoba Standard Time, which a host needs the Windows time zone update to resolve.

T-SQL has `STDEV`/`STDEVP`/`VAR`/`VARP` (not `STDDEV_SAMP`/`STDDEV_POP`/
`VAR_SAMP`/`VAR_POP`); sqlglot's tsql transpiler emits incorrect names like
`VAR_SAMP` and `VARIANCE_POP`, so the T-SQL dialect overrides the canonical
spellings via `Anonymous` rewrites in `slayer/sql/dialects/tsql.py`.

`CORR`/`COVAR_SAMP`/`COVAR_POP` are derived from variance:
`cov(x, y) = (var(x + y) − var(x) − var(y)) / 2`,
`corr = cov / (stddev(x) · stddev(y))`. The decomposition is shared with
MySQL via `_build_covar_decomposition` in `slayer/sql/dialects/base.py`.

`MEDIAN` doesn't exist, and `PERCENTILE_CONT` in T-SQL is a window function only — there is no `WITHIN GROUP`
aggregate form. SLayer computes both per row as `PERCENTILE_CONT(p) WITHIN GROUP (ORDER BY x) OVER (PARTITION BY
<grouping keys>)` in a subquery and regroups it.

Other T-SQL specifics surfaced by the dialect:

- `DATETRUNC(unit, col)` for time-grain dimensions (SQL Server 2022+ —
  earlier versions don't have `DATETRUNC` and aren't supported).
- `DATETRUNC(iso_week, col)` for Monday-aligned week truncation —
  `@@DATEFIRST`-independent so the bucketing is deterministic.
- `DATEADD(unit, n, col)` for time-shift arithmetic — T-SQL has no
  `INTERVAL` literal.
- Bracketed `[ident]` quoting — `<dataset>.<field>` SLayer aliases get
  mangled to `<dataset>___<field>` at emit and decoded back on result-row
  keys (mirror of the BigQuery `___` mangling).
- Native `LOG10`, no native `LOG2` (`log2(x)` falls through to the
  canonical 2-arg `LOG(2, x)` form).
- **Version gates.** `greatest` / `least` need SQL Server 2022 and the regex functions 2025; SLayer reads `SERVERPROPERTY('ProductMajorVersion')`, fails an older server at plan time, and emits the SQL when the version is unknown.
- **`json_value`.** On 2022 or later (and an unknown version) a scalar over 4,000 characters fails the query with SQL Server's truncation error; before 2022 it reads as NULL, and so does a document that is itself a scalar (`"x"`).

### Postgres caveats

`TRY_CAST`'s NULL for an unconvertible value, the text-to-number coercion that reads through it, and `json_value`'s NULL for malformed JSON need Postgres 16 (`pg_input_is_valid`); on an older or unknown server they are a plain cast, so one bad row fails the query.

`regexp_count` needs Postgres 15; an older server fails at plan time.

`ANY_VALUE` also needs Postgres 16; on an older or unknown server SLayer reads `mode() WITHIN GROUP`, which needs a sortable type, so a `json`, `xml` or geometric value there fails the query.

### ClickHouse caveats

`JSON` and `Object` columns are read natively by `json_value` through their ingested `db_type` (from `system.columns`), so datasets ingested before that need a re-ingest.

ClickHouse has no NULL `Array`, `Map`, `Tuple`, `Nested`, `Variant` or `Dynamic` value, so in a [joined population](concepts/queries.md#joined-population) a row an outer join pads reads such a field as its empty value (`[]`, `{}`) where other databases read NULL.

Under a query `time_zone`, a converted timestamp is a `DateTime64(6, zone)` instant, so adding hours or minutes across a DST transition adds elapsed time (01:30 + 1 hour on a spring-forward day gives 03:30, where Postgres or DuckDB give 02:30), and in a repeated hour a `civil` wall clock equals only one of the two instants that read as it.

### Snowflake caveats

Snowflake is a fully managed cloud warehouse — no Docker, no local instance.
The integration suite skips by default unless `~/.snowflake/connections.toml`
contains a profile named `slayer_test` (override with
`$SLAYER_SNOWFLAKE_CONNECTION`). See [Datasources →
Snowflake](configuration/datasources.md#snowflake) for connection setup.

- **`LIMIT 0` type probes still compile.** SLayer infers column types via
  `LIMIT 0` wrapper queries. Snowflake compiles those — consuming a small
  amount of warehouse compute — even though no rows are returned. A future
  `DESCRIBE QUERY`-based probe would skip this; not yet implemented.
- **Identifier casing.** Snowflake stores unquoted identifiers in uppercase
  but resolves them case-insensitively. sqlglot's snowflake dialect emits
  bare lowercase identifiers, which therefore resolve correctly against
  uppercase storage. **Mixed-case** names like `"Revenue"` get double-quoted
  by sqlglot and become case-sensitive — they must match the stored case
  exactly. A table or schema name holding `$` (`ORDERS$HIST`) is stored unquoted in lower case
  (`sales.orders$hist`), as Snowflake and Oracle fold it.
- **Declarative FK constraints are surfaced.** Unlike ClickHouse / BigQuery,
  Snowflake exposes its (non-enforced) FK metadata via the Inspector. Auto-
  ingestion discovers relationships like Postgres / MySQL / SQLite.
- **Untyped `ARRAY` columns.** Ingestion infers their element type from a sample of each column's `TYPEOF`s, one query per untyped `ARRAY` column, and `json_value` reads a `VARIANT`, `OBJECT` or `ARRAY` column natively.
- **No native LOG10 or LOG2.** `log10(x)` and `log2(x)` in a field's dialect entry fall
  through to the canonical 2-arg `LOG(10, x)` / `LOG(2, x)` form; the rest of
  the math / statistical functions are native.

### Trino caveats

The live suite runs against the `memory` catalog in a `trinodb/trino` container.
Set `database: <catalog>/<schema>` (e.g. `memory/default`) on the datasource.

- **Exact `median` / `percentile` / `percentile_disc`.** Trino has no exact `PERCENTILE_CONT` or `PERCENTILE_DISC`:
  SLayer ranks each group's values with `ROW_NUMBER` and `COUNT` windows in a subquery, as on MySQL.
- **No FK introspection.** Trino connectors expose no foreign keys, so
  auto-ingestion discovers no relationships; hand-declare `DatasetRelationship`s. Table and column
  comments are imported.
- **Statement timeout.** SLayer sends the timeout as the `query_max_run_time`
  session property with the query itself and restores your own value afterwards.
- **`timestamp with time zone`** ingests as `DateTimeTz`, and truncation follows the
  client session's time zone.
- **HTTPS.** SLayer connects over HTTPS whenever the URL carries credentials
  (a password, `access_token`, `cert` + `key`, or `externalAuthentication`);
  `?http_scheme=http` or `?http_scheme=https` overrides. The HTTPS path is
  unit-tested only — the live suite runs without TLS.
- **Cross-catalog joins.** Datasets on one Trino datasource may join tables from
  different catalogs by catalog-qualifying the `source` (e.g. `postgresql.public.customers`).

### Oracle caveats

The live suite runs on Oracle 18c XE (standing in for 19c, which has no free image), 21c XE and 23ai Free, one CI job
each, nightly and by hand. Servers before 18c connect, untested. SLayer reads the server's release once per connection
and emits the form each release accepts; on an unknown release (a dry run) it emits the form every release accepts.

- **No empty string.** Oracle stores and computes no `''`: a `''` input is NULL, and a function or operator whose
  Postgres value is `''` (`replace('aaa', 'a', '')`, `split_part` past the last field) yields NULL. `||` and `concat`
  yield NULL when an operand is NULL, `concat_ws` skips NULL arguments, and `code = ''` matches no row.
- **Booleans before 23ai** are 1 and 0: a predicate read as a value is a `CASE`, a `Boolean` field over a `NUMBER`
  column is read as `= 1`, and results return booleans. From 23ai booleans are native.
- **Release gates.** Before 21c, `ANY_VALUE` reads `MIN`, `INTERSECT ALL` / `EXCEPT ALL` are emulated, and a
  conversion-error cast to a number in a `WHERE` or `JOIN … ON` reads through a scalar subquery (18c's session dies
  evaluating one there). Before 23ai `VALUES` and `FILTER` are rewritten.
- **Names and `FROM`.** Every name in the emitted SQL that Oracle cannot read unquoted, such as `_outer`, is quoted
  exactly as written, and a `SELECT` without a `FROM` reads `FROM (SELECT 1 AS "__slayer_one" FROM SYS.DUAL)`.
- **`DATE` holds a time of day.** A `DATE` column ingests as `DateTime`; a `Date` field over one returns its day.
- **Doubles are `BINARY_DOUBLE`.** Oracle's `DOUBLE PRECISION` is a decimal `FLOAT(126)`, so a `Float` value is cast
  to `BINARY_DOUBLE`, and a floating-point tie rounds away from zero as everywhere.
- **Text casts** to a date or timestamp read ISO text by an explicit format, never the session's NLS format; a name
  holding `"` is encoded in the SQL (an Oracle identifier cannot hold one).
- **`reverse`** reads its text as UTF-16 bytes, so text over about 1,000 characters fails with ORA-06502.
- **Statement timeout.** Oracle has no session timeout: SLayer cancels an over-time statement itself. Before 21c the
  server never acknowledges the cancel, so the call fails at its timeout plus the connect limit and the connection is
  discarded.
- **Lists, the list functions, `collect` and `ARRAY_AGG`** fail at plan time: Oracle cannot key or compare a
  collection.
- **No `WITH RECURSIVE`.** Sequences (time spines) are `CONNECT BY LEVEL` row generators.

### Spark caveats

The live suite runs against the Spark Thrift server of `apache/spark:3.5.10` and `apache/spark:4.3.0`, the newest
patch of each line; Databricks shares Spark's SQL, tested by emission only.

- **The Thrift server.** SLayer connects through impyla to a Spark Thrift server, the endpoint it supports.
- **ANSI mode.** Spark 3.5 has `spark.sql.ansi.enabled` off by default and Spark 4 on; SLayer's SQL returns the same
  values under either setting and sets no session option but the statement timeout. An author's own `CAST` and an
  overflow keep the server's behaviour: a decimal overflow is NULL on Spark 3.5 and an error on Spark 4.
- **Statement timeout.** SLayer sets `spark.sql.thriftServer.queryTimeout` once per connection and again only when
  the value changes. Databricks keeps its own behaviour.
- **Time of day as text.** Spark has no `TIME` type before 4.1 and leaves it off by default from 4.1
  (`spark.sql.timeType.enabled`), so a time of day is canonical text `HH:MM:SS.ffffff` whatever that setting; a
  `Time` field reads a text column, and text naming no time of day fails the query.
- **Time zones.** A `TIMESTAMP` or `TIMESTAMP_LTZ` column is an instant and ingests as `DateTimeTz`; a stored
  `DateTime` field with `db_type: TIMESTAMP` keeps its type until re-ingested, and still converts as an instant.
  SLayer's own naive timestamps are `TIMESTAMP_NTZ`, and a converted value does not depend on the session's time
  zone. Databricks refuses zone conversion.
- **Changed values.** `median` and `percentile` were approximate before this release and are exact now; day and
  sub-day time buckets were NULL and are now their bucket start.
- **No dotted database names, no JSON type.** Spark refuses a database name holding a dot, and has no JSON column type
  (Spark 4's `VARIANT` is not read natively). `json_value` fails at plan time on a path key holding a quote, a
  bracket or `?`, which `get_json_object` cannot address on every Spark version.
- **No keys.** The metastore records no primary or foreign keys, so hand-declare `DatasetRelationship`s.

### BigQuery caveats

BigQuery is a fully managed cloud warehouse — no Docker, no local instance.
CI runs the example's `verify.py` against `bigquery-public-data.thelook_ecommerce`,
gated on `GCP_PROJECT_ID` and `GCP_SA_KEY_B64` repo secrets (forks without
them skip cleanly). Auth via Google Application Default Credentials
(`$GOOGLE_APPLICATION_CREDENTIALS` pointing at a service-account JSON key,
plus `$GCP_PROJECT_ID` for billing). The `bigquery://` driver requires the
`motley-slayer[bigquery]` extra.

- **No FK introspection.** BigQuery exposes no foreign-key metadata via
  `INFORMATION_SCHEMA`, so auto-ingestion cannot discover relationships. Hand-declare
  `DatasetRelationship`s on the dataset.
- **Descriptions ARE imported.** Auto-ingestion maps BigQuery column
  descriptions → `DatasetField.description`, table descriptions →
  `SlayerDataset.description`, and the dataset description → the datasource's
  `description` (fill-if-empty; see
  [Ingestion — Comments and descriptions](concepts/ingestion.md#comments-and-descriptions)).
- **Dotted alias mangling.** BigQuery rejects column names containing `.`
  (output schema names must match `[A-Za-z_][A-Za-z0-9_]*`), so SLayer
  rewrites `<dataset>.<field>` aliases (`orders._count`,
  `orders.products.category`) to `<dataset>___<field>` at emit time and
  reverses the mapping on result rows. The triple-underscore separator is
  distinct from `__` (used by the query-backed virtual-dataset wrap for cross-dataset leaf
  flattening), so the two encodings never collide. In a field's dialect entry,
  fully-qualified table paths must be backticked per-segment
  (`` `project`.`dataset`.`table` ``) — a single backticked dotted path of
  word-only segments (`` `my_dataset.my_table` ``) would false-positive
  mangle.
- **No `MEDIAN` aggregate; `PERCENTILE_CONT` is analytic-only.** SLayer computes both per row as
  `PERCENTILE_CONT(x, p) OVER (PARTITION BY <grouping keys>)` in a subquery and regroups it.
- **SLayer timestamps are `DATETIME`.** `now()`, timestamp literals, `TRY_CAST(… AS TIMESTAMP)`, `json_value(… RETURNING TIMESTAMP)` and the date functions produce naive `DATETIME` values (UTC wall clock), and a `TIMESTAMP` column, which ingestion types `DateTimeTz` (a stored `DateTime` field with `db_type: TIMESTAMP` loads as one), reads as its UTC wall clock without a query `time_zone` everywhere except as a direct comparison operand, where it stays bare (keeping partition pruning) and the other side is cast to `TIMESTAMP`.
- **A NULL list is an empty list.** BigQuery stores a `NULL` `REPEATED` value as `[]`, so `length` returns 0, `IS NULL` is false and `count(list)` counts it where other databases see `NULL`.
- **Graph measures.** A dataset whose source is exactly `SELECT * FROM GRAPH_EXPAND('<graph>')`, optionally with the
  arguments `start_node => '<label>'` and `flatten_results => TRUE`, evaluates `AGG(source.measure)` metrics with
  BigQuery's own `AGG`, exact under joins; statements reading `GRAPH_EXPAND` run
  with cached results disabled. See [engine compliance](interfaces/engine-compliance.md).
- **No native EXPLAIN.** BigQuery has no SQL-level `EXPLAIN`, so `engine.execute(..., explain=True)` raises
  `ExplainUnsupportedError` (a `ValueError`); use `dry_run=True` to see the SQL.

### MotherDuck caveats

MotherDuck (type `motherduck`) connects to MotherDuck's Postgres endpoint and generates DuckDB's SQL, so it behaves as
DuckDB wherever this page names DuckDB, and its column on the tables on this page is DuckDB's. The differences:

- **Statement timeout.** The endpoint enforces none, so SLayer cancels an over-time statement itself.
- **Read-only transactions.** Each statement runs in a transaction that begins `READ ONLY` (see
  [Read-only connections](#read-only-connections)).
- **Nested values.** The endpoint sends a `STRUCT`, `MAP` or nested list as text, so a result holding one costs a
  second request, a `DESCRIBE` of the statement reading its column types, and returns the value DuckDB returns. A
  `UNION` value, whose text does not say its member, and a nested value holding an `INTERVAL`, `BLOB`, `BIT`, `JSON`
  or time-zoned value fail with `UnreadableResultValueError`.

## Window functions

Every Tier 1 database runs Ossie's [window functions](concepts/expressions.md#sql-window-functions-over) — the
ranking and offset functions and the windowed `SUM`, `COUNT`, `AVG`, `MIN`, `MAX`, `STDDEV` / `VARIANCE` family —
with no frame or Ossie's frame forms; where a database lacks one, SLayer writes an exact equivalent:

- **NULL placement** is stated on every order item: `NULLS FIRST` / `NULLS LAST` where the database has the clause,
  a `CASE WHEN x IS NULL THEN 1 ELSE 0 END` key before the item on MySQL and SQL Server, and on BigQuery under a
  `RANGE` frame, where Ossie's placement differs from theirs. A `RANGE` frame with an offset takes only one order key,
  so there such an item is refused unless its stated placement is the database's own.
- **SQL Server** has no `NTH_VALUE`: SLayer rewrites it over the default frame, `ROWS` / `RANGE BETWEEN UNBOUNDED
  PRECEDING AND CURRENT ROW` and `ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING`, and refuses it over any other frame.
- **ClickHouse** has no `CUME_DIST` (written as two counts); its `LAG` / `LEAD` read the whole partition, a sample
  statistic over one row is NULL rather than NaN, and `COUNT(x)` sums non-NULL flags.
- **SQLite** runs the statistics through its window-capable SLayer functions.
- **Snowflake** refuses `LAST_VALUE` over the running `RANGE` frame (the default with an `ORDER BY`), `FIRST_VALUE`
  over `RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING` and `NTH_VALUE` under most `RANGE` frames. SLayer computes
  these exactly over each row's peers, or, for a running `NTH_VALUE`, over the whole partition once the frame holds
  `n` rows. It refuses `NTH_VALUE` over any other `RANGE` frame except the whole partition. A ranking, offset or
  value function, or a frame, in a window with no `ORDER BY` orders by a constant.
- **BigQuery** refuses a window with no `ORDER BY` for a ranking function other than `ROW_NUMBER`, an offset or value
  function, or a `ROWS` frame other than the whole partition. Such a window raises a `WindowFunctionError`. A
  `RANGE` frame there reads the whole partition, so SLayer drops it.
- **Oracle** refuses a ranking or offset function, or a frame, in a window with no `ORDER BY`: SLayer orders it by a
  constant. Its `NULLS FIRST` / `NULLS LAST` are native.

`COUNT(DISTINCT …)`, `MEDIAN` and `PERCENTILE_CONT` under `OVER` run where the database windows them and are refused
with a `WindowFunctionError` elsewhere:

| Engine | `COUNT(DISTINCT …) OVER` | `MEDIAN(…) OVER` | `PERCENTILE_CONT(…) OVER` |
|---|---|---|---|
| DuckDB | yes | yes | yes (as `quantile_cont`) |
| Snowflake | yes | yes | yes |
| Oracle | `PARTITION BY` only | `PARTITION BY` only | `PARTITION BY` only |
| Spark, Databricks | refused | yes | yes (as the exact `percentile`) |
| SQLite, Postgres, MySQL, ClickHouse, SQL Server, Trino, BigQuery | refused | refused | refused |

## Adding a new dialect

1. Subclass `SqlDialect` (`slayer/sql/dialects/base.py`), setting `sqlglot_name` and
   `ds_type_aliases`.
2. Import the subclass in `slayer/sql/dialects/__init__.py`.
3. Register it in `_ALL_DIALECTS`, or in `_DS_TYPE_ONLY_DIALECTS` when it shares another
   dialect's `sqlglot_name` (as MariaDB does). Otherwise it silently overwrites that
   dialect's entry in `_BY_SQLGLOT_NAME`.
4. Add tests to `tests/dialects/test_multi_dialect_generation.py`.
