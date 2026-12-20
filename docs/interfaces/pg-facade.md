# SQL API

SLayer's SQL API speaks the
[Postgres wire protocol](https://www.postgresql.org/docs/current/protocol.html) on port **5145** by default (REST is
5143, Flight SQL is 5144). Any tool with a Postgres connector — Metabase, Superset, Tableau, Power BI, `psql`,
`psycopg`, `asyncpg` — connects to SLayer as if it were a Postgres database.

Every data statement it receives is a [SLayer SQL](slayer-sql.md) statement, read and run exactly as
`execute_slayer_sql` runs it. The endpoint is **read-only**.

## Quick start

Each command below was run against the bundled demo; the output shown is what it printed.

**1. Start the server.**

```bash
slayer pg-serve --demo
```

**2. Connect.** Any user name works; no password is needed on a loopback bind.

```bash
psql "host=127.0.0.1 port=5145 dbname=jaffle_shop user=me"
```

**3. List the relations.** Each semantic model is a schema; each of its datasets is a table.

```sql
SELECT table_schema, table_name FROM information_schema.tables ORDER BY 1, 2;
```

```text
 table_schema |    table_name
--------------+------------------
 jaffle_shop  | customers
 jaffle_shop  | items
 jaffle_shop  | loyalty_accounts
 jaffle_shop  | orders
 jaffle_shop  | products
 jaffle_shop  | promotions
 jaffle_shop  | regions
 jaffle_shop  | stores
 jaffle_shop  | supplies
 jaffle_shop  | tweets
(10 rows)
```

**4. Describe one.** Fields come first, then measures (marked `MEASURE`), then relationships.

```sql
DESCRIBE jaffle_shop.stores;
```

```text
 column_name |                             data_type                             |           comment
-------------+-------------------------------------------------------------------+------------------------------
 id          | STRING                                                            |
 name        | STRING                                                            | Store name.
 opened_at   | DATE                                                              | When the store opened.
 tax_rate    | FLOAT                                                             | Local sales-tax rate.
 region_id   | STRING                                                            | Region the store belongs to.
 store_count | INTEGER MEASURE                                                   | Number of stores.
 regions     | MANY_TO_ONE RELATIONSHIP TO jaffle_shop.regions ON region_id = id |
(7 rows)
```

**5. Query with a measure.** `AGG(<measure>)` evaluates a measure for each group.

```sql
SELECT status, AGG(total_revenue) AS revenue, COUNT(*) AS orders
FROM jaffle_shop.orders GROUP BY status ORDER BY status;
```

```text
  status   |  revenue   | orders
-----------+------------+--------
 cancelled |   92078.95 |   8300
 completed | 2725433.72 | 247716
 refunded  |  212185.13 |  19149
(3 rows)
```

**6. Bind a parameter.** From Python with `psycopg`:

```python
import psycopg

with psycopg.connect("host=127.0.0.1 port=5145 dbname=jaffle_shop user=me") as conn:
    rows = conn.execute(
        "SELECT status, AGG(order_count) AS orders FROM jaffle_shop.orders "
        "WHERE ordered_at >= %s GROUP BY status ORDER BY status",
        ["2025-01-01"],
    ).fetchall()
    print(rows)
```

```text
[('cancelled', 8260), ('completed', 246703), ('refunded', 19079)]
```

## Start the server

```bash
# Local dev — loopback, no auth needed
slayer pg-serve --demo

# Production-ish — non-loopback bind requires a password token
slayer pg-serve --host 0.0.0.0 --token "$(pass slayer-token)"
```

| Flag | Description |
|---|---|
| `--host HOST` | Bind address. Default `0.0.0.0`. With `--demo` and no token, defaults to `127.0.0.1` for the loopback fallback. |
| `--port PORT` | Default `5145`. |
| `--token T` | Password token. Falls back to `$SLAYER_PG_TOKEN`. Required for non-loopback binds. |
| `--demo` | Generate + ingest the bundled Jaffle Shop dataset before starting. |
| `--storage PATH` | Storage path (same as the REST + MCP servers). |

The SQL API ships with the base install (`pip install motley-slayer`); it needs no extra.

## Authentication

* No token configured → the server accepts unauthenticated requests **only** from a loopback bind (`127.0.0.0/8` or
  `::1`). Non-loopback binds without a token are refused at startup.
* With a token, the server requests a cleartext password; the client's password must equal the token. Use a loopback
  bind or a trusted network so the password is not sent in the clear.

## How a statement is routed

The server answers these itself, in this order of precedence:

1. a transaction opening (`BEGIN`, `START TRANSACTION`, with any characteristics);
2. a connection probe (`SELECT 1`, `version()`, `current_schema()`, `SHOW …`, `current_setting(…)`, `set_config(…)`);
3. a write or DDL statement, refused as read-only (SQLSTATE `25006`);
4. a no-op (`COMMIT`, `ROLLBACK`, `SET`, `RESET`, `USE`);
5. a query reading only `pg_catalog` or `information_schema` relations.

Every other statement is a data statement: it reaches [SLayer SQL](slayer-sql.md) as the text the client sent. Joins of
every type, subqueries, CTEs, set operators, grouping sets, `SELECT DISTINCT`, `NULLS FIRST` / `NULLS LAST` and SLayer
SQL's extensions (`AGG`, `METRIC`, `WITH EXTEND`, a trailing `WITH (…)`, `{name}` variables) all work; no clause is
ignored. A simple query holding several statements is split at each `;` outside strings and comments.

A plain `SELECT` returns one row per record. A `GROUP BY`, `DISTINCT`, aggregate or measure returns grouped rows.
`SELECT *` returns the relation's fields.

## Which datasource a statement reads

The `database` you connect with is the logical database name: `current_database()` returns it. It does not restrict
the datasets a statement can name. A relation is resolved per statement, across every datasource of the store:
`<model>.<dataset>` names it exactly, and a bare `<dataset>` resolves when one dataset has that name (the datasource
priority order decides between datasources). A statement reads datasets of one datasource.

## Parameters

`$1`, `$2`, … are positional placeholders of the statement, read wherever a literal is: an operand, a function
argument, an `IN` list element, a `BETWEEN` bound, `LIMIT` and `OFFSET`. A bound value is decoded by its wire type and
takes part as a literal of that type; the statement's text is never rewritten, so a value cannot change the statement.
A `$1` inside a string, a quoted name, a comment or a dollar-quoted body is text.

* Accepted value types: boolean, integer, numeric, float, text, date, time, timestamp, timestamp with time zone, and
  NULL. Any other type (`bytea`, …) is refused by name.
* A statement's parameter count is its highest placeholder number.
* A parameter's type is the one the client declared. An undeclared parameter takes the type of the value it is compared
  or combined with (`deptno = $1` is an integer), else text.
* `Describe` works before any value is bound, and reports the columns the statement has once bound.
* An empty string bound in text format to a parameter the statement types as not text is read as NULL.

## Conformance

A connection reads its data statements under a [conformance](slayer-sql.md#conformances): `slayer` (the default) or
`ossie`. The earlier spelling `ossie-l2` is still read as `ossie`, its choice answered with a deprecation NOTICE.

```sql
SET slayer.conformance = 'ossie';
SHOW slayer.conformance;
RESET slayer.conformance;   -- back to the value the connection started with
```

To start a connection under a conformance, pass the startup option `options=-c slayer.conformance=ossie`.
`current_setting('slayer.conformance')` returns the current value. Any other value is refused with SQLSTATE `22023`;
`ossie-l3` is refused too, because Ossie Layer 3 has no SQL query representation — the REST API, MCP, the Python client and the CLI
take it with a native query under `ossie`. The conformance never changes what the catalog lists.

## Session settings

A connection sets defaults for the query settings of its statements, for a BI tool that cannot write `WITH (…)`:
`slayer.<setting>` for `main_time_dimension`, `whole_periods_only`, `distinct_dimension_values`, `to_many_handling`,
`time_zone`, `variables`, `population_inferred` and `native_names`.

```sql
SET slayer.time_zone = 'Europe/Berlin';
SET slayer.variables = 'd = 10';   -- the body of variables = (…)
SHOW slayer.time_zone;
RESET slayer.time_zone;            -- RESET ALL and DISCARD ALL reset them all
```

Pass them at startup with `options=-c slayer.time_zone=UTC` (or `--slayer.time_zone=UTC`). A flag takes `on`, `off`,
`true`, `false`, `yes`, `no`, `1` or `0`; an unset setting shows as an empty string. A statement reads each default as
though its outermost `WITH (…)` carried it, so the startup value, then `SET`, then the statement's own `WITH (…)` win
in that order (the statement's `variables` map replaces the default whole); CTEs and subqueries keep their own
settings. A value a setting does not take, and any other `slayer.` name, is refused with SQLSTATE `22023`.

## Discovery

`information_schema` and a working subset of `pg_catalog` describe the same relations a statement can name.

* **Schemas are semantic models.** `<model>.<dataset>` names a relation in metadata as it does in a statement.
  Datasets that belong to no named model are listed under a schema named as their datasource.
* **Measures are columns.** A table's columns are its fields, then its dataset metrics. In
  `information_schema.columns`, a measure's `data_type` is its base type followed by ` MEASURE` (`int8 MEASURE`) and
  its `column_kind` is `MEASURE` (`FIELD` for a field). `udt_name`, `pg_attribute`, `pg_type` and the row description
  give the base type alone, so a tool that ignores the marker reads a measure as an ordinary column.
* **Relationships are constraints.** Each stored relationship is a row of `information_schema.table_constraints` on
  its source table with `constraint_type = 'RELATIONSHIP'`, plus the columns `target_table_schema`,
  `target_table_name`, `target_columns` and `relationship_cardinality`; `key_column_usage` holds one row per joined
  column. A relationship stored without a name is listed under its target dataset's name.
* **Keys.** A dataset with a `primary_key` (all its members listed) has a primary key `<dataset>_pkey`. A
  relationship that pairs exactly the key of the dataset its one side references is also a foreign key
  `<relationship>_fkey`, held by its many side: the source of a `MANY_TO_ONE` (or unstated) or `ONE_TO_ONE`
  relationship, the target of a `ONE_TO_MANY` one; a `MANY_TO_MANY` relationship is none. Both are listed in
  `pg_constraint`, `information_schema.table_constraints`, `key_column_usage` and `constraint_column_usage`, a primary
  key's index also in `pg_index`, a foreign key also in `referential_constraints`, so BI tools offer the relationship
  as an implicit join.
* **`pg_catalog` is Postgres 14's.** Its relations have Postgres 14's columns and types, array columns (`conkey`,
  `indkey`, …) read with subscripts, `unnest` and `= ANY(…)`; `format_type`, `pg_get_constraintdef`,
  `pg_get_indexdef` and `information_schema._pg_expandarray` answer as Postgres does.
* **Descriptions are comments** (`obj_description`, `col_description`, `pg_description`, and the `description` column
  of `information_schema.columns`); a label is in the `label` column.
* A hidden dataset or field is not listed and stays queryable by name, and a relationship to a hidden dataset is not
  listed. A model-scoped metric is not a column.

```sql
SELECT column_name, data_type, column_kind FROM information_schema.columns
WHERE table_name = 'orders' AND column_kind = 'MEASURE';
```

```text
    column_name     |   data_type    | column_kind
--------------------+----------------+-------------
 total_revenue      | float8 MEASURE | MEASURE
 net_sales          | float8 MEASURE | MEASURE
 tax_collected      | float8 MEASURE | MEASURE
 order_count        | int8 MEASURE   | MEASURE
 …
```

The schema names advertised before schemas were models — `public`, or a datasource's `postgres_schema` — are no longer
listed but keep resolving in statements, so stored BI queries keep running. See
[Upgrading the SQL interfaces](../upgrading/sql-interfaces.md).

## Type mapping

A column's type is known without running the statement: `Describe` reads no database.

| SLayer datatype | Postgres type (OID) |
|---|---|
| `Integer` | `int8` (20) |
| `Decimal` | `numeric` (1700), every digit |
| `Float` | `float8` (701) |
| `String` | `text` (25) |
| `Boolean` | `bool` (16) |
| `Date` | `date` (1082) |
| `Time` | `time` (1083) |
| `Timestamp`, zoned timestamp | `timestamp` (1114) |
| list, JSON, untyped | `text` (25) |

A list travels as its JSON array text and a JSON-typed value as the database's JSON text, a JSON `null` as the text
`null` and SQL NULL as NULL. Other values are encoded as on every SLayer
output: a UUID as its string, bytes as `\x` followed by lowercase hex, an interval as an ISO-8601 duration.
`CAST(<expr> AS <type>)` is reported with the cast's type.

## Errors

A failed data statement is reported by the type of its error:

| Failure | SQLSTATE |
|---|---|
| Syntax error (the message gives the offset) | `42601` |
| Unknown relation / ambiguous relation | `42P01` / `42P09` |
| Unknown column / ambiguous column | `42703` / `42702` |
| Set-operation column mismatch | `42804` |
| Scalar subquery returning more than one row | `21000` |
| Invalid setting or conformance value | `22023` |
| A form SLayer SQL does not support yet | `0A000` |
| Any other refusal (a measure used with no meaning, a statement refused under `ossie`, …) | `42000` |
| A database's own error | the database's SQLSTATE, else `XX000` |

The same mapping applies to a simple query, `Parse`, `Bind`, `Describe` and `Execute`.

## View your datasets from a BI dashboard

Any tool with a PostgreSQL connector works. End-to-end with the bundled demo and
[Metabase](https://www.metabase.com/):

```bash
# 1. Start SLayer speaking Postgres, with the Jaffle Shop demo preloaded.
#    The BI tool connects over the network (e.g. from a Docker container), so
#    bind all interfaces — a non-loopback bind requires a token.
slayer pg-serve --demo --host 0.0.0.0 --token pick-a-secret

# 2. Run Metabase (any BI tool works — Superset, Tableau, Power BI, Grafana, …).
#    --add-host makes `host.docker.internal` resolve to the Docker host on
#    every platform (built into Docker Desktop; required on Linux, Docker ≥ 20.10).
docker run -d -p 3000:3000 --name metabase \
  --add-host=host.docker.internal:host-gateway \
  -e MB_DB_FILE=/metabase.data/metabase.db \
  -v metabase-data:/metabase.data \
  metabase/metabase
```

In Metabase: **Admin → Databases → Add database → PostgreSQL** and fill in:

| Field | Value |
|---|---|
| Host | `host.docker.internal` |
| Port | `5145` |
| Database name | any name (e.g. `jaffle_shop`) |
| Username | anything non-empty (ignored) |
| Password | the `--token` value (`pick-a-secret`) |
| SSL | off |

> **Connection refused / name not resolving?** Either the server was started without `--host 0.0.0.0` (the default
> demo bind is `127.0.0.1`, which containers cannot reach), or the BI container runs on Linux Docker without the
> `--add-host` mapping.

Metabase lists each dataset as a table under its model's schema. Its week breakouts use a Sunday-anchored wrapper
(`DATE_TRUNC('week', col + INTERVAL '1 day') - INTERVAL '1 day'`), which SLayer SQL reads as written.

Verified clients: Metabase 0.62, Superset 6.1.0 (SQLAlchemy 1.4, psycopg2) and Tableau Server 2023.1.20 (pgjdbc
42.7.4). What Superset and Tableau send is pinned by captured corpora under `tests/facade/fixtures/`.

## Testing your changes

The unit suites under `tests/pg_facade/`, `tests/facade/` and `tests/test_wire_*.py` serve a store in-process and
drive it with `psycopg`. Behaviour with a real BI client is covered by the live-Metabase end-to-end suite, which needs
Docker:

```bash
poetry run pytest -m metabase_e2e tests/integration/test_metabase_e2e.py -v
poetry run pytest -m superset_e2e tests/integration/test_superset_e2e.py -v
```
