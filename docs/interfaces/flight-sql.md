# Flight SQL

SLayer exposes an [Arrow Flight SQL](https://arrow.apache.org/docs/format/FlightSql.html) endpoint on port **5144** by
default (one above the REST API's 5143). Results arrive as Arrow record batches, so it suits clients that want columnar
data: ADBC, the Arrow Flight SQL JDBC driver, `pyarrow`.

Every data statement it receives is a [SLayer SQL](slayer-sql.md) statement, read and run exactly as
`execute_slayer_sql` runs it. The endpoint is **read-only**.

> No Arrow driver at hand? The [SQL API](pg-facade.md) (`slayer pg-serve`) serves the same statements over the
> Postgres wire protocol.

## Quick start

Each step below was run against the bundled demo; the output shown is what it printed.

**1. Install and start the server.** Flight SQL needs the `flight` extra.

```bash
pip install 'motley-slayer[flight]'
slayer flight-serve --demo
```

**2. Connect** with the [ADBC Flight SQL driver](https://arrow.apache.org/adbc/current/driver/flight_sql.html)
(`pip install adbc-driver-flightsql adbc-driver-manager pyarrow`), then list the relations, describe one, query with a
measure, and bind a parameter (`?`):

```python
import adbc_driver_flightsql.dbapi as flightsql

with flightsql.connect("grpc://127.0.0.1:5144") as conn, conn.cursor() as cur:
    cur.execute("SELECT table_schema, table_name FROM information_schema.tables ORDER BY 2 LIMIT 3")
    print(cur.fetchall())
    cur.execute("DESCRIBE jaffle_shop.stores")
    for row in cur.fetchall():
        print(row)
    cur.execute("SELECT status, AGG(total_revenue) AS revenue FROM jaffle_shop.orders "
                "GROUP BY status ORDER BY status")
    print(cur.fetchall())
    cur.execute("SELECT status, AGG(order_count) AS orders FROM jaffle_shop.orders "
                "WHERE ordered_at >= ? GROUP BY status ORDER BY status", ["2025-01-01"])
    print(cur.fetchall())
```

```text
[('jaffle_shop', 'customers'), ('jaffle_shop', 'items'), ('jaffle_shop', 'loyalty_accounts')]
('id', 'STRING', None)
('name', 'STRING', 'Store name.')
('opened_at', 'DATE', 'When the store opened.')
('tax_rate', 'FLOAT', 'Local sales-tax rate.')
('region_id', 'STRING', 'Region the store belongs to.')
('store_count', 'INTEGER MEASURE', 'Number of stores.')
('regions', 'MANY_TO_ONE RELATIONSHIP TO jaffle_shop.regions ON region_id = id', None)
[('cancelled', 92078.95), ('completed', 2725433.72), ('refunded', 212185.13)]
[('cancelled', 8260), ('completed', 246703), ('refunded', 19079)]
```

Each semantic model is a schema and each of its datasets a table. `DESCRIBE` lists a relation's fields, then its
measures (marked `MEASURE`), then its relationships. `AGG(<measure>)` evaluates a measure for each group.

## Start the server

```bash
# Local dev — loopback, no auth needed
slayer flight-serve --demo

# Production-ish — non-loopback bind requires a bearer token
slayer flight-serve --host 0.0.0.0 --token "$(pass slayer-token)"

# TLS-enabled
slayer flight-serve --host 0.0.0.0 --token TOK \
    --tls-cert /etc/ssl/slayer.crt --tls-key /etc/ssl/slayer.key
```

| Flag | Description |
|---|---|
| `--host HOST` | Bind address. Default `0.0.0.0`. With `--demo` and no token, defaults to `127.0.0.1` for the loopback fallback. |
| `--port PORT` | Default `5144`. |
| `--token T` | Bearer token. Falls back to `$SLAYER_FLIGHT_TOKEN`. Required for non-loopback binds. |
| `--tls-cert C` / `--tls-key K` | TLS certificate + key pair (must be supplied together). |
| `--demo` | Generate + ingest the bundled Jaffle Shop dataset before starting. |
| `--storage PATH` | Storage path (same as the REST + MCP servers). |

## Authentication and TLS

* No token configured → the server accepts unauthenticated requests **only** from a loopback bind. Non-loopback binds
  without a token are refused at startup.
* Token configured → every call must carry `Authorization: Bearer <token>`. A missing or wrong token raises
  `UNAUTHENTICATED`. The token is read from each call's header; the server has no handshake step, so a client that
  exchanges its token through a Flight handshake cannot authenticate.
* Pass `--tls-cert` and `--tls-key` together to enable TLS; the server then serves `grpc+tls://<host>:<port>`.

## How a statement is routed

The server answers these itself: a connection probe (`SELECT 1`, `SELECT NULL WHERE 1=0`, `SELECT version()`,
`SELECT current_database()`), a write or DDL statement (refused as read-only), a no-op (`BEGIN`, `COMMIT`, `ROLLBACK`,
`SET`, `RESET`, `USE`), and a query reading only `information_schema` relations.

Every other statement is a data statement: it reaches [SLayer SQL](slayer-sql.md) as the text the client sent. Joins of
every type, subqueries, CTEs, set operators, grouping sets and SLayer SQL's extensions all work.

A relation is resolved per statement, across every datasource of the store: `<model>.<dataset>` names it exactly, and
a bare `<dataset>` resolves when one dataset has that name. A statement reads datasets of one datasource.

## Parameters

`?` is a positional placeholder, read wherever a literal is, `LIMIT` and `OFFSET` included; placeholders are numbered
by their order in the text. A bound value takes part as a literal of its type, and the statement's text is never
rewritten.

* `CreatePreparedStatement` returns the result schema and a parameter schema with one field per placeholder, each typed
  as the statement types it (the type of the value it is compared with, else text).
* A `DoPut` of `CommandPreparedStatementQuery` binds the one row it carries and returns a new handle holding the
  statement with those values. The server keeps no state per handle: a handle serves any number of calls, and closing
  one never affects another.
* A bind carrying no row or several rows is refused; so is a row whose width differs from the parameter count, and a
  value of a type no literal has (binary, …).
* Executing a statement with a placeholder left unbound is refused, naming the parameter.

## Conformance

Each call reads its statement under a [conformance](slayer-sql.md#conformances): `slayer` unless the call carries the
header `x-slayer-conformance: ossie` (the earlier spelling `ossie-l2` is still read as `ossie`, the server logging its
deprecation). Any other value is refused, `ossie-l3` included (Ossie Layer 3 has no SQL
binding). The conformance never changes what the catalog
lists.

## Discovery

There is one catalog, `slayer`. `GetDbSchemas`, `GetTables` and `information_schema` agree with each other and with
the [SQL API](pg-facade.md#discovery):

* **Schemas are semantic models**; datasets belonging to no named model are listed under a schema named as their
  datasource.
* **Measures are columns.** With `include_schema`, `GetTables` returns each table's Arrow schema: its fields, then its
  measures. A measure's Arrow field has its base type, and its `ARROW:FLIGHT:SQL:TYPE_NAME` metadata is the base type
  name followed by ` MEASURE` (`BIGINT MEASURE`). A statement's schema marks a measure column the same way. In
  `information_schema.columns`, `data_type` carries the marker and `column_kind` is `MEASURE` or `FIELD`.
* **Relationships** are `RELATIONSHIP` rows of `information_schema.table_constraints`, as on the SQL API.
* **Keys.** `GetPrimaryKeys`, `GetImportedKeys`, `GetExportedKeys` and `GetCrossReference` list the primary and
  foreign keys the [SQL API](pg-facade.md#discovery) lists.
* **Descriptions** are in a field's `ARROW:FLIGHT:SQL:REMARKS` metadata and in the `description` column of
  `information_schema.columns`.

A datasource's name, advertised as a schema before schemas were models, is no longer listed but keeps resolving in
statements. See [Upgrading the SQL interfaces](../upgrading/sql-interfaces.md).

## Type mapping

A statement's schema is known without running it: `GetFlightInfo` and `CreatePreparedStatement` read no database.

| SLayer datatype | Arrow type | Type name |
|---|---|---|
| `Integer` | `int64` | `BIGINT` |
| `Decimal` | `decimal128(38, 9)`, rounded half away from zero to nine fractional digits; more than 29 integer digits, `NaN` or an infinity fails the statement | `DECIMAL` |
| `Float` | `float64` | `DOUBLE` |
| `String` | `utf8` | `VARCHAR` |
| `Boolean` | `bool` | `BOOLEAN` |
| `Date` | `date32` | `DATE` |
| `Time` | `time64[us]` | `TIME` |
| `Timestamp`, zoned timestamp | `timestamp[us]` | `TIMESTAMP` |
| list, JSON, untyped | `utf8` | `VARCHAR` |

A list travels as its JSON array text and a JSON value as its JSON text; a UUID as its string, bytes as `\x` followed
by lowercase hex, an interval as an ISO-8601 duration.

## Errors

A statement SLayer SQL refuses (a syntax error, an unknown relation or column, a refusal under `ossie`, …) is
reported as `INVALID_ARGUMENT` with the error's message. A write is refused with a message containing `read-only`. An
authentication failure is `UNAUTHENTICATED`. A database's own error propagates with its message.

## Other commands

`GetCatalogs`, `GetTableTypes`, `GetSqlInfo` (server name, version, read-only) and `GetXdbcTypeInfo` are answered.
`ClosePreparedStatement` is a no-op.
