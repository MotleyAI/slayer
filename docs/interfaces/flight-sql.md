# Flight SQL

The Flight SQL server lets tools query SLayer over [Arrow Flight SQL](https://arrow.apache.org/docs/format/FlightSql.html).
Results come back as Arrow tables, column by column, with no conversion to rows of text.

Use it from notebooks and data tools that read Arrow: an [ADBC](https://arrow.apache.org/adbc/) driver in Python, R,
Go or Java, or the Arrow Flight SQL JDBC driver. They send [SLayer SQL](slayer-sql.md) and get Arrow tables back.
Agents do not need it: they use [MCP](../getting-started/mcp.md).

!!! example "How it works"

    ```bash
    pip install 'motley-slayer[flight]'
    slayer flight-serve --demo
    ```

    Connect to `grpc://127.0.0.1:5144` and send:

    ```sql
    SELECT status, AGG(total_revenue) AS revenue, COUNT(*) AS orders
    FROM jaffle_shop.orders GROUP BY status ORDER BY status
    ```

    | status: string | revenue: double | orders: int64 |
    |----------------|-----------------|---------------|
    | cancelled | 92078.95 | 8300 |
    | completed | 2725433.72 | 247716 |
    | refunded | 212185.13 | 19149 |

    `total_revenue` is a metric saved on the `orders` dataset. `AGG` computes it for each group.

No Arrow driver? The [SQL API](pg-facade.md) takes the same statements over the Postgres protocol.

## How SLayer looks from a Flight SQL client

- **The catalog** is `slayer`. There is only one.
- **Schemas** are [semantic models](../concepts/semantic-models.md), such as `jaffle_shop`.
- **Tables** are [datasets](../concepts/datasets.md).
- **Columns** are the dataset's fields, then its metrics.
- **Measures** are the metric columns. `AGG(total_revenue)` computes one for each group.

The server is read-only. A write or a `CREATE` is refused.

## Examples

Every example runs on the bundled demo, started with `slayer flight-serve --demo`.

### Follow a relationship

`stores.name` follows the relationship from orders to stores, so you write no join.

```sql
SELECT stores.name AS store, AGG(total_revenue) AS revenue
FROM jaffle_shop.orders GROUP BY 1 ORDER BY 1
```

| store | revenue |
|-------|---------|
| Brooklyn | 1454657.9 |
| Chicago | 149107.18 |
| Philadelphia | 1303962.44 |
| San Francisco | 121970.28 |

### Bind a parameter

`?` stands for a value the client sends separately. Prepare the statement, then bind one row of values.

```sql
SELECT status, AGG(order_count) AS orders FROM jaffle_shop.orders
WHERE ordered_at >= ? GROUP BY status ORDER BY status
```

### Describe a table

`DESCRIBE` lists the fields, then the measures, then the relationships.

```sql
DESCRIBE jaffle_shop.stores
```

| column_name | data_type | comment |
|-------------|-----------|---------|
| name | STRING | Store name. |
| store_count | INTEGER MEASURE | Number of stores. |
| regions | MANY_TO_ONE RELATIONSHIP TO jaffle_shop.regions ON region_id = id | |
| … | | |

## Reference

### `slayer flight-serve` flags

| Flag | What it does |
|------|--------------|
| `--host` | The address to listen on. Default `0.0.0.0`, or `127.0.0.1` with `--demo` and no token. |
| `--port` | The port. Default `5144`. |
| `--token` | The bearer token clients must send. Default `$SLAYER_FLIGHT_TOKEN`. |
| `--tls-cert` | A TLS certificate, as a PEM file. Needs `--tls-key`. |
| `--tls-key` | The TLS private key, as a PEM file. Needs `--tls-cert`. |
| `--demo` | Loads the bundled Jaffle Shop demo before starting. |
| `--storage` | Where datasets are stored. Default `$SLAYER_STORAGE`. |
| `--debug` | Shows the full traceback when the command fails. |

Flight SQL needs the `flight` extra: `pip install 'motley-slayer[flight]'`.

### Authentication and TLS

| Server setup | What clients need |
|--------------|-------------------|
| No token, loopback address | Nothing. Only local clients can connect. |
| No token, other address | The server refuses to start. |
| A token | The header `Authorization: Bearer <token>` on every call. Otherwise the call fails with `UNAUTHENTICATED`. |
| `--tls-cert` and `--tls-key` | The URI `grpc+tls://<host>:<port>`, and trust in the certificate. |

### Statements

A statement is SLayer SQL, unless the server answers it itself. It answers these:

| Statement | What happens |
|-----------|--------------|
| `SELECT 1`, `SELECT NULL WHERE 1=0`, `SELECT version()`, `SELECT current_database()` | Answered as a connection check. |
| A write or DDL | Refused with a message that says `read-only`. |
| `BEGIN`, `COMMIT`, `ROLLBACK`, `SET`, `RESET`, `USE` | Accepted and ignored. |
| A query over `information_schema` only | Answered from the catalog. |

Every other statement runs as [SLayer SQL](slayer-sql.md). Joins, subqueries, CTEs, set operators, grouping sets and
SLayer SQL's own extensions all work.

A table name can be `<model>.<dataset>`, or a bare `<dataset>` when only one dataset has that name. One statement
reads datasets from one datasource.

### Parameters

| Rule | Detail |
|------|--------|
| Placeholders | `?`, wherever a literal can go, `LIMIT` and `OFFSET` included. They are numbered in order. |
| Prepare | `CreatePreparedStatement` returns the result schema and one parameter per `?`. |
| Parameter type | The type of what it is compared with. Otherwise text. |
| Bind | A `DoPut` with exactly one row of values. It returns a new handle for the bound statement. |
| Value types | Any type a literal can have. Binary values are refused. |
| Unbound | Running a statement with a `?` left unbound is refused. |
| Safety | A value is always a literal. It never changes the statement. |

A handle carries its statement, so it never expires. It works for any number of calls, even after the server
restarts.

### Conformance

A [conformance](slayer-sql.md#conformances) sets which SQL rules a statement follows. Each call uses `slayer`, the
default, unless it carries the header `x-slayer-conformance: ossie`. Set the header on every call that needs it.
Any other value is refused.

### Discovery

`GetDbSchemas`, `GetTables` and `information_schema` list the same tables a statement can read.
They match the [SQL API's catalog](pg-facade.md#discovery).

| SLayer | In the catalog |
|--------|----------------|
| Semantic model | A schema in catalog `slayer`. A dataset outside any named model is in a schema named after its datasource. |
| Dataset | A table. |
| Field | A column. In `information_schema.columns`, its `column_kind` is `FIELD`. |
| Metric | A column after the fields. Its Arrow field has the plain type, and its type name ends in ` MEASURE`. |
| Relationship | A row in `information_schema.table_constraints` with `constraint_type = 'RELATIONSHIP'`. |
| Primary and foreign keys | From `GetPrimaryKeys`, `GetImportedKeys`, `GetExportedKeys` and `GetCrossReference`. |
| Description | The field's `ARROW:FLIGHT:SQL:REMARKS` metadata, and the `description` column of `information_schema.columns`. |

The type name of a column is in its `ARROW:FLIGHT:SQL:TYPE_NAME` metadata, such as `BIGINT MEASURE`. `GetTables`
returns each table's Arrow schema when asked with `include_schema`.

### Other commands

| Command | What it returns |
|---------|-----------------|
| `GetCatalogs` | The one catalog, `slayer`. |
| `GetTableTypes` | `TABLE`, `VIEW` and `SEMANTIC_MODEL`. |
| `GetSqlInfo` | The server name and version, and that it is read-only. |
| `GetXdbcTypeInfo` | The types the server uses. |
| `ClosePreparedStatement` | Nothing. It is accepted and ignored. |

### Types

A client gets a statement's schema before the statement runs.

| SLayer type | Arrow type | Type name |
|-------------|------------|-----------|
| `Integer` | `int64` | `BIGINT` |
| `Decimal` | `decimal128(38, 9)`, rounded to nine decimal places | `DECIMAL` |
| `Float` | `float64` | `DOUBLE` |
| `String` | `utf8` | `VARCHAR` |
| `Boolean` | `bool` | `BOOLEAN` |
| `Date` | `date32` | `DATE` |
| `Time` | `time64[us]` | `TIME` |
| `DateTime`, `DateTimeTz` | `timestamp[us]` | `TIMESTAMP` |
| `Array`, JSON, `Opaque` | `utf8` | `VARCHAR` |

A list comes back as its JSON text, and a UUID as its string.

### Errors

| Failure | Flight status |
|---------|---------------|
| A statement SLayer SQL refuses, such as a syntax error or an unknown column | `INVALID_ARGUMENT`, with the error's message. |
| A write or DDL | An error whose message says `read-only`. |
| A missing or wrong token | `UNAUTHENTICATED`. |
| An error from your database | An error with the database's message. |

## Worth knowing

- **Send the token on every call.** The server has no Flight handshake. A client that sends its token only in a
  handshake cannot log in.
- **A decimal value with more than 29 digits before the point fails the statement.** So do `NaN` and infinity
  in a `Decimal` column.
- **A datasource's name still works as a schema name.** It is not listed, but statements that use it keep running.
  See [Upgrading the SQL interfaces](../upgrading/sql-interfaces.md).

## See also

- [SLayer SQL](slayer-sql.md): the statements you can send.
- [SQL API](pg-facade.md): the same statements over the Postgres protocol.
- [Ossie compliance](ossie-compliance.md): what the `ossie` conformance changes.
