# SQL Clients

Every live database access SLayer makes — query statements, type probes, schema-drift checks,
ingestion, row-level-security column checks, legacy dataset upgrades, the MCP datasource tools and
the dbt / OSI importers — goes through one **SQL client** per datasource, owned by a query engine.
By default that client is `SlayerSQLClient`, which connects with the datasource's own credentials.
A host can instead pass a **client factory** and route everything through its own client, for
example a gateway that holds the database credentials and enforces its own governance.

## The contract

A client implements `slayer.database.client.SqlClient`. Every method is `async` except `close()`.

| Member | Returns | Meaning |
|---|---|---|
| `datasource` | `DatasourceConfig` | The datasource the client serves. |
| `execute(sql)` | `ExecutionResult(rows=[{column: value}, ...])` | Run a rendered statement **verbatim** — `:name` and `%` are literal text. A statement that returns no rows (DDL) yields `rows=[]`. The default client refuses a statement that leads with a session or transaction keyword (`USE`, `SET`, `RESET`, `ALTER SESSION`, `DISCARD`, `BEGIN`, `START TRANSACTION`, `COMMIT`, `ROLLBACK`, `END`, `ABORT`, `SAVEPOINT`, `RELEASE`, `SAVE`, `XA`) with `SessionStatementRefused`, sending nothing; session state changed through a function such as Postgres `set_config` is not detected, so don't change it that way. It also refuses, with `WriteStatementRefused` and sending nothing, any text that does not parse in the datasource's SQL dialect into reads only — queries, `VALUES`, `SHOW` and `DESCRIBE` of a table, holding no DDL, DML or `INTO` (so DDL, DML, `PRAGMA`, `CALL`, `EXPLAIN`, statements run together without `;`, and MySQL executable comments `/*! … */`) — except on an in-memory SQLite or DuckDB database. |
| `explain(statements)` | `ExecutionResult` | Run an `ExplainStatements` on one connection, each statement verbatim and in its own batch: `session_on` (if set), then `statement`, whose rows are the plan, then `session_off` even when `statement` fails or is cancelled; a connection whose `session_off` is not confirmed must never be reused. The default client refuses, sending nothing, statements that are not its dialect's plan of a statement `execute` admits. |
| `get_result_column_types(sql)` | `{column: ResultColumnType(type, element_type, db_type)}` | Each result column's SLayer `type` (`DataType`), a list's `element_type`, and the database's type name (`db_type`, `None` only when the driver names none), without fetching data beyond what certifying integers needs. |
| `server_profile()` | `ServerProfile` | Server facts SLayer gates features on (ClickHouse); `ServerProfile()` when there are none. |
| `ping()` | `None` | Raise unless the database answers. |
| `list_schema_locations()` | `list[SchemaLocation]` | Every visible schema as `SchemaLocation(name, catalog=None)`; each part is exactly one name (a dot in it is part of the name), and `catalog` is set where the database names schemas within catalogs (DuckDB, MotherDuck). |
| `default_schema()` | `str \| None` | The connection's default schema. |
| `current_catalog()` | `str \| None` | The connection's current catalog (database), else `None`. |
| `name_equality()` | `NameEquality` | How the database compares catalog, schema and table names ([How names compare](../database-support.md#how-names-compare)); a failed read reports exact comparison. Optional: a client without it compares names exactly. |
| `list_schema_objects(location)` | `ObjectListing(tables, views, materialized_views)` | The relations of the schema at `location` by kind; `None` is the connection default. |
| `reflect_columns(location)` | `list[ReflectedColumn]` | A table's columns in order: `name`, SLayer `type` (`DataType`), a list's `element_type`, `is_float`, `db_type` (set only where `type` is lossy: opaque, list, exact-numeric, JSON or zoned-timestamp types), `comment`, `type_name` (the database's name for the type, where known). |
| `reflect_table_keys(location)` | `TableKeys` | Primary key, foreign keys and unique key sets (never repeating the primary key). |
| `table_comment(location)` | `str \| None` | A table's comment. |
| `schema_description(schema, configured_schema)` | `str \| None` | A schema's own description (a BigQuery dataset's). |
| `aclose()` | `None` | Release resources bound to the current event loop; the client stays usable. |
| `close()` | `None` | Release everything; idempotent. |

A client may also implement `describe_measure_relation(relation)` (the `MeasureCatalogClient` protocol): the columns of a measure relation (a BigQuery `GRAPH_EXPAND` source) as the engine's catalog describes them, as `MeasureRelationColumn(name, datatype, is_measure)`. SLayer calls it only for such a source; a client without it, or one that raises, fails that query with `MeasureCatalogError`, and a save skips the check.

A client's type probe is `get_result_column_types(sql)`; SLayer no longer calls the 1.6.0 `get_column_types(sql)`.

A client serves `explain(statements)` itself; a `DelegatingSqlClient` subclass that overrides `execute` but not `explain` has its EXPLAIN served by the wrapped client.

A `TableLocation(name, schema_name=None, catalog=None)` names a table; an unset part is the
connection's current one.

**Deprecated string schema methods.** `list_schemas()` (schema tokens, `catalog.schema` on DuckDB and MotherDuck) and
`list_objects(schema)` are deprecated and removed in 3.0. A client that implements only them keeps working:
SLayer reads its tokens as before (on DuckDB and MotherDuck the text before the first dot is the catalog, elsewhere the whole
token is the schema name) and emits a `FutureWarning`; so does a `DelegatingSqlClient` subclass overriding only
them. The default client still serves both, with a `FutureWarning` naming the replacement.

**Failures.** Raise `DatabaseUnavailable` when the database cannot be reached,
`AuthenticationRefused` when it rejects the credentials, and `ObjectNotFound` when a metadata read
names a schema or table that does not exist (all subclass `SqlClientError`, as do the default client's `SessionStatementRefused`, `WriteStatementRefused` and `StatementTimedOut`). Any other statement
failure must reach the caller as the database's own error, message unchanged. SLayer treats these
strictly: drift deletes a dataset only when its table is absent from a *successful* listing, a
listed-but-unreadable table yields no verdict, and a session-policy column it cannot confirm
refuses the query.

**Lifecycle and concurrency.** The engine builds one client per datasource name and connection
identity, calls it concurrently from one event loop, and closes it — code that borrows a client
never does. Synchronous SLayer calls run each whole workflow in one event loop and call `aclose()`
at its end, so a client must keep working after `aclose()`. Cancelling a `SlayerSQLClient` call
that runs in a worker thread (every call over a driver without async support, or over psycopg on
Windows' default event loop), e.g. with `asyncio.wait_for`, returns at once unless the client was
built with `sa_engine=`; the blocking call itself finishes in its worker thread on its own.

**Read-only connections.** The default client's connections are read-only wherever the backend
allows it (see [Database support](../database-support.md#read-only-connections)). A DuckDB file is
opened read-only, and DuckDB refuses a second, differently configured connection to the same file
in one process: close your own write connection to it before SLayer's next call. A local SQLite or
DuckDB file that does not exist is refused with `DatabaseUnavailable` rather than created.

## A statements-only gateway

The smallest gateway routes only the statements and keeps the default client for metadata. Extend
`DelegatingSqlClient`, which forwards every operation to the client it wraps:

```python
from slayer.core.models import DatasourceConfig
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.database.client import DelegatingSqlClient, ExecutionResult, ResultColumnType, SlayerSQLClient
from slayer.sql.dialects.base import ExplainStatements
from slayer.storage.yaml_storage import YAMLStorage


class GatewayClient(DelegatingSqlClient):
    async def execute(self, sql: str) -> ExecutionResult:
        # Send ``sql`` to your gateway here; this one runs it on the wrapped client.
        return await self.inner.execute(sql)

    async def explain(self, statements: ExplainStatements) -> ExecutionResult:
        return await self.inner.explain(statements)

    async def get_result_column_types(self, sql: str) -> dict[str, ResultColumnType]:
        return await self.inner.get_result_column_types(sql)


def client_factory(datasource: DatasourceConfig) -> GatewayClient:
    return GatewayClient(inner=SlayerSQLClient(datasource=datasource))


engine = SlayerQueryEngine(storage=YAMLStorage(base_dir="./slayer_data"), client_factory=client_factory)
```

The wrapped client's own work (its catalog queries) never routes through
your overrides. Metadata still needs the database credentials: without them, queries keep working
(bar those reading a measure relation, whose catalog read `describe_measure_relation` the gateway must then serve)
but schema-drift checks refuse, session-policy queries are refused, and ingestion, legacy dataset
upgrades and the MCP `describe_datasource` tool fail.

## A full gateway

To run with no direct database credentials at all, implement every member of the contract against
your gateway (extend nothing, or extend `DelegatingSqlClient` and override everything). SLayer then
opens no connection of its own for that datasource.

On BigQuery, a gateway whose `execute` runs a statement itself, in either form, must run each statement reading
`GRAPH_EXPAND` with cached results disabled (`use_query_cache=False`): `execute` receives only the SQL text, and a
cached result can miss a change to the graph.

## Passing the factory

`client_factory` is accepted by `SlayerQueryEngine`, `SlayerClient` in local mode (remote mode
rejects it), `create_app`, `create_mcp_server`, the Postgres facade (`PgConnection` / `serve`) and
the Flight builder (`run_flight_serve`); each passes it to every engine it builds. The factory is
called with the `DatasourceConfig` of each datasource the engine touches, so it can route per
datasource, and because it is per engine it can carry the calling user's identity. CLI commands
always use the default client.

## Verifying a client

`slayer.database.conformance` checks a client against the contract without a test framework. Load the
fixture into the database behind your client, then run the suite:

```python
from slayer.database.conformance import capabilities_for, fixture_statements, run_conformance

for statement in fixture_statements(dialect="postgres"):
    ...  # run it through your own driver: SLayer's default client sends only reads

report = await run_conformance(client, capabilities=capabilities_for(dialect="postgres"))
print(report.failed, report.failures)
```

`fixture_statements` and `capabilities_for` cover `sqlite`, `duckdb` and `postgres`; for another
database, adapt the fixture's DDL and pass a `Capabilities(...)` stating which metadata it can
represent — checks for the rest are reported as not applicable. A statements-only gateway passes
the suite only as far as its wrapped client does.
