# SQL clients

!!! info "Build with Python"
    This page is for Python apps that embed SLayer. A server you start with the `slayer` command uses the default
    client.

A SQL client is the part of SLayer that talks to your database. It runs the SQL that SLayer writes, and it reads
table details such as columns and keys. SLayer uses one client per datasource.

The default client connects with the datasource's own credentials. A Python app can pass its own client instead.
Every database call SLayer makes then goes through your code, so you can send statements through your own gateway,
or log and audit them.

!!! example "What it looks like"

    This client prints each statement, then runs it with the default client:

    ```python
    from slayer.core.models import DatasourceConfig
    from slayer.database.client import DelegatingSqlClient, ExecutionResult, SlayerSQLClient
    from slayer.engine.query_engine import SlayerQueryEngine
    from slayer.storage.yaml_storage import YAMLStorage


    class LoggingClient(DelegatingSqlClient):
        async def execute(self, sql: str) -> ExecutionResult:
            print(sql)
            return await self.inner.execute(sql)


    def client_factory(datasource: DatasourceConfig) -> LoggingClient:
        return LoggingClient(inner=SlayerSQLClient(datasource=datasource))


    engine = SlayerQueryEngine(storage=YAMLStorage(base_dir="./slayer_data"), client_factory=client_factory)
    engine.execute_sync({"dimensions": ["orders.status"], "metrics": ["count(orders.*)"]})
    ```

    ```text
    SELECT
      orders.status AS "orders.status",
      COUNT(*) AS "orders._count"
    FROM orders AS orders
    GROUP BY
      orders.status
    ORDER BY
      "orders.status" ASC
    ```

## The parts

- **The contract**: the methods every client has. It is the `SqlClient` protocol in `slayer.database.client`.
- **The client factory**: a function that takes a datasource and returns its client. You pass it to SLayer.
- **`DelegatingSqlClient`**: a base class that passes every call to another client. You override only what you need.
- **The conformance suite**: checks that a client follows the contract.

## Build a gateway client

A gateway holds the database credentials and runs statements for SLayer. There are two ways to use one.

- **Statements only.** Extend `DelegatingSqlClient` and override `execute`, `explain` and
  `get_result_column_types`, the three methods that send SQL. The wrapped default client still reads table details.
- **Everything.** Implement every method of [the contract](#the-contract) against your gateway. SLayer then opens no
  connection of its own.

With statements only, the default client still needs working credentials. Without them, queries still run. Ingestion,
schema-drift checks and the MCP `describe_datasource` tool fail, and queries under a row-level-security policy are
refused.

## Check a client

Load the test tables into the database behind your client, then run the checks:

```python
import asyncio

from slayer.database.conformance import capabilities_for, fixture_statements, run_conformance

for statement in fixture_statements(dialect="postgres"):
    ...  # Run it with your own driver. SLayer's default client runs only reads.

report = asyncio.run(run_conformance(client, capabilities=capabilities_for(dialect="postgres")))
print(report.failed, report.failures)
```

The fixture covers `sqlite`, `duckdb` and `postgres`. For another database, adapt its SQL and pass a `Capabilities`
that says which table details the database has.

## Reference

### The contract

Every method is `async` except `close()`. `datasource` is a property.

| Method | Returns | What it does |
|--------|---------|--------------|
| `datasource` | `DatasourceConfig` | The datasource this client serves. |
| `execute(sql)` | `ExecutionResult` | Runs the statement exactly as written. `:name` and `%` are plain text. |
| `explain(statements)` | `ExecutionResult` | Runs `session_on`, `statement`, then always `session_off`, on one connection. Returns the plan. |
| `get_result_column_types(sql)` | `dict[str, ResultColumnType]` | Each result column's SLayer type and database type. |
| `server_profile()` | `ServerProfile` | Server facts that some features depend on. `ServerProfile()` when there are none. |
| `ping()` | `None` | Raises unless the database answers. |
| `list_schema_locations()` | `list[SchemaLocation]` | Every schema the connection can see. |
| `default_schema()` | `str \| None` | The connection's default schema. |
| `current_catalog()` | `str \| None` | The connection's current catalog, or `None`. |
| `name_equality()` | `NameEquality` | [How the database compares names](../database-support.md#how-names-compare). Optional: without it, names compare exactly. |
| `list_schema_objects(location)` | `ObjectListing` | A schema's tables, views and materialized views. `None` means the default schema. |
| `reflect_columns(location)` | `list[ReflectedColumn]` | A table's columns in order, with their types and comments. |
| `reflect_table_keys(location)` | `TableKeys` | A table's primary key, foreign keys and unique keys. |
| `table_comment(location)` | `str \| None` | A table's comment. |
| `schema_description(schema, configured_schema)` | `str \| None` | A schema's description, such as a BigQuery dataset's. |
| `aclose()` | `None` | Releases what is tied to the current event loop. The client stays usable. |
| `close()` | `None` | Releases everything. Safe to call twice. |
| `describe_measure_relation(relation)` | `list[MeasureRelationColumn]` | Optional. The columns of a BigQuery `GRAPH_EXPAND` source. |

`ServerProfile.correlated_subqueries` is deprecated: SLayer accepts it and ignores it.

`ExecutionResult.rows` is a list of `{column: value}` dicts. A table is named by
`TableLocation(name, schema_name=None, catalog=None)`, and a schema by `SchemaLocation(name, catalog=None)`. A part
left as `None` means the connection's current one.

### Errors

Raise these from `slayer.database.errors`. For any other failure, raise the database's own error with its message
unchanged.

| Error | When |
|-------|------|
| `DatabaseUnavailable` | The database cannot be reached. |
| `AuthenticationRefused` | The database rejects the credentials. |
| `ObjectNotFound` | A metadata read names a schema or table that does not exist. |

SLayer relies on these. For example, schema-drift checks treat a table as gone only when a successful listing leaves
it out.

### Where to pass the factory

Each of these takes `client_factory=` and passes it to every engine it builds.

| Entry point | Module |
|-------------|--------|
| `SlayerQueryEngine` | `slayer.engine.query_engine` |
| `SlayerClient`, local mode only | `slayer.client.slayer_client` |
| `create_app`, the REST server | `slayer.api.server` |
| `create_mcp_server` | `slayer.mcp.server` |
| `PgConnection`, the [Postgres endpoint](../interfaces/pg-facade.md) | `slayer.pg_facade.connection` |
| `serve`, the Postgres endpoint's server | `slayer.pg_facade.server` |
| `run_flight_serve`, the [Flight SQL endpoint](../interfaces/flight-sql.md) | `slayer.flight.cli` |

### Conformance suite

All in `slayer.database.conformance`.

| Name | What it does |
|------|--------------|
| `fixture_statements(dialect=...)` | The SQL that creates and fills the test tables. |
| `capabilities_for(dialect=...)` | The table details the fixture has on that database. |
| `Capabilities` | Flags for the table details your database has: `table_comments`, `column_comments`, `materialized_views`, `catalogs`. |
| `run_conformance(client, capabilities=...)` | Runs every check. Returns `passed`, `failed`, `not_applicable` and `failures`. |

Checks for details your database lacks are reported as not applicable.

## Worth knowing

- **The engine owns its clients.** It builds one per datasource and closes it. Your client must handle several calls
  at once on one event loop.
- **A client must keep working after `aclose()`.** Synchronous SLayer calls run `aclose()` when they finish.
- **The factory is per engine**, so it can carry the calling user's identity. It gets each datasource's config, so it
  can route per datasource.
- **CLI commands always use the default client.**
- **On BigQuery, a gateway must run `GRAPH_EXPAND` statements with `use_query_cache=False`.** A cached result can
  miss a change to the graph.

## See also

- [Database support](../database-support.md#read-only-connections): how the default client keeps connections read-only.
- [Python client](../reference/python-client.md) and [Python quickstart](../getting-started/python.md).
- [Datasources](datasources.md): what a client connects to.
