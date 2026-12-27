# Python client

The Python client lets Python code use SLayer. It calls a SLayer server, or runs SLayer inside your own process.
Either way, you send it a query and get rows back.

Use it in Python apps, scripts and notebooks. Your agent reaches SLayer through [MCP](mcp.md) instead. The client is
also a quick way to check what your agent sees: `inspect` and `search` return what the agent reads.

!!! example "What it looks like"

    ```python
    from slayer.client.slayer_client import SlayerClient
    from slayer.storage.yaml_storage import YAMLStorage

    client = SlayerClient(storage=YAMLStorage(base_dir="./slayer_data"))

    df = client.query_df({"dimensions": ["orders.status"], "metrics": ["count(orders.*)"]})
    print(df)
    ```

    ```text
      orders.status  orders._count
    0     cancelled           8300
    1     completed         247716
    2      refunded          19149
    ```

    `base_dir` is your SLayer store: the folder you pass to the CLI as `--storage`.

## The parts

- **Two modes.** Remote mode calls a running SLayer server. Local mode runs SLayer in your process, with no server.
- **Methods.** One per task: run a query, inspect a dataset, save a memory or a dataset, and so on.
- **Sync and async.** Most methods are async, and most have a `_sync` twin for scripts and notebooks.
- **The response.** A query returns a response object. Its `data` holds the rows.

## Install

```bash
pip install 'motley-slayer[client]'
```

The `client` extra adds httpx for remote mode and pandas for `query_df`. Without it, local mode still works, except
`query_df`.

## Two modes

| Mode | Build the client with | What it does |
|------|-----------------------|--------------|
| Remote | `SlayerClient(url="http://localhost:5143")` | Calls a server started with `slayer serve`. This URL is the default. |
| Local | `SlayerClient(storage=YAMLStorage(base_dir="./slayer_data"))` | Runs SLayer in your process. |

Local mode works with any store, such as `SQLiteStorage`. See [Storage](../configuration/storage.md).

Two options work in local mode only. In remote mode they raise an error.

- `policy=` limits every query to one tenant's rows. See [Row-level security](../concepts/row-level-security.md).
- `client_factory=` sends every database call through your own client. See [SQL clients](../configuration/sql-clients.md).

## Examples

The examples use local mode and run on the bundled demo (`slayer datasources create demo --ingest`).

### Run a query

`query_sync` returns a response. `data` is a list of rows.

```python
result = client.query_sync({"dimensions": ["orders.status"], "metrics": ["count(orders.*)"]})
print(result.data)
```

```text
[{'orders.status': 'cancelled', 'orders._count': 8300}, {'orders.status': 'completed', 'orders._count': 247716}, {'orders.status': 'refunded', 'orders._count': 19149}]
```

### Use async code

In async code or a notebook, `await` the method. Elsewhere, `run_sync` runs any async method, including those
without a `_sync` twin.

```python
from slayer.async_utils import run_sync

result = await client.query({"metrics": ["count(orders.*)"]})
hits = run_sync(client.search(question="net revenue"))
```

### Run a query list

A list of queries runs as one [query list](../concepts/saved-and-multistage-queries.md#query-lists). The last query
reads the earlier ones by name.

```python
result = client.query_sync([
    {"name": "by_customer", "dimensions": ["orders.customer_id"],
     "metrics": [{"metric": "sum(orders.order_total)", "alias": "spend"}]},
    {"metrics": ["avg(by_customer.spend)"]},
])
print(result.data)
```

```text
[{'by_customer.spend_avg': 1698.2610986547086}]
```

### Run a saved query by name

A string runs a query-backed dataset, such as `monthly_revenue` from [Datasets](../concepts/datasets.md) once you save
it. `refine` adds parts to it for this run.

```python
result = client.query_sync("monthly_revenue", refine={"filters": ["stores.name = 'Chicago'"], "limit": 2})
```

### See what your agent sees

`inspect_sync` returns the same text as the MCP `inspect` tool.

```python
print(client.inspect_sync(reference="jaffle_shop.orders", entity_type="dataset"))
```

```text
# `orders`
Customer orders — one row per order. Monetary amounts are in dollars. The fact table at the center of the demo: has relationships to customers and stores, and is referenced by items.
Fields: id, customer_id, ordered_at, store_id, subtotal, tax_paid, order_total, status, item_skus
Metrics: total_revenue, net_sales, tax_collected, order_count, unique_customers, avg_order_value, effective_tax_rate, sales_weighted_aov
Aggregations: weighted_avg
Relationships to: customers, stores
```

### Save a memory and search

<a id="memories-semantic-search"></a>A memory is a note your agent finds through `search`. See [Memories](../concepts/memories.md) and
[Search](../concepts/search.md).

```python
run_sync(client.save_memory(
    learning="Count only completed orders for net revenue.",
    linked_entities=["jaffle_shop.orders.status"],
    id="kb.orders.net",
))

response = run_sync(client.search(question="net revenue", max_results=3))
for hit in response.results:
    print(hit.kind, hit.id)
```

```text
memory kb.orders.net
metric jaffle_shop.orders.total_revenue
metric jaffle_shop.orders.net_sales
```

### Run SLayer SQL

`execute_slayer_sql_sync` runs a [SLayer SQL](../interfaces/slayer-sql.md) statement. `parameters` fills its `$1`,
`$2` and so on, and takes Python dates and decimals.

```python
import datetime

result = client.execute_slayer_sql_sync(
    "SELECT status, AGG(order_count) AS orders FROM jaffle_shop.orders "
    "WHERE ordered_at >= $1 GROUP BY status ORDER BY status",
    parameters=[datetime.date(2024, 1, 1)],
)
print(result.data)
```

```text
[{'status': 'cancelled', 'orders': 8300}, {'status': 'completed', 'orders': 247716}, {'status': 'refunded', 'orders': 19149}]
```

### Ask which population to use

`recommend_population` takes the fields and metrics you want and suggests a
[population](../concepts/cross-dataset-queries.md).

<!-- doc-check: not-a-query -->
```python
recommendation = client.recommend_population_sync(["count(orders.*)", "customers.name"])
print(recommendation.population, recommendation.message)
```

```text
customers All items are reachable from 'customers'.
```

## Ossie documents

Four functions import and export [Ossie](../osi/osi_import.md) documents. They are async and take a store or an
engine, not a client.

```python
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.osi.exporter import export_osi
from slayer.osi.importer import import_osi

storage = YAMLStorage(base_dir="./slayer_data")
engine = SlayerQueryEngine(storage=storage)

exported = run_sync(export_osi(engine=engine, datasource="jaffle_shop"))
open("shop.osi.yaml", "w").write(exported.text)

imported = run_sync(import_osi(storage=storage, path="shop.osi.yaml", data_source="jaffle_shop"))
print(imported.stored)
```

```text
['jaffle_shop']
```

| Function | Module | What it does |
|----------|--------|--------------|
| `import_osi(storage=, path=, data_source=, engine=None)` | `slayer.osi.importer` | Imports a file or a folder. The result lists what was `stored` and `refused`. |
| `export_osi(engine=, datasource=, datasets=None, extensions=True, layout="flat", out=None)` | `slayer.osi.exporter` | Exports a datasource as one document. `layout="split"` writes a folder to `out`. |
| `export_ontology(storage=, name=)` | `slayer.osi.exporter` | Returns an ontology's stored text. |
| `export_ontology_mapping(storage=, data_source=, name=)` | `slayer.osi.exporter` | Returns a mapping's stored text. |

The results of `import_osi` and `export_osi` have `render_report()`, which lists what changed or was left out. See [Importing](../osi/osi_import.md)
and [Exporting](../osi/osi_export.md).

## SLayer's SQLite functions on your own connection

SLayer's SQL for SQLite uses functions of its own, such as `median`. To run the output of `sql_sync` on a connection
you open yourself, register them first:

```python
import sqlite3

from slayer.sql.dialects.sqlite import register_sqlite_udfs

connection = sqlite3.connect("shop.db")
register_sqlite_udfs(connection)
```

## The query engine

Use the query engine for the tasks the client does not cover. It runs queries the same way as a client in local mode.

```python
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.yaml_storage import YAMLStorage

engine = SlayerQueryEngine(storage=YAMLStorage(base_dir="./slayer_data"))

result = engine.execute_sync(query={"dimensions": ["orders.status"], "metrics": ["count(orders.*)"]})
print(result.data)
```

| Task | Call |
|------|------|
| Run a query | `engine.execute_sync(query=...)`, or `await engine.execute(...)`. |
| Run [SLayer SQL](../interfaces/slayer-sql.md) | `engine.execute_slayer_sql_sync(text)`, or `await engine.execute_slayer_sql(text)`. |
| Draft datasets from a database | `engine.ingest_sync(datasource)`. Save each one with `storage.save_dataset`. See [Ingestion](../concepts/ingestion.md). |
| Compare datasets with the database | `await engine.validate_datasets()`, then `await engine.apply_drift_deletes(...)`. See [Schema drift](../concepts/schema-drift.md). |
| Limit every query to one tenant | `SlayerQueryEngine(storage=..., policy=...)`. See [Row-level security](../concepts/row-level-security.md). |
| Use your own database client | `SlayerQueryEngine(storage=..., client_factory=...)`. See [SQL clients](../configuration/sql-clients.md). |
| Serve REST or MCP from your process | `create_app(storage=...)` in `slayer.api.server`, and `create_mcp_server(storage=...)` in `slayer.mcp.server`. |
| Serve your own help topics | Pass `help_catalog=` to `create_app` or `create_mcp_server`. Build it with `builtin_catalog().compose(...)` from `slayer.help`. See [Help topics](mcp.md#help-topics). |

Storage methods are async. In sync code, wrap them with `run_sync` from `slayer.async_utils`.

`create_app` and `create_mcp_server` take `ingest_on_startup=True`, as the CLI does. `create_app` also takes
`graphiql=True` to serve the GraphiQL page.

Call `engine.close()` when you are done with an engine over an in-memory SQLite datasource. It frees the memory that
database holds, and its tables are gone. Without the call, the memory stays in use until Python collects the engine.

### SLayer SQL from Python

The client and the engine both run [SLayer SQL](../interfaces/slayer-sql.md). Each method has a `_sync` twin.

| Function | What it does |
|----------|--------------|
| `client.execute_slayer_sql(text, …)` | Runs a statement, in local or remote mode. Takes `variables`, `parameters`, `dry_run`, `explain`, `data_source` and `conformance`. |
| `engine.execute_slayer_sql(text, …)` | The same, plus `row_cap`: the most rows a statement without its own `LIMIT` returns. |
| `engine.describe_slayer_sql(text)` | Returns the result columns and their types. Reads no database. |
| `slayer.lang.to_slayer_sql(query)` | Writes a JSON query, or a query list, as one SLayer SQL statement. |

## OpenTelemetry in your own app

SLayer as a library never turns [OpenTelemetry](opentelemetry.md) on by itself. Set up your OTel providers as usual,
then call `otel.instrument()`. SLayer sends its traces and metrics through your providers. Your logging setup decides
what happens to SLayer's log records.

```python
from slayer import otel

otel.instrument()  # uses your global tracer and meter providers
otel.instrument(tracer_provider=my_tracer_provider, meter_provider=my_meter_provider, capture_content=True)
```

| Function | What it does |
|---|---|
| `otel.instrument(tracer_provider=None, meter_provider=None, capture_content=False)` | Starts sending spans and metrics. Without providers, it uses the global ones. |
| `otel.uninstrument()` | Stops sending them. |
| `otel.is_active()` | Returns `True` while SLayer is instrumented. |

## Reference

### Methods

Each row lists the async method first, then its `_sync` twin when there is one.

**Query**

| Method | What it does |
|--------|--------------|
| `query`, `query_sync` | Runs a query and returns a [response](#response). |
| `query_df` | Runs a query and returns a pandas DataFrame. Sync only. |
| `sql`, `sql_sync` | Returns the SQL without running it. |
| `execute_slayer_sql`, `execute_slayer_sql_sync` | Runs a [SLayer SQL](../interfaces/slayer-sql.md) statement and returns a [response](#response). |
| `explain`, `explain_sync` | Returns the database's plan for the query. |
| `recommend_population`, `recommend_population_sync` | Suggests a population for a list of fields and metrics. |

**Find your way**

| Method | What it does |
|--------|--------------|
| `inspect`, `inspect_sync` | Describes one entity, a list of them, or every dataset, datasource or help topic. |
| `search` | Finds the datasets, fields, metrics and memories that match. |

**Memories**

| Method | What it does |
|--------|--------------|
| `save_memory` | Saves a note, or an example query. The response has the memory's id. |
| `forget_memory` | Deletes a memory by id. |

**Datasets and datasources**

| Method | What it does |
|--------|--------------|
| `list_datasets`, `list_datasets_sync` | Lists the datasets. The sync form calls a server, even in local mode. |
| `get_dataset`, `get_dataset_sync` | Returns one dataset, with `source_statement` when it was saved from a SLayer SQL statement. The sync form calls a server, even in local mode. |
| `create_dataset` | Saves a dataset from a dict. |
| `list_datasources` | Lists the datasources. Calls a server, even in local mode. |
| `create_datasource` | Adds a datasource. Calls a server, even in local mode. |
| `get_datasource_priority` | Returns the datasource priority list. |
| `set_datasource_priority` | Sets which datasource wins when several have a dataset of the same name. |

### Semantic models

Every method has a `_sync` twin. See [Semantic models](../concepts/semantic-models.md).

| Method | What it does |
|--------|--------------|
| `list_semantic_models(data_source=None)` | Lists the models, each as `{"data_source": ..., "name": ...}`. |
| `get_semantic_model(name, data_source=)` | Returns a model's stored text, or `None`. |
| `create_semantic_model(data_source=, content=)` | Creates a model from an Ossie document. |
| `create_semantic_model(data_source=, name=, datasets=)` | Creates a model by moving existing datasets into it. |
| `edit_semantic_model(name, data_source=, ...)` | Changes a model in place, such as its metrics or relationships. |
| `replace_semantic_model(name, data_source=, content=)` | Replaces a model's text. |
| `delete_semantic_model(name, data_source=)` | Deletes a model and its datasets. Returns `False` if there is none. |

`create_semantic_model` and `edit_semantic_model` also take `layout`: `flat` or `split`.

### Ontologies and mappings

Every method has a `_sync` twin. See [Ontologies and mappings](../concepts/ontologies.md).

| Method | What it does |
|--------|--------------|
| `list_ontologies()` | Lists the ontologies, each as `{"name": ...}`. |
| `get_ontology(name)` | Returns an ontology's stored text, or `None`. |
| `create_ontology(content=)` | Saves an ontology under its own name, and returns the name. |
| `replace_ontology(name, content=)` | Replaces an ontology's text. |
| `delete_ontology(name)` | Deletes an ontology. Returns `False` if there is none. |
| `list_ontology_mappings(data_source=None)` | Lists the mappings. |
| `get_ontology_mapping(name, data_source=)` | Returns a mapping's stored text, or `None`. |
| `create_ontology_mapping(data_source=, content=)` | Saves a mapping, and returns notes about it. |
| `replace_ontology_mapping(name, data_source=, content=)` | Replaces a mapping's text. |
| `delete_ontology_mapping(name, data_source=)` | Deletes a mapping. Returns `False` if there is none. |

`content` is YAML or JSON text, or a dict. The create and replace methods take `warnings_out`, a list that receives
the mismatches a save finds.

### Query arguments

`query`, `sql`, `explain`, their `_sync` twins and `query_df` take these.

| Argument | What it does |
|----------|--------------|
| `query` | A query dict, a list of query dicts, or the name of a saved query. |
| `variables` | Values for `{placeholders}`. They override saved defaults. See [Variables](../concepts/filters.md#variables). |
| `refine` | Parts to add to a saved query run by name. |
| `dry_run` | `True` builds the SQL without running it. `query` and `query_sync` only. |
| `explain` | `True` returns the database's plan. `query` and `query_sync` only. |
| `conformance` | `"ossie"` runs the query under [Ossie Layer 3](../interfaces/ossie-layer-3.md) rules. Not on `query_df`. |
| `result_binding` | `"json"` (default) or `"sql"`: how an Ossie Layer 3 result names its columns. |

### Response

| Field | What it holds |
|-------|---------------|
| `data` | The rows. Each row maps column names to values. |
| `columns` | The column names, in order. |
| `row_count` | The number of rows. |
| `sql` | The SQL that ran. |
| `attributes` | Each column's label and format. |
| `warnings` | Notes about how SLayer read the query. See [Response](../concepts/queries.md#response). |
| `population`, `population_inferred`, `row_sources` | Where the rows came from. See [Population](../concepts/queries.md#population). |
| `time_zone` | The query's time zone, or `None`. |
| `rows`, `result_columns` | Rows as lists, and each column's details. Filled for Ossie Layer 3 queries. |

### `inspect` arguments

| Argument | What it does |
|----------|--------------|
| `reference` | One name, a list of names of one kind, or `None` to list every dataset, datasource or help topic. |
| `entity_type` | Required. The kind: `datasource`, `dataset`, `field`, `metric`, `aggregation`, `memory`, `semantic_model`, `ontology`, `ontology_mapping` or `help`. |
| `compact` | `True` (default) returns a short summary, with one line per memory about the entity. `False` returns everything, with sample rows and those memories in full. |
| `format` | `"markdown"` (default) or `"json"`. |
| `num_rows`, `show_sql`, `sections` | For a dataset: how many sample rows, whether to show SQL, and which sections. |
| `descriptions_max_chars` | Cuts each description to this length. |

[MCP](mcp.md) describes the same arguments in full.

### `search` arguments

All are keywords. See [Search](../concepts/search.md) for what each does.

| Argument | What it does |
|----------|--------------|
| `question` | A question in plain words. |
| `entities` | Names of datasets, fields or metrics. |
| `query` | A draft query. |
| `datasource` | Keeps results to one datasource. |
| `max_results` | The most hits to return. Default 10. |
| `kinds` | Keeps only these kinds of hit, such as `["field", "metric"]`. Default: every kind but `help`. |
| `cypher_filter` | Deprecated. Use `kinds`. See [Upgrading](../upgrading/help-and-search.md). |
| `compact` | `True` (default) returns one-line hits. `False` fills each hit's `text`. |

### Helper functions

| Function | Module | What it does |
|----------|--------|--------------|
| `register_sqlite_udfs(connection)` | `slayer.sql.dialects.sqlite` | Adds SLayer's SQLite functions to a connection. See [above](#slayers-sqlite-functions-on-your-own-connection). |
| `register_name_warnings(engine)` | `slayer.graphql` | Makes dataset saves through your own engine warn about names that [GraphQL](graphql.md) leaves out. `slayer serve` does this already. |

### Other arguments

| Method | Arguments |
|--------|-----------|
| `save_memory` | `learning`, `linked_entities` (names, or a query dict), optional `id` and `description`. `linked_entities` may be left out when `learning` links a name. |
| `forget_memory` | The memory's id. |
| `recommend_population` | A list of fields and metrics, optional `data_source` and `root_hint`. |
| `list_datasets`, `get_dataset` | Optional `data_source`. `get_dataset` also takes the name. |
| `create_dataset`, `create_datasource` | A dict in the same shape as the YAML. A [composite dataset](../concepts/composite-datasets.md)'s dict holds `composite`. |
| `set_datasource_priority` | A list of datasource names, most preferred first. |

## Worth knowing

- **Remote mode raises the same errors as local mode.** A query the server refuses raises its error class again, such
  as `MeasureTypeError`.
- **Import from `slayer.client.slayer_client`.** `from slayer.client import SlayerClient` fails.
- **Some methods always call a server.** `list_datasources`, `create_datasource`, `list_datasets_sync` and
  `get_dataset_sync` fail in local mode without one. Use `list_datasets`, `get_dataset` or the CLI instead.
- **Local and remote mode return different types from `list_datasets` and `get_dataset`.** Local mode returns names
  and dataset objects. Remote mode returns dicts.

## See also

- [Python quickstart](../getting-started/python.md): install SLayer and run your first query from Python.
- [Queries](../concepts/queries.md): what a query can ask for.
- [REST API](rest-api.md): the server that remote mode calls.
- [MCP](mcp.md): how your agent reaches SLayer.
