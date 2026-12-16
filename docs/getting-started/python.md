# Python Setup — SDK & Embedded Use

Use SLayer as a Python library — either as a client to a running server, or embedded directly in your application with no server at all.

## Install

```bash
pip install motley-slayer                # Base (SQLite works out of the box)
pip install motley-slayer[all]           # Everything
```

For specific database drivers or optional extras, see the [full list](../configuration/datasources.md#database-drivers):

```bash
pip install motley-slayer[postgres]      # PostgreSQL driver
pip install motley-slayer[client]        # httpx + pandas for remote mode
```

## Embedded mode (no server)

Use SLayer directly in your Python code — no HTTP, no server process:

```python
from slayer.async_utils import run_sync
from slayer.core.models import DatasourceConfig
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.yaml_storage import YAMLStorage

# Set up storage and an engine over it
storage = YAMLStorage(base_dir="./slayer_data")
engine = SlayerQueryEngine(storage=storage)

# Connect a database
ds = DatasourceConfig(
    name="my_pg",
    type="postgres",
    host="localhost",
    database="myapp",
    username="analyst",
    password="${DB_PASSWORD}",  # resolved from env vars
)
run_sync(storage.save_datasource(ds))

# Auto-generate datasets from schema, reading the database through the engine's client
datasets = engine.ingest_sync(ds, schema="public")
for dataset in datasets:
    run_sync(storage.save_dataset(dataset))
    print(f"  {dataset.name}: {len(dataset.fields)} fields, {len(dataset.metrics)} metrics")
```

Storage methods are async: `await` them inside async code, or wrap them with `run_sync` as above.

The free functions `ingest_datasource(ds, client=...)` and `ingest_datasource_report(ds, client=...)` take the client explicitly (`engine.client_for(ds)`), and the dbt converter reads the database only through `await converter.collect_metadata(client=engine.client_for(ds))` before `convert()`.

## Query

```python
engine = SlayerQueryEngine(storage=storage)

result = engine.execute_sync(query={
    "population": "orders",
    "metrics": ["count(orders.*)", "sum(orders.order_total)"],
    "dimensions": ["orders.status"],
})

for row in result.data:
    print(row)
# {"orders.status": "completed", "orders._count": 248238, "orders.order_total_sum": 2822104.17}
```

A SQL statement runs the same way; a dataset's metrics are its measure columns, evaluated by `AGG` (see [SLayer SQL](../interfaces/slayer-sql.md)):

```python
result = engine.execute_slayer_sql_sync(
    "SELECT status, COUNT(*) AS n, SUM(order_total) AS total FROM orders GROUP BY status"
)
```

Call `engine.close()` when you are done with an engine over an in-memory SQLite datasource (`":memory:"`) to dispose its private connection.

Pass `client_factory=` to `SlayerQueryEngine` (or the local-mode client) to run every database access through your own client, such as a credential-holding gateway — see [SQL Clients](../configuration/sql-clients.md).

The response object:

```python
result.data        # list of row dicts
result.columns     # list of column names
result.row_count   # number of rows
result.sql         # generated SQL (when dry_run or explain is set)
result.attributes  # ResponseAttributes with .dimensions and .metrics dicts
```

### Tenant scoping (row-level security)

Pass a `policy=` to the engine (or the local-mode client) to silently scope
every query to one tenant — joins, sub-queries, and sample data included. The
agent cannot read, override, or disable it:

```python
from slayer.core.policy import SessionPolicy, ColumnFilterRuleset

engine = SlayerQueryEngine(storage=storage, policy=SessionPolicy(
    ruleset=ColumnFilterRuleset(column="organization_uuid", value="7ef3..."),
))
```

See [Row-Level Security](../concepts/row-level-security.md) for the full model.

## Remote mode (client → server)

Connect to a running SLayer server:

```python
from slayer.client.slayer_client import SlayerClient

# Connect to remote server
client = SlayerClient(url="http://localhost:5143")

# Query — returns SlayerResponse (same as embedded mode)
result = client.query_sync({
    "population": "orders",
    "metrics": ["count(orders.*)"],
    "dimensions": ["orders.status"],
})
print(result.data)
```

## DataFrame integration

```python
# With pandas (requires motley-slayer[client] extra)
df = client.query_df({
    "population": "orders",
    "metrics": ["count(orders.*)", "sum(orders.order_total)"],
    "dimensions": ["orders.status"],
})
print(df)
```

## SQLite storage

For single-file storage instead of YAML directories:

```python
from slayer.storage.sqlite_storage import SQLiteStorage

storage = SQLiteStorage(db_path="slayer.db")
# Use exactly like YAMLStorage
```

Or use the factory:

```python
from slayer.storage.base import resolve_storage

storage = resolve_storage("./slayer_data")   # YAML
storage = resolve_storage("slayer.db")       # SQLite
```

## Verify it works

```python
from slayer.async_utils import run_sync
from slayer.storage.base import resolve_storage
from slayer.engine.query_engine import SlayerQueryEngine

storage = resolve_storage("./slayer_data")
engine = SlayerQueryEngine(storage=storage)

# Should list your ingested datasets
print(run_sync(storage.list_datasets()))

# Should return data
result = engine.execute_sync(query={"population": "orders", "metrics": ["count(orders.*)"]})
print(f"{result.row_count} row(s), columns: {result.columns}")
```

## Search & memories

`SlayerClient.search`, `save_memory`, and `forget_memory` are the single retrieval surface for prior notes **and** canonical entity discovery. All three are async; wrap them with `run_sync` for synchronous use. Local mode (`storage=`) goes through `SearchService` / `MemoryService` directly; remote mode (`url=`) POSTs to `/search` / `/memories`.

```python
from slayer.async_utils import run_sync

# Save a learning so the next session inherits it
run_sync(client.save_memory(
    learning="Refunded and cancelled orders keep their order_total; count only completed orders for net revenue",
    linked_entities=["jaffle_shop.orders.status", "jaffle_shop.orders.order_total"],
    id="kb.orders.refunds",   # optional; auto-allocated if omitted
))

# Three retrieval channels (BM25 + Tantivy + optional dense embeddings)
# fused into one flat ranked list:
resp = run_sync(client.search(
    question="What should I know about refunds?",
    max_results=10,
))

for hit in resp.results:
    # kind: "memory" | "datasource" | "dataset" | "field" | "metric" | "aggregation"
    # hit.query is not None marks a saved example query
    print(hit.kind, hit.id, round(hit.score, 3), hit.text[:80])
```

`client.search` also accepts `cypher_filter` for graph-shaped narrowing — full openCypher with the `advanced_search` extra (LadybugDB property graph with `Memory` / `Datasource` / `Dataset` / `DatasetField` / `Metric` / `Aggregation` nodes and `MENTIONS` / `CONTAINS` / `RELATIONSHIPS` edges), naive `MATCH (n:Label) RETURN n.id AS id` kind-filter otherwise. Without `advanced_search` (or a provider API key) the dense-embedding channel emits a single warning into `SearchResponse.warnings` and search degrades to BM25 + Tantivy. Field hits embed the structured `sampled_values` snapshot (top 50 by frequency, JSON-encoded; overflow fields are marked `50+ distinct` in the text snapshot); stale profiles are refreshed lazily inside `search()`.

See [Search](../concepts/search.md), [Memories](../concepts/memories.md), and the [Python Client Reference](../reference/python-client.md#memories-semantic-search) for the full signature.

## Embedded REST / MCP servers

`create_app` also serves [GraphQL](../reference/graphql.md) at `/graphql`; pass `graphiql=True` to serve the GraphiQL page too.

If you're mounting SLayer's REST or MCP surface inside your own process and want datasets freshly ingested by the time the server starts handling requests, pass `ingest_on_startup=True` to the constructor:

```python
from slayer.api.server import create_app
from slayer.mcp.server import create_mcp_server

app = create_app(storage=storage, ingest_on_startup=True)
mcp = create_mcp_server(storage=storage, ingest_on_startup=True)
```

The constructor runs idempotent auto-ingestion across every configured datasource **before returning** the app/server object. Same opt-in / continue-on-failure / read-only-drift semantics as the CLI flag. See [Ingesting at Startup](../concepts/ingestion.md#ingesting-at-startup).

See the [Python Client Reference](../reference/python-client.md) for the full API.
