# REST API Setup — App Developers

Use SLayer from any language via HTTP. No Python needed in your application — just start the server and call the API.

## Install and start

```bash
uv tool install motley-slayer
slayer serve
```

For databases other than SQLite, add the driver extra (see [full list](../configuration/datasources.md#database-drivers)):

```bash
uv tool install 'motley-slayer[postgres]'
```

The API runs at `http://localhost:5143`. MCP is also served at `/mcp` (Streamable HTTP); the SSE endpoint at `/mcp/sse` is deprecated.

## Connect a database

Create a datasource config file:

```yaml
# slayer_data/datasources/my_pg.yaml
name: my_pg
type: postgres
host: localhost
port: 5432
database: myapp
username: analyst
password: ${DB_PASSWORD}
```

The recommended one-shot is to start the server with `--ingest-on-startup`, which walks every configured datasource on boot and runs idempotent auto-ingestion before the port opens:

```bash
slayer serve --ingest-on-startup
```

Or ingest manually (re-runnable without restarting the server):

```bash
slayer ingest --datasource my_pg
```

For clients that should only query, restart the server once ingested with `slayer serve --read-only-storage`, which serves no write route (see [Read-only storage](../configuration/storage.md#read-only-storage)).

Or do everything via the API:

```bash
# Create datasource
curl -X POST http://localhost:5143/datasources \
  -H "Content-Type: application/json" \
  -d '{"name": "my_pg", "type": "postgres", "host": "localhost", "database": "myapp", "username": "analyst", "password": "secret"}'

# Ingest datasets
curl -X POST http://localhost:5143/ingest \
  -H "Content-Type: application/json" \
  -d '{"datasource": "my_pg"}'
```

## Query

```bash
# Count orders by status
curl -X POST http://localhost:5143/query \
  -H "Content-Type: application/json" \
  -d '{
    "population": "orders",
    "metrics": ["count(orders.*)"],
    "dimensions": ["orders.status"]
  }'
```

Response:

```json
{
  "data": [
    {"orders.status": "completed", "orders._count": 248238},
    {"orders.status": "refunded", "orders._count": 19288},
    {"orders.status": "cancelled", "orders._count": 8315}
  ],
  "columns": ["orders.status", "orders._count"],
  "row_count": 3
}
```

## More examples

```bash
# Monthly revenue over the last 12 months
curl -X POST http://localhost:5143/query \
  -H "Content-Type: application/json" \
  -d '{
    "population": "orders",
    "metrics": ["sum(orders.order_total)"],
    "time_dimensions": [{"field": "orders.ordered_at", "granularity": "month", "date_range": "last 12 months"}]
  }'

# Top 5 customers
curl -X POST http://localhost:5143/query \
  -H "Content-Type: application/json" \
  -d '{
    "population": "orders",
    "metrics": ["sum(orders.order_total)"],
    "dimensions": ["customers.name"],
    "order": [{"field": "sum(orders.order_total)", "direction": "desc"}],
    "limit": 5
  }'

# List datasets
curl http://localhost:5143/datasets

# Get dataset details
curl http://localhost:5143/datasets/orders
```

## Verify it works

```bash
# Health check
curl http://localhost:5143/health
# {"status": "ok"}

# List datasets (should return your ingested datasets)
curl http://localhost:5143/datasets
```

If `/datasets` returns an empty list, restart with `slayer serve --ingest-on-startup` or run `slayer ingest --datasource my_pg`.

## Search & memories

`POST /search` returns memories and canonical entity discovery hits in a single flat ranked list, fused across up to three channels (BM25 over memory entity tags + Tantivy full-text + optional dense embeddings via `motley-slayer[advanced_search]` plus a provider API key).

```bash
# Question-driven
curl -X POST http://localhost:5143/search \
  -H "Content-Type: application/json" \
  -d '{"question": "What should I know about refunds?", "max_results": 10}'

# Entity-driven; cypher_filter narrows to memories only (naive form, always available)
curl -X POST http://localhost:5143/search \
  -H "Content-Type: application/json" \
  -d '{
    "entities": ["jaffle_shop.orders.status"],
    "cypher_filter": "MATCH (n:Memory) RETURN n.id AS id"
  }'

# Persist a learning so the next session inherits it
curl -X POST http://localhost:5143/memories \
  -H "Content-Type: application/json" \
  -d '{
    "learning": "Refunded and cancelled orders keep their order_total; count only completed orders for net revenue",
    "linked_entities": ["jaffle_shop.orders.status", "jaffle_shop.orders.order_total"],
    "id": "kb.orders.refunds"
  }'

# Delete (cascade-strips memory:<id> refs)
curl -X DELETE http://localhost:5143/memories/kb.orders.refunds
```

Each hit in the response carries a `kind` discriminator (`"memory"` for prior notes, `"datasource"` / `"dataset"` / `"field"` / `"metric"` / `"aggregation"` for entity discovery hits) and a `score`. `cypher_filter` accepts full openCypher when `advanced_search` is installed (LadybugDB property graph with `Memory` / `Datasource` / `Dataset` / `DatasetField` / `Metric` / `Aggregation` nodes and `MENTIONS` / `CONTAINS` / `RELATIONSHIPS` edges); without the extra, only the naive `MATCH (n:Label) RETURN n.id AS id` kind-filter form is accepted — anything richer returns HTTP 400. See [Search](../concepts/search.md), [Memories](../concepts/memories.md), and the [REST API Reference](../reference/rest-api.md#memories-semantic-search).

## Using from other languages

SLayer is just HTTP + JSON — use any HTTP client. The same server also answers typed GraphQL queries at `/graphql`; see [GraphQL API](../reference/graphql.md).

**JavaScript:**
```javascript
const res = await fetch("http://localhost:5143/query", {
  method: "POST",
  headers: {"Content-Type": "application/json"},
  body: JSON.stringify({
    "population": "orders",
    "metrics": ["count(orders.*)"],
    "dimensions": ["orders.status"],
  }),
});
const {data} = await res.json();
```

**Go:**
```go
body := `{"population": "orders", "metrics": ["count(orders.*)"]}`
resp, _ := http.Post("http://localhost:5143/query", "application/json", strings.NewReader(body))
```

See the [REST API Reference](../reference/rest-api.md) for all endpoints.
