# REST API

Apps call SLayer over HTTP, from any language. They send the same query as your agent and get the rows as JSON.

## 1. Start the server

Install SLayer as in the [Quickstart](index.md#1-install-slayer). Then start the server with the demo database:

```bash
slayer serve --demo
```

The API is at `http://localhost:5143`. `curl http://localhost:5143/health` returns `{"status":"ok"}`.

## 2. Send the query

```bash
curl -X POST http://localhost:5143/query \
  -H "Content-Type: application/json" \
  -d '{"metrics": ["orders.total_revenue"], "dimensions": ["stores.name"]}'
```

## 3. See the rows

The rows are in `data`:

```json
{
  "data": [
    {"stores.name": "Brooklyn", "orders.total_revenue": 1454657.9},
    {"stores.name": "Chicago", "orders.total_revenue": 149107.18},
    {"stores.name": "Philadelphia", "orders.total_revenue": 1303962.44},
    {"stores.name": "San Francisco", "orders.total_revenue": 121970.28}
  ],
  "columns": ["stores.name", "orders.total_revenue"],
  "row_count": 4
}
```

The response has more keys, such as each column's label and format. The
[REST API reference](../reference/rest-api.md#post-query-response) lists them.

## More

- **[REST API reference](../reference/rest-api.md)**: every endpoint, for queries, datasets, datasources and memories.
- **[GraphQL](../reference/graphql.md)**: the same server answers typed queries at `/graphql`.
- **[MCP](mcp.md)**: the same server serves agents at `/mcp`.
