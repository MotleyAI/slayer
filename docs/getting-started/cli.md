# CLI Setup — Terminal Users

Query your database from the command line. No Python code needed — just install and go.

## Install

```bash
uv tool install motley-slayer
```

For databases other than SQLite, add the driver extra (see [full list](../configuration/datasources.md#database-drivers)):

```bash
uv tool install 'motley-slayer[postgres]'
```

## Quick demo: Jaffle Shop

If you just want to kick the tyres, spin up the bundled Jaffle Shop dataset in one command:

```bash
slayer datasources create demo --ingest
slayer query '{"population": "orders", "metrics": ["count(orders.*)"]}'
```

This generates ~2 years of synthetic coffee-shop data into a local DuckDB file under your storage directory and ingests the datasets (`customers`, `orders`, `items`, `products`, `regions`, `stores`, `supplies`, `tweets`, `loyalty_accounts`, `promotions`). The demo datasets come pre-enriched with a curated semantic layer: field labels and descriptions, currency/percent formats, ready-made metrics (`total_revenue`, `avg_order_value`, `effective_tax_rate`, `unique_customers`, …), and a custom-aggregation example (`weighted_avg` defaulting its weight to `subtotal`) — so `datasets_summary` / `inspect` output is informative out of the box and there are saved metrics to query by name:

```bash
slayer query '{"population": "orders", "metrics": ["orders.total_revenue", "orders.avg_order_value"], "dimensions": ["stores.name"]}'
```

Monetary columns (`price`, `subtotal`, `tax_paid`, `order_total`, `cost`) are stored as exact `DECIMAL(12,2)` dollars, so revenue sums carry no floating-point noise. Re-running is idempotent — an up-to-date DuckDB is reused (one built with an older schema or by another generator is regenerated), and ingestion plus enrichment are additive-only (missing relationships are added; your edits to labels, descriptions, or metrics are never overwritten). The data is seeded, so every build with the same jafgen and Faker versions, the same SLayer seed recipe and the same years gives the same rows, apart from the date shift. Override the years with `--years N` (default: reuse the existing demo, else 2); an explicit `--years` that differs from the existing demo's rebuilds it. `slayer mcp --demo` answers the MCP handshake at once and builds the demo in the background; the first tool call waits for it. Only the first four bundled stores open within the first two years — bump `--years` to 4+ if you want all six.

Pre-populate once and `--demo` is instant afterwards:

```bash
slayer datasources create demo --ingest --yes      # builds and ingests upfront
slayer mcp --demo                                  # subsequent runs reuse the DuckDB
```

DuckDB and `jafgen` ship with `motley-slayer`, so no extra install is needed.

You can also preload the demo at server startup:

```bash
slayer serve --demo         # API server on :5143 with the demo ready to query
slayer mcp --demo           # MCP server with the demo ready for your agent
```

## Connect a database

Point `slayer datasources create` at a connection URL. The datasource name is derived from the database portion of the URL (override with `--name`). Pass `--ingest` to also auto-generate datasets in one shot:

```bash
# Postgres (use ${ENV_VAR} to keep secrets out of shell history)
slayer datasources create postgresql://analyst:${DB_PASSWORD}@localhost/myapp --ingest

# SQLite / DuckDB — name comes from the filename stem
slayer datasources create sqlite:///path/to/app.db --ingest

# Override the auto-derived name
slayer datasources create duckdb:///tmp/data.duckdb --name warehouse --ingest
```

Test the connection:

```bash
slayer datasources test myapp
# OK — connected to 'myapp' (postgres).
```

## Ingest datasets

`--ingest` on `create` is shorthand for creating the datasource and immediately running ingestion. To re-ingest an existing datasource later:

```bash
slayer ingest --datasource myapp
# Created: orders (6 fields)
# Created: customers (4 fields)
# Created: regions (3 fields)
```

Optionally filter tables:

```bash
slayer ingest --datasource myapp --schema public --include orders,customers
slayer ingest --datasource myapp --exclude migrations,django_session
```

The same `--schema`, `--include`, and `--exclude` flags work on `datasources create --ingest` too.

## Query

```bash
# Count orders by status
slayer query '{"population": "orders", "metrics": ["count(orders.*)"], "dimensions": ["orders.status"]}'

# From a file
slayer query @query.json

# Output as JSON (pipe-friendly)
slayer query @query.json --format json

# Preview the generated SQL without running it
slayer query @query.json --dry-run

# Show execution plan
slayer query @query.json --explain
```

## Explore datasets

```bash
slayer datasets list
slayer datasets show orders
slayer datasources list
```

## Verify it works

After install + ingest, this should return data:

```bash
slayer query '{"population": "orders", "metrics": ["count(orders.*)"]}'
```

Expected output:

```
orders._count
-------------
275K

1 row(s)
```

If you see "Dataset 'orders' not found", check that `slayer ingest` ran successfully and that `--storage` points to the right location.

## Search & memories

`slayer search` runs semantic retrieval over memories and canonical entities (datasets, fields, named metrics, custom aggregations). Three channels run in parallel — BM25 over memory entity tags, Tantivy full-text, and (with `motley-slayer[advanced_search]` plus a provider API key) dense embeddings — and are RRF-fused into a single ranked list.

```bash
# Entity-driven
slayer search --entity jaffle_shop.orders.order_total

# Question-driven
slayer search --question "What stores are in jaffle_shop?"

# Graph-narrow with cypher_filter (naive form, always available)
slayer search --question "Brooklyn POS" \
  --cypher-filter 'MATCH (n:Memory) RETURN n.id AS id'
```

`--cypher-filter` accepts full openCypher when `advanced_search` is installed (LadybugDB property graph with `Memory` / `Datasource` / `Dataset` / `DatasetField` / `Metric` / `Aggregation` nodes and `MENTIONS` / `CONTAINS` / `RELATIONSHIPS` edges). Without the extra, only the naive `MATCH (n:Label) RETURN n.id AS id` kind-filter form is accepted; richer Cypher raises with an install hint. Without the extra (or a provider API key) the embedding channel emits a single warning into `SearchResponse.warnings` and search degrades to BM25 + Tantivy.

Persist a note with `slayer memory save` so the next session inherits it:

```bash
slayer memory save \
  --learning "Refunded and cancelled orders keep their order_total; count only completed orders for net revenue" \
  --entities jaffle_shop.orders.status,jaffle_shop.orders.order_total \
  --id kb.orders.refunds

slayer memory forget kb.orders.refunds   # cascade-strips memory:<id> refs
```

See [Search](../concepts/search.md), [Memories](../concepts/memories.md), and the [CLI Reference](../reference/cli.md#slayer-search) for the full signature.

## Start a server (optional)

If you also want a REST API or MCP endpoint:

```bash
slayer serve                           # REST API at http://localhost:5143
slayer serve --storage slayer.db       # Using SQLite storage
slayer serve --ingest-on-startup       # Run idempotent ingest over every configured datasource before opening the port — pairs well with YAML-drop datasource configs
```

`--ingest-on-startup` also works on `slayer mcp`, where it runs in the background after the handshake and tool calls wait for it. See [Auto-Ingestion → Ingesting at Startup](../concepts/ingestion.md#ingesting-at-startup).

See the [CLI Reference](../reference/cli.md) for all commands and flags.
