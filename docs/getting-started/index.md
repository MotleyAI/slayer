# Quickstart

In about five minutes, your agent answers questions on a demo database. Then you teach it one of your own terms.

You need [uv](https://docs.astral.sh/uv/getting-started/installation/) and an AI agent that supports MCP. The
commands here use Claude Code.

## 1. Install SLayer

```bash
uv tool install 'motley-slayer[all]'
```

This adds the `slayer` command. If your shell cannot find it, run `uv tool update-shell` and reopen the terminal.

## 2. Add it to your agent

```bash
claude mcp add slayer -- slayer mcp --demo
```

Your agent now starts SLayer by itself. `--demo` adds a small coffee-shop
[demo database](../configuration/datasources.md#the-demo-database), with datasets for its orders, customers and stores. Run `claude mcp list` to see `slayer` connected.

??? note "Another agent"

    Add this to your agent's MCP settings:

    ```json
    {"mcpServers": {"slayer": {"command": "slayer", "args": ["mcp", "--demo"]}}}
    ```

## 3. Ask a question

Start your agent and ask:

> What is our revenue by store?

The first answer takes about half a minute, because SLayer builds the demo database. Your agent looks up "revenue"
in the datasets, then sends a query like this one:

```json
{
  "metrics": ["orders.total_revenue"],
  "dimensions": ["stores.name"]
}
```

SLayer writes the SQL, joins orders to stores and returns the rows:

| stores.name | orders.total_revenue |
|-------------|----------------------|
| Brooklyn | $1.45M |
| Chicago | $149.11K |
| Philadelphia | $1.30M |
| San Francisco | $121.97K |

## 4. Teach it a term

The demo's `total_revenue` also counts refunded and cancelled orders. Say your company counts only completed orders.
Tell your agent:

> Add a metric `completed_revenue` to orders: revenue from completed orders only.

The agent saves a metric like this one on the `orders` dataset. Run `slayer datasets show orders` to see it:

```yaml
metrics:
  - name: completed_revenue
    expression: sum(order_total) FILTER (WHERE status = 'completed')
    description: Revenue from completed orders only, in dollars.
```

Nothing restarts. Now ask for completed revenue by store. Your agent finds the metric by its description and uses
it, in this session and in every later one:

| stores.name | orders.completed_revenue |
|-------------|--------------------------|
| Brooklyn | 1309624.07 |
| Chicago | 134984.22 |
| Philadelphia | 1171292.62 |
| San Francisco | 109532.81 |

This is how you work with SLayer. You decide what a term means and save it on a dataset. Every later answer uses it.

## 5. Connect your own database

```bash
slayer datasources create 'postgresql://user:${DB_PASSWORD}@host/dbname' --ingest
```

SLayer connects and drafts one dataset for each table, with its columns and foreign-key joins. Your agent sees them
at once. A draft knows nothing about your terms yet, so add metrics and descriptions as in step 4.

[Datasources](../configuration/datasources.md) covers passwords and the other databases.

## Next

- **[Datasets](../concepts/datasets.md)**: fields, metrics, relationships and descriptions.
- **[Queries](../concepts/queries.md)**: what your agent can ask.
- **[MCP server](../reference/mcp.md)**: the tools your agent gets.

The same query works outside your agent:

| From | Read |
|------|------|
| The terminal | [CLI](cli.md) |
| An app, in any language | [REST API](rest-api.md) |
| Python | [Python SDK](python.md) |
| A BI tool or SQL client | [SQL interfaces](sql-interfaces.md) |
