# MCP

Your agent reaches SLayer through MCP. It gets tools to find data, query it and save what it learns.

The [Quickstart](index.md) walks through a first session. This page shows how to connect an agent, what it sends and
what it gets back.

## 1. Connect your agent

Install SLayer as in the [Quickstart](index.md#1-install-slayer). SLayer speaks MCP in two ways:

- **stdio**: your agent starts SLayer on your machine. We recommend it when you work alone, with datasets stored on
  your disk.
- **HTTP**: you run SLayer as a server, and agents connect to its address. We recommend it to share one SLayer
  between several agents or people.

### On your machine, over stdio

**Claude Code** starts SLayer by itself:

```bash
claude mcp add slayer -- slayer mcp --demo
```

**Claude Desktop** reads a config file. Open **Settings**, then **Developer**, then **Edit Config**, and add SLayer:

```json
{"mcpServers": {"slayer": {"command": "slayer", "args": ["mcp", "--demo"]}}}
```

Then quit Claude Desktop and start it again. If it cannot find `slayer`, give the full path that `which slayer`
prints.

**ChatGPT desktop** takes the command in its settings. Open **Settings**, then **Plugins**. Select **Add**, then
**Add MCP server**. Choose **STDIO**, with `slayer` as the command, and `mcp` and `--demo` as the arguments.

**Cursor** and other agents take the same JSON as Claude Desktop, in their MCP settings.

### On a shared server, over HTTP

Start the server once, then point each agent at it:

```bash
slayer serve --demo
claude mcp add --transport http slayer http://localhost:5143/mcp
```

`--demo` adds the demo database. Leave it out to serve only your own [datasources](../configuration/datasources.md).

Claude Desktop and ChatGPT reach a shared server in their own way. See
[Connect each agent to a shared server](../reference/mcp.md#connect-each-agent-to-a-shared-server).

To set one up for your team on your own database, follow
[Connect your team's agents to your data](../examples/connect-team-agents.md).

To check the connection, ask your agent which SLayer datasets it can query. With the demo, it lists ten, such as
`orders` and `stores`.

If the list is empty, the server reads a different storage folder from your other `slayer` commands. Give them all
the same `--storage`.

## 2. What your agent sends

Your agent calls the `query` tool with a [query](../concepts/queries.md):

```json
{"query": {"metrics": ["orders.total_revenue"], "dimensions": ["stores.name"]}}
```

## 3. What it gets back

A table, then each column's label and format, and the datasets the rows came from:

```text
| stores.name | orders.total_revenue |
| --- | --- |
| Brooklyn | 1454657.90 |
| Chicago | 149107.18 |
| Philadelphia | 1303962.44 |
| San Francisco | 121970.28 |

Dimension attributes:
  stores.name: label=Store
Metric attributes:
  orders.total_revenue: label=Total Revenue, format=(type=currency, precision=2, symbol=$)

Population: stores (inferred)
Row sources: orders
```

## Let your agent set up your datasets

Two skills teach your agent how to build datasets from your own database, and how to keep them up to date. Add them
in Claude Code:

```text
/plugin marketplace add MotleyAI/slayer
/plugin install slayer@slayer
```

Other agents can use the same files, from
[skills](https://github.com/MotleyAI/slayer/tree/main/skills).

| Skill | Ask your agent | What it does |
|-------|----------------|--------------|
| `slayer-bootstrap` | "Set up my semantic layer" | Collects the questions your team asks, builds the datasets and checks the numbers with you. |
| `slayer-maintenance` | "Update my semantic layer" | Finds what changed in your database, fixes the datasets and tells you which numbers moved. |

## More

- **[MCP server](../reference/mcp.md)**: every tool, the server options and read-only mode.
- **[Search](../concepts/search.md)** and **[Memories](../concepts/memories.md)**: how your agent finds fields and
  keeps notes.
- **[Datasources](../configuration/datasources.md)**: connect your own database.
