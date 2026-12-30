# MCP server

The MCP server gives an AI agent tools to find data, query it and save what it learns. You start it with
`slayer mcp` and register it with your agent. The agent then calls the tools by itself.

Your agent calls `query` and gets rows back. To pick the right names, it reads dataset and field descriptions through
`search` and `inspect`. It saves what it learns with `save_memory`, and the next session finds those notes.

!!! example "How it works"

    ```bash
    claude mcp add slayer -- slayer mcp
    ```

    Your agent can now ask for orders by status. It sends these arguments to the `query` tool:

    ```json
    {"query": {"dimensions": ["orders.status"], "metrics": ["count(orders.*)"]}}
    ```

    It gets back a table, with notes on what the columns mean:

    ```text
    | orders.status | orders._count |
    | --- | --- |
    | cancelled | 8300 |
    | completed | 247716 |
    | refunded | 19149 |

    Dimension attributes:
      orders.status: label=Status
    Metric attributes:
      orders._count: format=(type=integer)

    Population: orders (inferred)
    Row sources: orders
    ```

## How your agent uses it

1. **Find.** `search` finds the datasets, fields, metrics and saved notes that match a question. `inspect` reads one
   in full, with its description and sample values.
2. **Query.** `query` runs one [query](../concepts/queries.md), or one [SLayer SQL](../interfaces/slayer-sql.md)
   statement, and returns the rows.
3. **Remember.** `save_memory` keeps a note or a working query. `search` returns it in later sessions.

When your agent connects, the server tells it to search, inspect, then query. For more, the agent reads the
[help topics](#help-topics) that ship with SLayer.

## The tools

| Task | Tool | What it does | Read-only |
|------|------|--------------|-----------|
| Query and explore | `query` | Runs a query or a SLayer SQL statement and returns rows. | yes |
| | `inspect` | Shows one entity or help topic in full, a batch of them, or a whole list. | yes |
| | `search` | Finds entities and memories that match a question or a set of names. | yes |
| | `datasets_summary` | Lists a datasource's datasets with their descriptions and metrics. | yes |
| | `recommend_population` | Picks the dataset to count for a set of fields and metrics. | yes |
| Datasources | `list_datasources` | Lists the database connections. | yes |
| | `describe_datasource` | Tests a connection and lists its schemas and tables. | yes |
| | `create_datasource` | Adds a database connection and creates its datasets. | no |
| | `edit_datasource` | Changes a datasource's description, time zone or granularities. | no |
| | `delete_datasource` | Removes a datasource. Its datasets stay. | no |
| | `ingest_datasource` | Creates datasets from a database's tables. | no |
| | `validate_datasets` | Compares the datasets with the live database and lists what broke. | yes |
| | `get_datasource_priority` | Returns the datasource priority list. | yes |
| | `set_datasource_priority` | Sets which datasource wins when two have a dataset of the same name. | no |
| Datasets | `create_dataset` | Saves a new dataset. | no |
| | `edit_dataset` | Changes a dataset: its fields, metrics, relationships and filters. | no |
| | `delete_dataset` | Deletes a dataset. | no |
| Semantic models | `create_semantic_model` | Saves a [semantic model](../concepts/semantic-models.md). | no |
| | `edit_semantic_model` | Changes a semantic model's metrics, relationships or datasets. | no |
| | `delete_semantic_model` | Deletes a semantic model and its datasets. | no |
| Ontologies | `create_ontology` | Saves an [ontology](../concepts/ontologies.md). | no |
| | `edit_ontology` | Changes an ontology's concepts and relationships. | no |
| | `delete_ontology` | Deletes an ontology. | no |
| | `create_ontology_mapping` | Saves a mapping from an ontology to a datasource's datasets. | no |
| | `edit_ontology_mapping` | Changes a mapping. | no |
| | `delete_ontology_mapping` | Deletes a mapping. | no |
| Memories | `save_memory` | Saves a note or an example query. | no |
| | `forget_memory` | Deletes a memory. | no |

## Examples

Each example shows the arguments your agent sends to a tool. All but the last run on the bundled demo
(`slayer mcp --demo`).

### Find the right field

`search` takes a question in plain words. Each hit has a one-line description.

```json
{"question": "order status", "max_results": 3}
```

One of the hits:

```json
{
  "kind": "field",
  "id": "jaffle_shop.orders.status",
  "score": 0.01639344262295082,
  "text": "",
  "description": "Order status: completed, refunded or cancelled. Refunded and cancelled orders keep their order_total.",
  "instructions": null,
  "matched_entities": [],
  "query": null,
  "section": null,
  "heading_trail": []
}
```

### Read a field before using it

`inspect` with `compact` set to `false` shows the field's sample values. Your agent writes filters from them.

```json
{"entity_type": "field", "reference": "jaffle_shop.orders.status", "compact": false}
```

```text
Field: jaffle_shop.orders.status
Type: String
Description: Order status: completed, refunded or cancelled. Refunded and cancelled orders keep their order_total.
Label: Status
Sample values: ["completed", "refunded", "cancelled"]
```

### Get rows as JSON

The default `markdown` format returns a table. Ask for `json` to get the rows as JSON.

```json
{"query": {"dimensions": ["orders.status"], "metrics": ["count(orders.*)"]}, "format": "json"}
```

```json
{"data": [{"orders.status": "cancelled", "orders._count": 8300},
          {"orders.status": "completed", "orders._count": 247716},
          {"orders.status": "refunded", "orders._count": 19149}]}
```

The response also has `attributes`, `population`, `population_inferred` and `row_sources`, as in the markdown notes.

### Save what it learned

A memory is a note linked to the names it is about. `search` returns it to any later session that asks about them.

```json
{"learning": "Net revenue counts only completed orders.", "linked_entities": ["jaffle_shop.orders.status"]}
```

```json
{"memory_id": "1", "resolved_entities": ["jaffle_shop.orders.status"], "rewritten_links": [], "warnings": []}
```

A note can link a name with a Markdown link instead: `"Count only [completed](jaffle_shop.orders.status) orders."`
Then `linked_entities` can be left out.

### Send SQL instead

Your agent can pass a [SLayer SQL](../interfaces/slayer-sql.md) statement as `sql`, in place of `query`.

```json
{"sql": "SELECT status, AGG(order_count) AS orders FROM jaffle_shop.orders GROUP BY status ORDER BY status"}
```

```text
| status | orders |
| --- | --- |
| cancelled | 8300 |
| completed | 247716 |
| refunded | 19149 |
```

### Connect a database

`create_datasource` tests the connection and creates datasets from the tables. `${DB_PASSWORD}` reads an
environment variable, so the password stays out of the chat.

```json
{"name": "shop", "type": "postgres", "host": "db.example.com", "database": "shop",
 "username": "analyst", "password": "${DB_PASSWORD}"}
```

## Run the server

SLayer speaks MCP over stdio and over HTTP. Use stdio when your agent runs on the machine that holds your datasets.
Use HTTP to run one server that several agents connect to.

### Register it with your agent

With SLayer installed, register `slayer mcp`. Your agent starts it when it needs it.

```bash
claude mcp add slayer -- slayer mcp
```

To run it without installing, use [uv](https://docs.astral.sh/uv/getting-started/installation/). Replace `postgres`
with your [database driver](../configuration/datasources.md#database-drivers), or use `all`.

```bash
claude mcp add slayer -- uvx --from 'motley-slayer[postgres]' slayer mcp
```

Other agents, such as Claude Desktop and Cursor, take a JSON config:

```json
{
  "mcpServers": {
    "slayer": {
      "command": "uvx",
      "args": ["--from", "motley-slayer[postgres]", "slayer", "mcp"]
    }
  }
}
```

Check it with `claude mcp list`. The [Quickstart](../getting-started/index.md) walks through a first session.

### Streamable HTTP (remote)

To share one server between agents, or to run it on another machine, start `slayer serve`. It serves MCP at `/mcp`,
next to the REST API.

```bash
slayer serve
claude mcp add --transport http slayer-remote http://localhost:5143/mcp
```

In a JSON config, use `{"type": "http", "url": "http://localhost:5143/mcp"}`. Sessions are stateful, so a load
balancer must send each client to the same instance.

`slayer serve` listens on `127.0.0.1`, so only your machine can reach it. To let other machines connect, pass
`--host 0.0.0.0` or the machine's private address. To check that the server is up, call `GET /health`:

```bash
slayer serve --host 0.0.0.0
curl http://slayer.internal:5143/health
# {"status":"ok"}
```

The older SSE transport at `/mcp/sse` still works, but is deprecated. Use `/mcp`.

### Connect each agent to a shared server

Some agents connect from your machine. They reach a server on your private network. Others connect from their
vendor's cloud. They need a public HTTPS address.

| Agent | Connects from | How to add the server |
|-------|---------------|-----------------------|
| Claude Code | Your machine | `claude mcp add --transport http slayer http://slayer.internal:5143/mcp` |
| Cursor and other agents with a JSON config | Your machine | `{"type": "http", "url": "http://slayer.internal:5143/mcp"}` |
| Claude Desktop | Your machine | Its config file, with a bridge. See below. |
| Claude, as a custom connector | Anthropic's cloud | A public HTTPS address. See below. |
| ChatGPT desktop | Your machine | Its MCP settings. See below. |
| ChatGPT on the web | OpenAI's cloud | OpenAI's tunnel. See below. |

`slayer serve` has no sign-in. Anyone who can reach its address can query your data, so keep it on a private network.

**Claude Desktop.** Open **Settings**, then **Developer**, then **Edit Config**, and add the server. Then quit Claude
Desktop and start it again.

```json
{
  "mcpServers": {
    "slayer": {
      "command": "npx",
      "args": ["-y", "mcp-remote", "http://slayer.internal:5143/mcp", "--allow-http"]
    }
  }
}
```

[mcp-remote](https://github.com/geelen/mcp-remote) passes the agent's calls on to the server. It needs Node.js 18 or
later. Leave out `--allow-http` when the address starts with `https://`.

**Claude, as a custom connector.** A
[custom connector](https://support.claude.com/en/articles/11175166-get-started-with-custom-connectors-using-remote-mcp)
works in Claude on the web and in Claude Desktop. Claude connects from Anthropic's cloud, so the server needs a public
HTTPS address on port 443. That address would be open to anyone, so use the Claude Desktop config file instead.

**ChatGPT desktop.** Open **Settings**, then **Plugins**. Select **Add**, then **Add MCP server**. Choose
**Streamable HTTP** and enter the address:

```text
http://slayer.internal:5143/mcp
```

Save, and the server shows under **MCPs**.

**ChatGPT on the web.** ChatGPT connects from OpenAI's cloud, and signs in with OAuth or not at all. Do not give it a
public SLayer address. Run OpenAI's Secure MCP Tunnel next to the server, then add a custom MCP server and pick the
tunnel. See
[OpenAI's guide](https://help.openai.com/en/articles/12584461-developer-mode-and-full-mcp-connectors-in-chatgpt).
The **Add custom MCP server** dialog in the desktop app works the same way: it takes only a public HTTPS address.

### Choose the query language

`--flavor json` (the default) describes queries to your agent as JSON query objects, and its `query` tool takes a
query object or a statement. `--flavor sql` serves a SQL server: its `query` tool takes only a
[SLayer SQL](../interfaces/slayer-sql.md) statement, and its tools and help are much smaller. See
[The SQL flavour](#the-sql-flavour). On a `sql` server, `inspect` and `search` show a saved query as a statement.

### Serve only the query tools

`--toolset query` lists only `query`, `inspect`, `search`, `datasets_summary`, `recommend_population`,
`save_memory` and `forget_memory`. Use it for an agent that answers questions but does not set up datasources or
datasets.

### Let the agent only read

`--read-only-storage` lists only the read-only tools and writes nothing to the store. Use it for an agent that should
query but not change datasets or memories. See [Read-only storage](../configuration/storage.md#read-only-storage).

## Reference

### Server options

`slayer mcp` and `slayer serve` take these options.

| Option | Environment variable | What it does |
|--------|----------------------|--------------|
| `--storage` | `SLAYER_STORAGE` | Where datasets and memories are stored: a folder, or a `.db` / `.sqlite` file. |
| `--ingest-on-startup` | `SLAYER_INGEST_ON_STARTUP=1` | Ingests every datasource at startup. This also brings back datasets you deleted. See [Ingesting at startup](../concepts/ingestion.md#ingesting-at-startup). |
| `--read-only-storage` | `SLAYER_READ_ONLY_STORAGE=1` | Offers only the read-only tools and writes nothing. |
| `--always-load-query` | `SLAYER_MCP_ALWAYS_LOAD_QUERY=1` | Makes Claude Code always show your agent the `query` tool. Without it, the agent may have to search for the tool first. |
| `--flavor` | `SLAYER_MCP_FLAVOR` | `json` (default) or `sql`: the query language the tools take. A `sql` server takes only statements. |
| `--toolset` | `SLAYER_MCP_TOOLSET` | `all` (default) or `query`: only the tools for answering questions. |
| `--function-names` | | `sql` flavour only: lists every function name on the `query` tool's `sql` argument. Off by default. |
| `--capability-list` | | `sql` flavour only: adds a line to the instructions on what one statement can compute. Off by default. |
| `--demo` | | Creates the bundled Jaffle Shop demo before starting. |
| `--debug` | | Shows the full traceback when the command fails. |
| | `SLAYER_NOW` | Fixes "now" for relative dates such as `last 3 months`. See [Time](../concepts/time.md#relative-tokens). |

An unknown `--flavor` or `--toolset` value stops the server before it opens the store, and so does
`--function-names` or `--capability-list`, on or off, on a `json` server. `--read-only-storage` cannot
be combined with `--demo` or `--ingest-on-startup`. `slayer serve` also takes `--host`,
`--port` and `--graphiql`. See the [CLI reference](cli.md).

### Tool hints

Every tool carries the four MCP hints, so your agent's client can tell which calls change something. A *stored
definition* is a datasource, dataset, semantic model, ontology, mapping, memory or the priority list.

| Tools | Read-only | Destructive | Idempotent | Open-world |
|-------|-----------|-------------|------------|------------|
| `query`, `inspect`, `search`, `describe_datasource`, `validate_datasets` | yes | no | yes | yes |
| `datasets_summary`, `list_datasources`, `get_datasource_priority`, `recommend_population` | yes | no | yes | no |
| `create_dataset`, `edit_dataset`, `create_datasource`, `ingest_datasource` | no | yes | yes | yes |
| `edit_datasource`, `set_datasource_priority`, `delete_dataset`, `delete_datasource`, the semantic model, ontology and mapping tools, `forget_memory` | no | yes | yes | no |
| `save_memory` | no | yes | no | no |

- **Read-only**: changes no stored definition.
- **Destructive**: can remove or replace stored content.
- **Idempotent**: calling it twice with the same arguments stores the same as calling it once.
- **Open-world**: can connect to a datasource's database.

`save_memory` is not idempotent because each call without an `id` adds a new memory. Every tool returns its result as
text, with no structured content.

### `query`

| Parameter | Default | What it does |
|-----------|---------|--------------|
| `query` | | A query object, a list of them, or a saved query's name. See [Query fields](../concepts/queries.md#query-fields). |
| `sql` | | A [SLayer SQL](../interfaces/slayer-sql.md) statement, in place of `query`. Give one of the two. |
| `parameters` | | With `sql`: values for its `$1`, `$2` or `?`. See [Values for placeholders](../interfaces/slayer-sql.md#values-for-placeholders). |
| `data_source` | | The datasource to read names in, when a name is in several. |
| `variables` | | Values for `{placeholders}`. They win over a query's or dataset's own values. |
| `refine` | | With a saved query's name: clauses to add to it. |
| `format` | `markdown` | `markdown`, `json` or `csv`. |
| `show_sql` | `false` | Adds the SQL to the response. |
| `dry_run` | `false` | Returns the SQL without running it. |
| `explain` | `false` | Returns the database's query plan. |
| `conformance` | `slayer` | `ossie` accepts only [Ossie Layer 3](../interfaces/ossie-layer-3.md) queries, or Ossie Layer 2 statements with `sql`. |
| `result_binding` | `json` | With `query` under `ossie`, how columns are named: `json` or `sql`. |

A `json` server lists `query`, `refine` and the output options, and takes every argument above. An argument that
does not fit the call, such as `refine` with `sql`, is ignored with a warning. A `sql` server takes a different set:
see [The SQL flavour](#the-sql-flavour).

In a `json` reply each warning has its `kind`, its sentence as `message`, and its other fields that hold a value.

A list of queries runs as stages. Every stage but the last has a `name`, and later stages read earlier ones as their
`population`. See [Saved and multistage queries](../concepts/saved-and-multistage-queries.md).

### `inspect`

| Parameter | Default | What it does |
|-----------|---------|--------------|
| `entity_type` | required | `datasource`, `dataset`, `field`, `metric`, `aggregation`, `memory`, `semantic_model`, `ontology`, `ontology_mapping` or `help`. |
| `reference` | | One name, a list of names of one kind, or nothing to list every `dataset`, `datasource` or `help` topic. |
| `compact` | `true` | `true` gives a short view, with one line per memory about the entity. `false` gives the full one, with sample values, rows and those memories in full. A help topic is always whole. |
| `format` | `markdown` | `markdown` or `json`. |
| `num_rows` | `3` | Sample rows for a dataset. |
| `show_sql` | `false` | Adds a dataset's SQL. |
| `sections` | all | For a dataset, a subset of `["fields", "metrics", "aggregations", "relationships", "samples", "learnings", "saved_queries"]`. |
| `descriptions_max_chars` | | Cuts each description to this length. |

A reference can be a full name (`jaffle_shop.orders.status`), a bare name, a path (`orders.customers.name`),
`memory:<id>` or `help:<topic>`.

### `search`

| Parameter | Default | What it does |
|-----------|---------|--------------|
| `question` | | Free text, matched against descriptions and memories. |
| `entities` | | Names to match, such as `jaffle_shop.orders.status`. `concept:<Concept>` finds the fields and datasets mapped to an ontology concept. |
| `query` | | A query object or a SLayer SQL statement. Its names are searched like `entities`. |
| `datasource` | | Keeps only hits in this datasource. |
| `max_results` | `10` | The most hits to return. |
| `kinds` | all but `help` | Keeps only these kinds of hit: `datasource`, `dataset`, `field`, `metric`, `aggregation`, `semantic_model`, `memory`, `help`. |
| `compact` | `true` | `false` returns each hit in full. |
| `cypher_filter` | | Deprecated. Use `kinds`. See [Upgrading](../upgrading/help-and-search.md). |

Memories and entities are ranked together, in one list. Help topics come back only when `kinds` has `help`.

The response has `results`, `resolved_input_entities` and `warnings`. Each hit has a `kind`, `id`, `score`, `text`,
`description`, `instructions`, `matched_entities` and `query`. A memory or help hit also has the best-matching
`section` and its `heading_trail`. See [Search](../concepts/search.md).

### `datasets_summary`

| Parameter | Default | What it does |
|-----------|---------|--------------|
| `datasource_name` | required | The datasource to list. |
| `compact` | `true` | `false` adds each dataset's fields and metrics. |
| `format` | `markdown` | `markdown` or `json`. |
| `descriptions_max_chars` | | Cuts each description and its instructions to this length. |

### `recommend_population`

| Parameter | Default | What it does |
|-----------|---------|--------------|
| `items` | required | Fields and metrics, such as `customers.name` or `sum(orders.order_total)`. |
| `data_source` | | The datasource. Without it, names follow the priority list. |
| `root_hint` | | The dataset you would like to count. Used when it reaches every item. |
| `format` | `markdown` | `markdown` or `json`. |

It returns the dataset to count and each item's path from it. See
[Choosing a root dataset](../concepts/cross-dataset-queries.md#choosing-a-root-dataset).

### Datasource tools

<a id="datasource-management"></a>`list_datasources` and `get_datasource_priority` take no parameters.
[Datasources](../configuration/datasources.md) covers the connection keys.

| Tool | Parameter | What it does |
|------|-----------|--------------|
| `create_datasource` | `name`, `type` | Required. The datasource's name and its database type, such as `postgres`. |
| | `host`, `port`, `database`, `username`, `password` | The connection. `${ENV_VAR}` reads an environment variable. |
| | `connection_string` | The whole connection as one URL, instead of the keys above. |
| | `schema_name`, `schemas`, `all_schemas` | The schema to read, a comma-separated list, or every schema. |
| | `auto_ingest` | Creates datasets from the tables. Default `true`. |
| | `granularities` | [Custom granularities](../concepts/time.md#custom-granularities), such as a fiscal year. |
| | `time_zone` | The time zone its timestamps are stored in. See [Time zones](../concepts/time.md#time-zones). |
| `edit_datasource` | `name` | Required. |
| | `description`, `granularities`, `time_zone` | The new values. To change the connection, call `create_datasource` with the same name. |
| `describe_datasource` | `name` | Required. |
| | `list_tables`, `schema_name` | Lists the tables of a schema. Default: the default schema's tables. |
| `delete_datasource` | `name` | Required. Its datasets stay. |
| `ingest_datasource` | `datasource_name` | Required. |
| | `include_tables` | A comma-separated list of tables. Default: all. |
| | `schema_name`, `schemas`, `all_schemas` | As for `create_datasource`. |
| `validate_datasets` | `data_source` | The datasource to check. Default: all. |
| `set_datasource_priority` | `priority` | Datasource names, most preferred first. `[]` clears it. |

`ingest_datasource` never deletes, and keeps your changes. It adds new fields and relationships, and may change a
field's type to match the database. [Ingestion](../concepts/ingestion.md) explains what it creates.

### Dataset tools

[Datasets](../concepts/datasets.md#dataset-keys) explains each key.

| Tool | Parameter | What it does |
|------|-----------|--------------|
| `create_dataset` | `name` | Required. |
| | `data_source`, `description` | The datasource, and what one row is. |
| | `source` | A table, such as `public.orders`, or a `SELECT`. |
| | `fields`, `metrics`, `aggregations` | The dataset's fields, saved metrics and custom aggregations. |
| | `primary_key`, `unique_keys` | The fields that identify a row, and other sets of fields unique on each row. |
| | `ai_context` | [Agent context](../concepts/datasets.md#agent-context): instructions, synonyms and examples. |
| | `meta`, `nonportable_extensions` | Your own metadata, and other tools' entries, kept as written. |
| | `query`, `variables` | A query object or a SLayer SQL statement as the source, instead of a table, with default variables. |
| | `composite` | Other datasets as the source, instead of a table or a query. See [Composite datasets](../concepts/composite-datasets.md). |
| | `access_tags` | The access groups that can see it. |
| | `semantic_model` | Adds it to this semantic model. |
| `edit_dataset` | `dataset_name` | Required. |
| | `data_source` | Needed when two datasources have a dataset of that name. |
| | `fields`, `metrics`, `aggregations`, `relationships` | Adds these, or changes them by name. Only the keys you give change. |
| | `remove` | Deletes by name first: `{"fields": [...], "metrics": [...], "relationships": [...]}`. |
| | `add_filters`, `remove_filters` | Adds or removes dataset filters. |
| | `description`, `default_time_dimension`, `hidden`, `access_tags`, `meta`, `nonportable_extensions` | New values. |
| | `primary_key`, `unique_keys` | Replace the keys. `[]` clears them. |
| | `ai_context` | New agent context. `null` clears it. |
| | `source`, `source_queries`, `query_variables` | A new source: a table or `SELECT`, or a query. |
| | `composite` | A new composite definition. It replaces the whole definition. |
| | `new_data_source` | Moves the dataset to another datasource. |
| `delete_dataset` | `name`, `data_source` | The dataset to delete. |

`remove` also takes `aggregations`, `relationship_edges` and `enforced_keys`. Removing a field also removes the keys it
belongs to. A field, metric or relationship in `fields`, `metrics` or `relationships` takes `ai_context` too, and a
field takes `dimension`, its [time role](../concepts/datasets.md#the-time-role). A delete is refused when a
model-scoped metric, an ontology mapping or a composite dataset still uses the dataset.

### Semantic model tools

| Tool | Parameter | What it does |
|------|-----------|--------------|
| `create_semantic_model` | `name`, `data_source` | Required. |
| | `content` or `datasets` | A whole Ossie document, or existing datasets to move into it. |
| | `layout` | `flat` keeps it in one file. `split` keeps one file per dataset. |
| `edit_semantic_model` | `name`, `data_source` | Required. |
| | `description`, `ai_context` | New text, and instructions for agents. `null` clears `ai_context`. |
| | `metrics`, `remove_metrics` | [Model-scoped metrics](../concepts/semantic-models.md#model-scoped-metrics) to add, change or remove. |
| | `relationships`, `remove_relationships` | Relationships to add, change or remove. |
| | `add_datasets` | Existing datasets to move into it. |
| | `layout` | `flat` or `split`. |
| `delete_semantic_model` | `name`, `data_source` | Deletes the model with all its datasets. |

Edit the datasets in a semantic model with `edit_dataset`.

### Ontology tools

An ontology names the business concepts behind your datasets. A mapping links them to fields. A query can read names
from an ontology with its `ontology` key. See [Ontologies](../concepts/ontologies.md#queries-by-concept).

| Tool | Parameter | What it does |
|------|-----------|--------------|
| `create_ontology` | `content` | Required. A whole Ossie ontology document. |
| `edit_ontology` | `name` | Required. |
| | `description`, `ai_context`, `prefixes`, `requires` | New values. |
| | `concepts`, `remove_concepts` | Concepts to add, replace or remove, by name. |
| | `relationships`, `remove_relationships` | Relationships to add, replace or remove. |
| `delete_ontology` | `name` | Refused while a mapping uses it. |
| `create_ontology_mapping` | `data_source`, `content` | Required. A whole Ossie mapping document. |
| `edit_ontology_mapping` | `name`, `data_source` | Required. |
| | `description`, `ontology_ref`, `semantic_model_ref` | New values. |
| | `concept_mappings`, `remove_concept_mappings` | Concept mappings to add, replace or remove. |
| `delete_ontology_mapping` | `name`, `data_source` | The mapping to delete. |

`inspect` and `search` show each field's concept. `validate_datasets` checks the data against the ontology.

### Memory tools

<a id="memories-semantic-search"></a>`search` finds memories. See [Memories](../concepts/memories.md). A note links a
name with a Markdown link, such as `[completed](jaffle_shop.orders.status)`, `[setup](memory:notes#setup)` or
`[time](help:time)`.

| Tool | Parameter | What it does |
|------|-----------|--------------|
| `save_memory` | `learning` | Required. The note. |
| | `linked_entities` | The names it is about, or a query object or SLayer SQL statement to keep as an example. Can be left out when the note links a name. |
| | `id` | A fixed id, such as `kb.paid-revenue`. Saving with the same id replaces the memory. |
| | `description` | A one-line preview that `search` shows. |
| `forget_memory` | `id` | Required. Also removes links to it from other memories. |

### Help topics

SLayer ships its help as read-only topics. Your agent reads them with `inspect`, such as
`{"entity_type": "help", "reference": "help:intro"}`. Leave out `reference` to list them all. `search` finds them
only when `kinds` has `help`.

| Topic | Covers |
|-------|--------|
| `help:intro` | What SLayer is, the choices every query needs, and the other topics. Start here. |
| `help:workflow` | How to explore, check a result, and read errors. |
| `help:datasets` | How to write datasets, metrics, relationships and semantic models. |
| `help:aggregations` | Every aggregation, `partition_by`, windows and nesting. |
| `help:transforms` | Every transform, ranking and the time axis. |
| `help:time` | Dates, `date_range` and periods. |
| `help:relationships` | Paths through related datasets, and choosing the dataset to count. |
| `help:json_queries` | Query objects: stages, set queries, refinement, extensions, raw rows, variables. |
| `help:sql_queries` | SLayer SQL statements: `FROM`, metrics, CTEs, `EXTEND`, placeholders, parameters, conformance. |

A `sql` server serves its own two topics instead. See [The SQL flavour](#the-sql-flavour).

An app that embeds SLayer can serve its own topics. See [The query engine](python-client.md#the-query-engine).

### The SQL flavour

A `sql` server (`--flavor sql`) gives your agent the smallest surface that still answers in plain SQL. Its seven
query tools list fewer arguments. Every argument they do not list is still accepted.

| Tool | Lists | Also takes |
|------|-------|------------|
| `query` | `sql` (required), `data_source`, `format` | `variables`, `parameters`, `show_sql`, `dry_run`, `explain`, `conformance` |
| `inspect` | `entity_type`, `reference`, `compact` | `format`, `num_rows`, `show_sql`, `sections`, `descriptions_max_chars` |
| `search` | `question`, `entities`, `kinds` | `query`, `datasource`, `max_results`, `cypher_filter`, `compact` |
| `datasets_summary` | `datasource_name`, `compact` | `format`, `descriptions_max_chars` |
| `recommend_population` | `items` | `data_source`, `root_hint`, `format` |
| `save_memory` | `learning`, `linked_entities` | `id`, `description` |
| `forget_memory` | `id` | |

Its `query` takes no query object. A call with `query`, `refine` or `result_binding` is refused. The other tools
are the same as on a `json` server.

Its help has two topics:

| Topic | Covers |
|-------|--------|
| `help:sql_queries` | The statement reference: paths and `AGG`, saved metrics, time, windows, `PER`, CTEs, list fields, and every function outside standard SQL. |
| `help:datasets` | How to write datasets, metrics, relationships and semantic models. |

Any other built-in topic, such as `help:time`, reads as `help:sql_queries` there. A memory saved on a `sql` server
with a link to one stores it as `help:sql_queries`.

## Worth knowing

- **Without a `limit`, `query` returns 20 rows.** A warning says when there are more. A `sql` statement without
  its own `LIMIT` is capped the same way.
- **A `query` reply is at most 20,000 characters, even with a `limit`.** Rows are cut from the end to fit, and a
  warning says how many it shows. An `explain` plan and a `dry_run` are never cut.
- **A read-only server lists only the read-only tools.** A call to any other tool fails as an unknown tool.
- **A proxy in front of a server on `127.0.0.1` must keep a loopback `Host` header.** Its `/mcp` answers any other
  `Host` with HTTP 421. A server on `0.0.0.0` accepts every host.
- **The server tells your agent to answer each question with one query.** One query can join datasets, rank and
  compare periods.

## See also

- [Quickstart](../getting-started/index.md): your agent's first session, step by step.
- [Queries](../concepts/queries.md): what goes in the `query` argument.
- [Search](../concepts/search.md) and [Memories](../concepts/memories.md): how your agent finds its way.
- [REST API](rest-api.md), [Python client](python-client.md) and [CLI](cli.md): the same features for apps and people.
- [MCP introspection notebook](https://github.com/MotleyAI/slayer/blob/main/docs/examples/08_mcp_introspect/mcp_introspect_nb.ipynb): `describe_datasource` and
  `inspect`, called from Python.
