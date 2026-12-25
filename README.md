<p align="center">
  <img src="https://raw.githubusercontent.com/MotleyAI/slayer/main/docs/images/slayer-hero.png" alt="SLayer — AI agent operating a semantic layer" width="600">
</p>

[![PyPI](https://img.shields.io/pypi/v/motley-slayer?label=PyPI)](https://pypi.org/project/motley-slayer/)
[![Python](https://img.shields.io/pypi/pyversions/motley-slayer)](https://pypi.org/project/motley-slayer/)
[![Docs](https://img.shields.io/badge/docs-docs.motley.ai-blue)](https://docs.motley.ai/slayer/)
[![License](https://img.shields.io/github/license/MotleyAI/slayer)](https://github.com/MotleyAI/slayer/blob/main/LICENSE)
[![GitHub stars](https://img.shields.io/github/stars/MotleyAI/slayer?style=social)](https://github.com/MotleyAI/slayer/stargazers)


# SLayer

An expressive, embeddable semantic layer for AI agents and humans.

> **Upgrading from 1.x?** See [Upgrading to 2.0](https://docs.motley.ai/slayer/upgrading/2.0/) for every breaking change and how to migrate.

SLayer enables AI-powered data analytics on top of your warehouse. SLayer gives agents a governed, shared surface through which they access your data and metrics instead of writing raw SQL, so you get reliable answers.

SLayer handles database connectivity (read-only), SQL translation, common data transformations, and row-level security, so LLMs and humans don't have to. Manage definitions easily with an agent or by yourself.

SLayer is an implementation of [Apache Ossie](https://github.com/apache/ossie), the open standard for semantic models. Ossie models work with SLayer as is. More on [Ossie compliance](https://docs.motley.ai/slayer/interfaces/ossie-compliance/).

SLayer is at the core of [Motley](https://motley.ai) and is maintained with ♡ by the same team.

## How SLayer is different

### From agents writing SQL

LLMs can write SQL. It usually works well enough for a demo, but with business data things soon become complicated:

- **Definitions** get guessed. At best they are provided as context, but still can't be enforced, and the same question might get different answers. SLayer gives agents a single source of truth to interact with instead of the raw database, so they stick to your definitions while still being flexible with [expressions](https://docs.motley.ai/slayer/concepts/expressions/).
- The agent needs to work out the correct **joins** in every query, and a wrong join will not throw an error, but will silently return a wrong number. SLayer computes the correct join path deterministically, according to the joins you defined in the datasets; the agent just asks for the metrics it needs across all datasets.
- SLayer stores your **business context** as [memories](https://docs.motley.ai/slayer/concepts/memories/) that are linked to the datasets. Agents find those via [**search**](https://docs.motley.ai/slayer/concepts/search/) that returns relevant definitions together with the memories.
- **Access control** needs custom wiring. SLayer has [row-level security](https://docs.motley.ai/slayer/concepts/row-level-security/) to filter which rows a tenant sees, and [access-filtered storage](https://docs.motley.ai/slayer/configuration/storage-in-python/#access-filtered-storage) to restrict access to only some datasets (both currently only available in the Python library).

<details>
<summary>Example: the same question as SQL and as a SLayer query</summary>

Question (run on the built-in demo Jaffle Shop database): **"show monthly revenue by store, with month-over-month % change"**

Side by side, here's LLM-generated SQL and the equivalent SLayer query.

![A 17-line SQL query with a CTE, a join and two LAG window functions, next to the SLayer query {"population": "orders", "metrics": ["sum(orders.order_total)", "change_pct(sum(orders.order_total))"], "dimensions": ["stores.name", "date_trunc('month', orders.ordered_at)"]}](https://raw.githubusercontent.com/MotleyAI/slayer/main/docs/images/sql-vs-slayer.png)

</details>

### From traditional semantic layers

In a traditional semantic layer, every metric and its aggregation must be defined before it can be queried, which works fine for dashboards. Agents often need to query something that was not predefined: a ratio of two metrics, a comparison with last year, an average instead of a sum. In a traditional semantic layer, each of these would require a model change.

- SLayer is **expressive**: define a field `revenue` once and query it with [expressions](https://docs.motley.ai/slayer/concepts/expressions/) like `sum(revenue)`, `avg(revenue)`, `sum(revenue) / count(*)` or `time_shift(sum(revenue), -1, 'year')`. [Multi-stage queries](https://docs.motley.ai/slayer/concepts/saved-and-multistage-queries/) are supported too.
- **Datasets can change at runtime.** An agent or a person, if allowed, can create and edit datasets through MCP, the API or YAML files; changes are live instantly.
- [Auto-ingestion](https://docs.motley.ai/slayer/concepts/ingestion/) reads the schema and generates datasets and relationships, so you don't have to write the first version by hand.

## Quickstart

We recommend using [uv](https://docs.astral.sh/uv/), especially if you don't work in a Python project.

```bash
uv tool install 'motley-slayer[all]'
```

If `slayer` isn't found on PATH afterwards, run `uv tool update-shell` and reopen your terminal.

### Using demo dataset

```bash
# With the Jaffle Shop demo preloaded (zero-config quickstart)
claude mcp add slayer_demo -- slayer mcp --demo
```

### Using your own data

Set up your datasource, substituting the correct database, username, hostname, and db_name. `--ingest` connects to it and drafts one dataset per table, so export `DB_PASSWORD` first.

```bash
slayer datasources create 'postgresql://user:${DB_PASSWORD}@hostname/db_name' --ingest
```

The password will be read by SLayer at init time, not saved to disk nor exposed to Claude.

Ingestion reads the default schema (`public` on Postgres). If your tables are elsewhere, add `--schema sales,crm` or
`--all-schemas`. Ingest related schemas in one run, so the foreign keys between them become relationships.

Then add SLayer to Claude Code:

```bash
claude mcp add slayer -- slayer mcp
```

Now SLayer MCP will be visible in Claude Code next time you start it. Make sure to launch Claude Code from a shell where `DB_PASSWORD` is exported — the MCP subprocess inherits its environment from the launching process.

To have the agent build your datasets with you, add the [setup and maintenance skills](https://docs.motley.ai/slayer/getting-started/mcp/#let-your-agent-set-up-your-datasets):

```text
/plugin marketplace add MotleyAI/slayer
/plugin install slayer@slayer
```

To share one server between agents, run `slayer serve` and connect over Streamable HTTP:

```bash
claude mcp add --transport http slayer-remote http://localhost:5143/mcp
```

### Compiling an Ossie query to SQL, nothing installed

```bash
uvx --from motley-slayer slayer compile --model model.ossie.yaml --dialect snowflake --conformance ossie \
  --json '{"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"]}'
```

It prints the query's SQL for any Tier-1 database, with no store and no connection ([Compile offline](https://docs.motley.ai/slayer/interfaces/compile/)).

The [Quickstart](https://docs.motley.ai/slayer/getting-started/) walks through a first session with the demo. Read more on how to get started with [MCP](https://docs.motley.ai/slayer/getting-started/mcp/), [CLI](https://docs.motley.ai/slayer/getting-started/cli/), [REST API](https://docs.motley.ai/slayer/getting-started/rest-api/), [Python](https://docs.motley.ai/slayer/getting-started/python/) in the docs.

## Interfaces and integrations

Agents, apps and humans can talk to SLayer via [MCP](https://docs.motley.ai/slayer/reference/mcp/), [REST API](https://docs.motley.ai/slayer/reference/rest-api/), [GraphQL](https://docs.motley.ai/slayer/reference/graphql/), [CLI](https://docs.motley.ai/slayer/reference/cli/), [Python](https://docs.motley.ai/slayer/reference/python-client/), [Flight SQL](https://docs.motley.ai/slayer/interfaces/flight-sql/), or Postgres-based [SQL API](https://docs.motley.ai/slayer/interfaces/pg-facade/). SLayer runs as a standalone server or as a Python library inside your app.

SLayer [supports](https://docs.motley.ai/slayer/database-support/) most popular databases. SLayer fits next to your existing data stack. It also provides importers for [dbt](https://docs.motley.ai/slayer/dbt/dbt_import/) and [Cube](https://docs.motley.ai/slayer/cube/cube_import/) configs, and loads [Ossie](https://docs.motley.ai/slayer/osi/osi_import/) documents natively.

**See [docs](https://docs.motley.ai/slayer/) for more.**

## Usage reporting

The `slayer` command sends anonymous, aggregated usage statistics (command, tool and query-feature counts, versions) at most once a day — never queries, names, data or credentials; library use sends nothing. Opt out with `SLAYER_USAGE_REPORTING=off`, `DO_NOT_TRACK=1` or `slayer usage-reporting disable`; see [Usage reporting](https://docs.motley.ai/slayer/reference/usage-reporting/) for every field.

## OpenTelemetry

SLayer can send traces, metrics and logs to any OpenTelemetry backend over OTLP/HTTP. It is off by default. Install `motley-slayer[otel]`, set `SLAYER_OTEL=on` and `OTEL_EXPORTER_OTLP_ENDPOINT`, and check the connection with `slayer otel test`. No SQL text or data leaves SLayer unless you opt in. See [OpenTelemetry](https://docs.motley.ai/slayer/reference/opentelemetry/) for every signal and setting.

## License

MIT
