# Getting Started

SLayer is a semantic layer that sits between your database and whatever consumes the data — AI agents, apps, scripts, or dashboards. You define your datasets once (or let SLayer auto-generate them), and consumers query using metrics, dimensions, and filters instead of writing SQL.

## Which interface is right for you?

| I want to... | Use | Guide |
|---|---|---|
| Connect an AI agent (Claude, Cursor) to my database | **MCP Server** | [MCP Setup](mcp.md) |
| Query from the terminal or scripts | **CLI** | [CLI Setup](cli.md) |
| Build an app that queries data (any language) | **REST API** | [REST API Setup](rest-api.md) |
| Build an app with a typed, introspectable API | **GraphQL** | [GraphQL API](../reference/graphql.md) |
| Use SLayer as a Python library | **Python SDK** | [Python Setup](python.md) |
| Connect a BI tool or any SQL client | **SQL API / Flight SQL** | [SQL Interfaces](sql-interfaces.md) |
| Find prior context (memories) and discover datasets / fields | **All four** | [Search](../concepts/search.md) · [Memories](../concepts/memories.md) |

All four interfaces use the same query language and the same datasets — pick the one that fits your workflow. You can use multiple interfaces simultaneously (e.g., MCP for your agent + REST API for your dashboard).

## Supported Databases

SLayer works with most SQL databases. The base install includes SQLite support (no extras needed).

| Database | Install | Status |
|---|---|---|
| SQLite | included | Fully tested |
| PostgreSQL | `motley-slayer[postgres]` | Fully tested |
| MySQL | `motley-slayer[mysql]` | Fully tested |
| MariaDB | `motley-slayer[mysql]` | Fully tested |
| ClickHouse | `motley-slayer[clickhouse]` | Fully tested |
| Trino | `motley-slayer[trino]` | Fully tested |
| Presto | `motley-slayer[presto]` | Fully tested |
| DuckDB | included | Fully tested |
| SQL Server | `motley-slayer[sqlserver]` | Fully tested |
| Snowflake | `motley-slayer[snowflake]` | Fully tested |
| BigQuery | `motley-slayer[bigquery]` | Fully tested |
| MotherDuck | `motley-slayer[postgres]` | Fully tested |
| Oracle | `motley-slayer[oracle]` | Fully tested |
| Redshift, Databricks | Covered by sqlglot | SQL generation tested |

DuckDB ships by default rather than behind an extra: the bundled
`slayer datasources create demo` datasource and the SQL API both
require it, so `pip install motley-slayer` alone gives you a working driver.

## Next Steps

After setting up your interface, explore:

- [Glossary](../concepts/terminology.md) — key terms and concepts
- [Datasets](../concepts/datasets.md) — define custom dimensions and metrics
- [Queries](../concepts/queries.md) — query structure and parameters
- [Expressions](../concepts/expressions.md) — transforms, arithmetic, filters
- [Examples](../examples/01_dynamic/dynamic.md) — interactive notebooks
