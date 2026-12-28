# SLayer

SLayer is an expressive, embeddable semantic layer for AI agents and humans. You describe your tables once. Your agent
asks for numbers, and SLayer writes the SQL.

<figure class="slayer-flow">
<svg viewBox="0 0 760 150" role="img" aria-label="Your agent sends a query to SLayer. SLayer sends SQL to your database and returns the rows." xmlns="http://www.w3.org/2000/svg" width="760" height="150" style="max-width:100%;height:auto;font-family:inherit">
<defs>
<marker id="slayer-flow-head" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0 0L10 5L0 10z" fill="var(--md-default-fg-color--light)"/></marker>
</defs>
<g fill="none" stroke-width="1.5">
<rect x="10" y="30" width="170" height="90" rx="10" stroke="var(--md-default-fg-color--light)"/>
<rect x="295" y="15" width="170" height="120" rx="10" stroke="var(--md-accent-fg-color)" stroke-width="2.5"/>
<rect x="580" y="30" width="170" height="90" rx="10" stroke="var(--md-default-fg-color--light)"/>
<g stroke="var(--md-default-fg-color--light)" marker-end="url(#slayer-flow-head)">
<path d="M186 58H289"/><path d="M289 94H186"/><path d="M471 58H574"/><path d="M574 94H471"/>
</g>
</g>
<g text-anchor="middle" fill="var(--md-default-fg-color)">
<text x="95" y="72" font-size="16" font-weight="600">Your AI agent</text>
<text x="95" y="94" font-size="13" fill="var(--md-default-fg-color--light)">asks for numbers</text>
<text x="380" y="62" font-size="18" font-weight="700">SLayer</text>
<text x="380" y="86" font-size="13" fill="var(--md-default-fg-color--light)">reads your datasets</text>
<text x="380" y="106" font-size="13" fill="var(--md-default-fg-color--light)">writes the SQL</text>
<text x="665" y="72" font-size="16" font-weight="600">Your database</text>
<text x="665" y="94" font-size="13" fill="var(--md-default-fg-color--light)">runs the SQL</text>
<g font-size="13" fill="var(--md-default-fg-color--light)">
<text x="237" y="50">query</text><text x="237" y="113">rows</text><text x="522" y="50">SQL</text><text x="522" y="113">rows</text>
</g>
</g>
</svg>
</figure>

Your agent reads your data and metrics through SLayer, not through raw SQL, so you get reliable answers. SLayer
connects to your database read-only, writes the SQL for it and does the common calculations.

SLayer implements [Apache Ossie](https://github.com/apache/ossie), the open standard for semantic models. Ossie
models work with SLayer as they are. See [Ossie compliance](interfaces/ossie-compliance.md).

SLayer is open source under the MIT licence. It is at the core of [Motley](https://motley.ai), and the same team
maintains it. [GitHub](https://github.com/MotleyAI/slayer) · [PyPI](https://pypi.org/project/motley-slayer/)

## How it works

### 1. You describe a table

A [dataset](concepts/datasets.md) lists the columns your agent can use. It also saves what your terms mean, such as
revenue. This is the demo's `orders` dataset, shortened:

```yaml
name: orders
source: orders
description: Customer orders. One row per order.
fields:
  - {name: status, description: "completed, refunded or cancelled"}
  - {name: order_total, datatype: Decimal}
  - {name: ordered_at, datatype: Date}
  - {name: store_id}
metrics:
  - {name: total_revenue, expression: "sum(order_total)"}
relationships:
  - {to: stores, from_columns: [store_id], to_columns: [id]}
```

### 2. Your agent sends a query

A [query](concepts/queries.md) names the numbers and how to group them. Metrics are the numbers. Dimensions group
them.

```json
{
  "metrics": ["orders.total_revenue"],
  "dimensions": ["orders.status"]
}
```

### 3. SLayer returns the rows

SLayer writes the SQL, runs it on your database and returns the rows.

| orders.status | orders.total_revenue |
|---------------|----------------------|
| cancelled | 92078.95 |
| completed | 2725433.72 |
| refunded | 212185.13 |

That is the whole product. The rest is more of the same.

## One more line

A query grows one line at a time.

### Group by another table

Store names are in the `stores` table. Your agent names the field, and SLayer adds the join.

```json
{
  "metrics": ["orders.total_revenue"],
  "dimensions": ["stores.name"]
}
```

| stores.name | orders.total_revenue |
|-------------|----------------------|
| Brooklyn | 1454657.9 |
| Chicago | 149107.18 |
| Philadelphia | 1303962.44 |
| San Francisco | 121970.28 |

### Follow it over time

This query returns revenue for each month, and the change from the month before.

```json
{
  "metrics": ["orders.total_revenue", "change_pct(orders.total_revenue)"],
  "time_dimensions": [{
    "field": "orders.ordered_at",
    "granularity": "month",
    "date_range": "last 4 months"
  }]
}
```

| orders.ordered_at | orders.total_revenue | orders.change_pct_total_revenue |
|-------------------|----------------------|---------------------------------|
| 2026-08-01 | 190066.34 | 0.016900062752935822 |
| 2026-09-01 | 238227.17 | 0.25338957965939685 |
| 2026-10-01 | 217948.77 | -0.08512211264567346 |
| 2026-11-01 | 202534.48 | -0.07072437252112045 |

## How SLayer is different

### From agents writing SQL

An LLM can write SQL, and that works well enough for a demo. With business data it soon gets hard.

- **Definitions get guessed.** You can give them as context, but nothing enforces them, so one question can get
  different answers. With SLayer, your agent reads one source of truth, not the raw database. It keeps to your
  definitions, and stays flexible through [expressions](concepts/expressions.md).
- **Joins are worked out again in every query.** A wrong join gives no error. It returns a wrong number. SLayer works
  out the join path from the relationships in your datasets, the same way every time. Your agent only names the
  metrics it needs.
- **Business context has a home.** SLayer stores it as [memories](concepts/memories.md), linked to your datasets.
  [Search](concepts/search.md) returns the matching definitions together with their memories.
- **Access control needs no custom wiring.** [Row-level security](concepts/row-level-security.md) limits the rows a
  tenant sees. [Access-filtered storage](configuration/storage-in-python.md#access-filtered-storage) limits the
  datasets. Both work from the Python library only.

??? note "Example: the same question as SQL and as a SLayer query"

    The question, on the demo database: "show monthly revenue by store, with month-over-month % change". On the
    left is SQL an LLM wrote. On the right is the SLayer query.

    ![A 17-line SQL query with a CTE, a join and two LAG window functions, next to the SLayer query {"population": "orders", "metrics": ["sum(orders.order_total)", "change_pct(sum(orders.order_total))"], "dimensions": ["stores.name", "date_trunc('month', orders.ordered_at)"]}](images/sql-vs-slayer.png)

### From traditional semantic layers

In a traditional semantic layer, you define every metric and its aggregation before anyone can query it. That suits
dashboards. An agent often needs something nobody defined: a ratio of two metrics, a comparison with last year, an
average where you saved a sum. Each of those would need a change to the model.

- **SLayer is expressive.** Define a field once, then query it with [expressions](concepts/expressions.md) such as
  `sum(orders.order_total)`, `avg(orders.order_total)` or `time_shift(sum(orders.order_total), -1, 'year')`.
  [Multistage queries](concepts/saved-and-multistage-queries.md) work too.
- **Datasets change while SLayer runs.** An agent or a person, if you allow it, creates and edits datasets through
  MCP, the API or YAML files. Changes are live at once.
- **[Ingestion](concepts/ingestion.md) drafts the first version.** It reads your schema and writes datasets and
  relationships, so you do not start from an empty file.

## Start here

- **[Quickstart](getting-started/index.md)**: your agent answers questions on a demo database in five minutes.
- **[Datasets](concepts/datasets.md)**: describe your tables.
- **[Queries](concepts/queries.md)**: what your agent can ask.

## When you need more

| You want to | Read |
|-------------|------|
| Connect your own database | [Datasources](configuration/datasources.md) |
| Call SLayer from an app | [REST API](reference/rest-api.md), [Python client](reference/python-client.md), [GraphQL](reference/graphql.md) |
| Connect a BI tool | [SQL API](interfaces/pg-facade.md), [Flight SQL](interfaces/flight-sql.md) |
| Work from the terminal | [CLI](reference/cli.md) |
| Give each customer only their own rows | [Row-level security](concepts/row-level-security.md) |
| Help your agent find the right field | [Search](concepts/search.md), [Memories](concepts/memories.md) |
| Describe your data in business terms | [Ontologies](concepts/ontologies.md) |
| Bring definitions from dbt, Cube or Looker | [SLayer vs dbt](dbt/slayer_vs_dbt.md), [dbt import](dbt/dbt_import.md), [Cube import](cube/cube_import.md), [Looker import](lookml/lookml_import.md) |
| Upgrade from 1.x | [Upgrading to 2.0](upgrading/2.0.md) |
