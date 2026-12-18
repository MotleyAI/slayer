# SLayer

SLayer is a semantic layer for AI agents. You describe your tables once. Your agent asks for numbers, and SLayer
writes the SQL.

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

SLayer is open source under the MIT licence, built by [MotleyAI](https://github.com/motleyai).
[GitHub](https://github.com/MotleyAI/slayer) · [PyPI](https://pypi.org/project/motley-slayer/)

## How it works

### 1. You describe a table

A [dataset](concepts/datasets.md) lists the columns your agent can use. It also saves what your terms mean, such as
revenue. This is the demo's `orders` dataset, shortened:

```yaml
name: orders
sql_table: orders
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
| cancelled | $92.08K |
| completed | $2.73M |
| refunded | $212.19K |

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
| Brooklyn | $1.45M |
| Chicago | $149.11K |
| Philadelphia | $1.30M |
| San Francisco | $121.97K |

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
| 2026-08-01 | $210.20K | 0.139 |
| 2026-09-01 | $237.81K | 0.131 |
| 2026-10-01 | $204.49K | -0.140 |
| 2026-11-01 | $207.83K | 0.016 |

Your agent writes those eight lines. SLayer writes about sixty lines of SQL:

??? note "The SQL for this query"

    ```sql
    WITH base AS (
      SELECT
        CAST(DATE_TRUNC('MONTH', CAST(orders.ordered_at AS TIMESTAMP)) AS DATE) AS "orders.ordered_at",
        CAST(SUM(orders.order_total) AS DOUBLE) AS "orders.total_revenue",
        SUM(orders.order_total) AS "orders.order_total_sum"
      FROM orders AS orders
      WHERE
        (
          orders.ordered_at >= CAST('2026-08-01' AS DATE)
          AND orders.ordered_at < CAST('2026-12-01' AS DATE)
        )
      GROUP BY
        CAST(DATE_TRUNC('MONTH', CAST(orders.ordered_at AS TIMESTAMP)) AS DATE)
    ), shifted__time_shift_inner AS (
      SELECT
        CAST(DATE_TRUNC('MONTH', CAST(orders.ordered_at AS TIMESTAMP)) AS DATE) AS "ordered_at",
        SUM(orders.order_total) AS "order_total_sum"
      FROM orders AS orders
      WHERE
        orders.ordered_at >= CAST('2026-07-01' AS DATE)
        AND orders.ordered_at < CAST('2026-11-01' AS DATE)
      GROUP BY
        CAST(DATE_TRUNC('MONTH', CAST(orders.ordered_at AS TIMESTAMP)) AS DATE)
    ), sjoin__time_shift_inner AS (
      SELECT
        base."orders.ordered_at",
        base."orders.total_revenue",
        base."orders.order_total_sum",
        shifted__time_shift_inner."order_total_sum" AS "_time_shift_inner"
      FROM base
      LEFT JOIN shifted__time_shift_inner
        ON CAST(base."orders.ordered_at" - INTERVAL 1 MONTH AS DATE) IS NOT DISTINCT FROM shifted__time_shift_inner."ordered_at"
    ), step1 AS (
      SELECT
        "orders.ordered_at",
        "orders.total_revenue",
        "orders.order_total_sum",
        "_time_shift_inner",
        (
          "orders.order_total_sum" - "_time_shift_inner"
        ) / NULLIF(NULLIF("_time_shift_inner", 0), 0) AS "orders.change_pct_total_revenue"
      FROM sjoin__time_shift_inner
    )
    SELECT
      "orders.ordered_at",
      "orders.total_revenue",
      "orders.change_pct_total_revenue"
    FROM (
      SELECT
        "orders.ordered_at",
        "orders.total_revenue",
        "orders.order_total_sum",
        "_time_shift_inner",
        "orders.change_pct_total_revenue"
      FROM step1
    ) AS _outer
    ORDER BY
      "orders.ordered_at" ASC
    ```

## Why use it

- **The numbers agree.** Your agent uses the metrics you saved. Revenue means the same thing in every answer.
- **No joins to guess.** Your agent names a field in another table, and SLayer joins it.
- **Changes are live.** You can change a dataset while the server runs. There is no build step.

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
| Bring definitions from dbt or Cube | [SLayer vs dbt](dbt/slayer_vs_dbt.md), [dbt import](dbt/dbt_import.md), [Cube import](cube/cube_import.md) |
| Upgrade from 1.x | [Upgrading to 2.0](upgrading/2.0.md) |
