# Saved and multistage queries

A query list runs several queries as one. A later query in the list reads the rows of an earlier one, as if they were
a dataset. Use it when one aggregation is not enough, such as an average of per-customer totals.

A saved query is a query stored as a dataset. You run it again by its name, and you can add filters or columns each
time.

Your agent sends a query list through the MCP `query` tool, like a single [query](queries.md), and gets rows back.
You save the queries it should reuse, and it runs them by name.

!!! example "What it looks like"

    ```json
    [
      {
        "name": "per_customer",
        "population": "orders",
        "dimensions": ["orders.customer_id"],
        "metrics": [{"metric": "sum(orders.order_total)", "alias": "revenue"}]
      },
      {
        "population": "per_customer",
        "metrics": [{"metric": "avg(per_customer.revenue)", "alias": "avg_revenue"}]
      }
    ]
    ```

    | avg_revenue |
    |-------------|
    | 1698.26 |

    The first query returns one row per customer, with that customer's revenue. The second averages those rows.

## The parts

- **Stages** are the queries in a list. Every stage but the last has a `name`.
- **Stage names** let a later stage read an earlier one, as its `population` or in a name such as
  `per_customer.revenue`.
- **The last stage** returns the result.
- **Set queries** combine the rows of stages with `union`, `intersect` or `except`.
- **Saved queries** are datasets with `source_queries`. You run them by name.
- **Refinements** add filters, columns or a sort to a saved query when you run it.

## Examples

Every example runs on the bundled demo (`slayer datasources create demo --ingest`). On the CLI, pass a list inline or
from a file: `slayer query @list.json`.

### Group a stage by a related dataset

A stage that returns a key as a plain dimension keeps that key's relationships. `per_customer` returns
`orders.customer_id`, so the last stage can group by `customers.loyalty_tier`. A relationship's name reaches its
target from the stage, and the dataset the relationship comes from is reached by that dataset's name.

```json
[
  {
    "name": "per_customer",
    "population": "orders",
    "dimensions": ["orders.customer_id"],
    "metrics": [{"metric": "sum(orders.order_total)", "alias": "revenue"}]
  },
  {
    "population": "per_customer",
    "dimensions": ["customers.loyalty_tier"],
    "metrics": [{"metric": "avg(per_customer.revenue)", "alias": "avg_revenue"}]
  }
]
```

| customers.loyalty_tier | avg_revenue |
|------------------------|-------------|
| bronze | 1691.48 |
| gold | 1770.71 |
| silver | 1683.64 |
| | 1698.82 |

### Join a dataset to a stage

An [`extensions`](queries.md#query-extensions) entry adds a relationship from `orders` to the stage. The last stage
then reads `customer_totals.lifetime` like any related field.

```json
[
  {
    "name": "customer_totals",
    "population": "orders",
    "dimensions": ["orders.customer_id"],
    "metrics": [{"metric": "sum(orders.order_total)", "alias": "lifetime"}]
  },
  {
    "population": "orders",
    "extensions": [
      {"dataset": "orders", "relationships": [
        {"to": "customer_totals", "from_columns": ["customer_id"], "to_columns": ["customer_id"]}
      ]}
    ],
    "dimensions": [
      {"field": "CASE WHEN customer_totals.lifetime > 1000 THEN 'high' ELSE 'low' END", "alias": "spender"}
    ],
    "metrics": ["count(orders.*)"]
  }
]
```

| spender | orders._count |
|---------|---------------|
| high | 245267 |
| low | 29898 |

### Combine stages with a set query

`intersect` keeps the rows found in both stages: customers with an order over 100 and a refunded order. `union` and
`except` work as in SQL.

```json
[
  {
    "name": "big",
    "population": "orders",
    "dimensions": [{"field": "orders.customer_id", "alias": "customer_id"}],
    "filters": ["orders.order_total > 100"]
  },
  {
    "name": "refunded",
    "population": "orders",
    "dimensions": [{"field": "orders.customer_id", "alias": "customer_id"}],
    "filters": ["orders.status = 'refunded'"]
  },
  {"operation": "intersect", "inputs": ["big", "refunded"], "order": [{"field": "customer_id"}], "limit": 5}
]
```

## Saved queries

To save a query, write a dataset with `source_queries` instead of a table.
[Query-backed datasets](datasets.md#query-backed-datasets) shows how its fields are named.

This one saves the loyalty-tier list above, for orders of one `{status}`:

```yaml
name: customer_revenue
description: Average revenue per customer by loyalty tier, for orders of one status.
source_queries:
  - name: per_customer
    population: orders
    dimensions: [orders.customer_id]
    metrics:
      - {metric: "sum(orders.order_total)", alias: revenue}
    filters: ["orders.status = '{status}'"]
  - population: per_customer
    dimensions: [customers.loyalty_tier]
    metrics:
      - {metric: "avg(per_customer.revenue)", alias: avg_revenue}
query_variables:
  status: completed
```

```bash
slayer datasets create customer_revenue.yaml
```

Agents save a query with the MCP `create_dataset` tool, through its `query` and `variables` arguments.

### Run a saved query by name

You get the rows of its last stage. `--variables` replaces the saved defaults.

```bash
slayer query customer_revenue
slayer query customer_revenue --variables status=refunded
```

The first command returns the completed orders:

| customers.loyalty_tier | avg_revenue |
|------------------------|-------------|
| bronze | 1524.77 |
| gold | 1609.64 |
| silver | 1509.45 |
| | 1529.90 |

### Refining a saved query

`--refine` adds clauses to the last stage. You get the same rows as if the stage had been saved with them.

```bash
slayer query customer_revenue --refine '{"filters": "per_customer.revenue > 1000"}'
slayer query customer_revenue --refine '{"metrics": [{"metric": "count(per_customer.*)", "alias": "customers"}]}'
slayer query customer_revenue --refine '{"order": [{"field": "avg_revenue", "direction": "desc"}], "limit": 1}'
```

### Use a saved query as a population

Another query reads a saved query like any dataset.

```json
{
  "population": "customer_revenue",
  "metrics": ["max(customer_revenue.avg_revenue)"]
}
```

| customer_revenue.avg_revenue_max |
|----------------------------------|
| 1609.64 |

## Reference

### Query lists

A stage is a [query](queries.md#query-fields) or a [set query](#set-queries).

- Every stage but the last needs a `name`. Names are unique in the list.
- A stage reads another by name: as its `population`, in an `extensions` entry, as a relationship's `to`, or in a
  field name such as `per_customer.revenue`.
- A stage cannot read itself or the last stage. Stages cannot read each other in a loop.
- The stages before the last can come in any order.
- A stage the last one does not need is not run. It must still be a valid query.

A later stage reads a stage's columns by these names. `s` is the stage's name.

| In the stage | Read as |
|--------------|---------|
| An entry with an `alias`, such as `revenue` | `s.revenue` |
| A dimension of the stage's population, `orders.status` | `s.status` |
| A dimension of a related dataset, `customers.name` | `s.customers__name` |
| A time dimension, `orders.ordered_at` | `s.ordered_at` |
| A metric without an alias, `sum(orders.order_total)` | `s.order_total_sum` |
| `count(orders.*)` | `s._count` |

### Set queries

| Key | Type | What it does |
|-----|------|--------------|
| `operation` | string | Required. `union`, `intersect` or `except`. |
| `inputs` | list of strings | Required. Two or more stage names, combined left to right. |
| `all` | bool | `true` keeps duplicate rows. Default `false`. |
| `name` | string | Lets a later stage use the set query as its `population`. |
| `order` | list | Sorts by the result's column names. |
| `limit`, `offset` | int | As in a query. |

Columns are matched by position. The result takes the column names of the first input.

### Saved query keys

| Key | Type | What it does |
|-----|------|--------------|
| `source_queries` | list | The saved query list. A single query is a list of one. |
| `query_variables` | object | Default values for the `{placeholders}` in `source_queries`. |
| `source_statement` | string | The [SLayer SQL](../interfaces/slayer-sql.md#where-a-query-is-saved) statement the query was saved from, as written. |

SLayer fills in the dataset's fields when you save it, one for each column of the last stage.

### Where you can run them

| Interface | Query list | Saved query by name |
|-----------|------------|---------------------|
| CLI | `slayer query '[...]'` or `slayer query @list.json` | `slayer query <name>` |
| MCP `query` tool | `query=[...]` | `query="<name>"` |
| REST `POST /query` | `{"queries": [...]}` | `{"name": "<name>"}` |
| [Python](../reference/python-client.md) | a list | a string |

The CLI reads its argument as a name unless it starts with `{` or `[`, or is an `@file`.

### Run options

Every interface takes these options.

| Option | CLI flag | What it does |
|--------|----------|--------------|
| `variables` | `--variables KEY=VALUE` (repeatable) or `--variables-json '{...}'` | [Variable](filters.md#variables) values. They win over a stage's own `variables` and the saved defaults. |
| `refine` | `--refine '{...}'` or `--refine @file` | Clauses added to the last stage. Only with a saved query's name. |
| `dry_run` | `--dry-run` | Returns the SQL without running it. |
| `explain` | `--explain` | Runs the database's `EXPLAIN` on the query. |

On REST, put query fields such as `filters` or `limit` in `refine`, not next to `name`.

### Refinement keys

A refinement takes these query fields, written as in a query. The saved `population`, `extensions` and `variables`
stay as they are.

| Key | How it merges |
|-----|---------------|
| `dimensions`, `metrics` | Added after the saved entries. An entry equal to a saved one is ignored. |
| `time_dimensions` | Added after the saved entries. It can add a `date_range` or `label` to a saved entry that has none. |
| `filters` | Added to the saved conditions. All of them must hold. |
| `order`, `limit`, `offset`, `main_time_dimension`, `time_zone` | Replaces the saved value. `null` clears it. |
| `whole_periods_only`, `distinct_dimension_values`, `to_many_handling` | Replaces the saved value. |

## Worth knowing

- **A related dataset's column gets a flat name in a stage.** Read `customers.name` from stage `s` as
  `s.customers__name`. `s.customers.name` does not find it.
- **A refinement changes the last stage only.** It can read what that stage reads: earlier stages and their related
  datasets.
- **A saved query that ends in a set query cannot be refined.** Use it as another query's `population` instead.
- **A refinement cannot change a saved entry.** A saved name with a new expression is an error, and so is a new
  `date_range` on a saved time dimension. To narrow saved dates, add a filter on the date field.
- **A stage name hides a dataset with the same name**, but only inside its own list. Stored relationships still reach
  the dataset.

## See also

- [Queries](queries.md): the fields every stage can use.
- [Query-backed datasets](datasets.md#query-backed-datasets): saving a query as a dataset.
- [Variables](filters.md#variables): `{placeholders}` and their values.
- [Multistage queries notebook](https://github.com/MotleyAI/slayer/blob/main/docs/examples/06_multistage_queries/multistage_queries_nb.ipynb): these queries, run from Python.
