# Saved and Multistage Queries

A query list is a JSON list of queries that runs as one query. Each query in the list is a stage. Every stage
except the final one has a `name`, and a later stage reads it by that name, as it would a dataset. The rows of the
final stage are the result.

Use a query list when one aggregation is not enough, for example to average per-customer totals. Save a query or a
query list as a query-backed dataset to run it again by name.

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
    "metrics": ["avg(per_customer.revenue)"]
  }
]
```

The first stage returns one row per customer. The final stage returns the average of those totals.

## Examples

Every example runs on the bundled demo (`slayer datasources create demo --ingest`). On the command line, pass a
list inline or from a file: `slayer query @list.json`.

### Group a stage by a related dataset

A stage keeps a relationship of a dataset it reads when it returns the relationship's key fields as plain
dimensions. `per_customer` returns `orders.customer_id`, so the final stage can group by a field of `customers`.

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

### Join a dataset to a stage

An [`extensions`](queries.md#query-extensions) entry adds a relationship from `orders` to the stage. The final stage
then reads the stage's columns as it reads any related dataset's.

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

### Combine stages with a set query

A set query combines the rows of two or more stages with `union`, `intersect` or `except`, as SQL does. This one
lists customers who have both an order over 100 and a refunded order.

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

### Save a query

A dataset with `source_queries` is a query-backed dataset. `source_queries` holds a query list, and
`query_variables` gives a default for each `{placeholder}` in it.

```yaml
name: customer_revenue
description: Average revenue per customer by loyalty tier, for orders of one status.
source_queries:
  - name: per_customer
    population: orders
    dimensions: [orders.customer_id]
    metrics:
      - metric: sum(orders.order_total)
        alias: revenue
    filters:
      - "orders.status = '{status}'"
  - population: per_customer
    dimensions: [customers.loyalty_tier]
    metrics:
      - metric: avg(per_customer.revenue)
        alias: avg_revenue
query_variables:
  status: completed
```

```bash
slayer datasets create customer_revenue.yaml
```

### Run a saved query by name

Running a query-backed dataset by name runs its stored query list and returns the rows of the final stage.
`--variables` overrides the saved defaults.

```bash
slayer query customer_revenue
slayer query customer_revenue --variables status=refunded
```

### Refining a saved query

`--refine` merges extra clauses into the final stage of the saved query. The result is the same as if the final
stage had been saved with those clauses.

```bash
slayer query customer_revenue --refine '{"filters": "per_customer.revenue > 1000"}'
slayer query customer_revenue --refine '{"metrics": [{"metric": "count(per_customer.*)", "alias": "customers"}]}'
slayer query customer_revenue --refine '{"order": [{"field": "avg_revenue", "direction": "desc"}], "limit": 1}'
```

### Use a saved query as a population

Another query can name a query-backed dataset as its `population`, like any dataset.

```json
{
  "population": "customer_revenue",
  "metrics": ["max(customer_revenue.avg_revenue)"]
}
```

## Reference

### Query lists

A stage is a query object (see [Query fields](queries.md#query-fields)) or a [set query](#set-queries).

- Every stage except the final one needs a `name`. Names are unique in the list.
- A stage reads another stage by name: as its `population`, as the `dataset` of an `extensions` entry, as the `to`
  of a relationship, or in a reference such as `per_customer.revenue`.
- A stage cannot read itself or the final stage, and stages cannot read each other in a cycle.
- The order of the stages before the final one does not matter.
- A stage that the final stage does not need is left out of the SQL. It must still be a valid query.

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
| `operation` | string | `union`, `intersect` or `except`. Required. |
| `inputs` | list of strings | Names of two or more other stages, combined left to right. Required. |
| `all` | bool | `true` keeps duplicate rows. Default `false`. |
| `name` | string | Names the set query, so that a later stage can use it as its `population`. |
| `order` | list | Sort keys. They name the result's columns. |
| `limit`, `offset` | int | As in a query. |

The inputs' columns are matched by position. The result takes the column names of the first input.

### Query-backed dataset keys

| Key | Type | What it does |
|-----|------|--------------|
| `source_queries` | list | The saved query list. A single query is a list of one. |
| `query_variables` | object | Default values for the `{placeholder}`s in `source_queries`. |

Saving works out the dataset's fields from the final stage. The MCP `create_dataset` tool saves a query through
its `query` and `variables` arguments. See [Query-backed datasets](datasets.md#query-backed-datasets).

### Where lists and names are accepted

| Surface | Query list | Saved query by name |
|---------|------------|---------------------|
| CLI | `slayer query '[...]'` or `slayer query @list.json` | `slayer query <name>` |
| MCP `query` tool | `query=[...]` | `query="<name>"` |
| REST `POST /query` | `{"queries": [...]}` | `{"name": "<name>"}` |
| [Python](../reference/python-client.md) | a list | a string |

The CLI reads its argument as a dataset name unless it starts with `{` or `[`, or is an `@file`.

Each surface takes these options:

| Option | CLI flag | What it does |
|--------|----------|--------------|
| `variables` | `--variables KEY=VALUE` (repeatable) or `--variables-json '{...}'` | [Variable](filters.md#variables) values. They override a stage's own `variables` and the saved defaults. |
| `refine` | `--refine '{...}'` or `--refine @file` | Clauses merged into the final stage. Only with a saved query's name. |
| `dry_run` | `--dry-run` | Returns the SQL without running it. |
| `explain` | `--explain` | Runs the database's `EXPLAIN` on the query. |

On REST, query fields such as `filters` or `limit` are not allowed next to `name`. Put them in `refine`.

### Refinement keys

A refinement takes these query fields, written as in a query. It takes no other field: the saved `population`,
`extensions` and `variables` stay as they are.

| Key | How it merges |
|-----|---------------|
| `dimensions`, `metrics` | Added after the saved entries. An entry equal to a saved one is ignored. |
| `time_dimensions` | Added after the saved entries. For a saved field and granularity, it can add a `date_range` or `label` that the saved entry lacks. |
| `filters` | Added to the saved conditions. All of them must hold. |
| `order`, `limit`, `offset`, `main_time_dimension`, `time_zone` | Replaces the saved value. `null` clears it. |
| `whole_periods_only`, `distinct_dimension_values`, `to_many_handling` | Replaces the saved value. |

## Worth knowing

- **A stage name wins over a dataset with the same name**, but only for the queries of its own list. Stored
  relationships still reach the dataset.
- **A column from a related dataset gets a flat name in a stage.** A stage `s` with the dimension `customers.name`
  returns the column `s.customers__name`. `s.customers.name` does not read that column.
- **A refinement changes the final stage only.** It can read what the final stage can read: the columns of the
  stages before it and the datasets related to them. A saved query whose final stage is a set query cannot be
  refined; use it as the `population` of another query instead.
- **A refinement cannot change a saved entry.** The same name with another expression is an error, and so is another
  `date_range` on a saved time dimension. To narrow a saved date range, add a filter on the time field.
- **Adding a second granularity renames the saved column.** Refining a monthly `orders.ordered_at` with a yearly
  one returns `orders.ordered_at.month` and `orders.ordered_at.year`.
