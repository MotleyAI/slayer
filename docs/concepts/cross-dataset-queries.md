# Cross-Dataset Queries

A query can read several datasets at once. A reference follows the [relationships](datasets.md#relationships)
between datasets, and SLayer adds the joins. Use this to group by a field of a related dataset, or to return metrics
from several datasets in one result.

```json
{
  "population": "orders",
  "dimensions": ["stores.regions.name"],
  "metrics": ["sum(orders.order_total)", "count(items.*)"]
}
```

This returns one row per region that has orders, with the order revenue and the number of items sold.

Each metric is computed over the rows of its own dataset, so following a to-many relationship does not count a row
twice. An order has several items, but `sum(orders.order_total)` is the same with or without `count(items.*)` next
to it.

## Examples

Every example runs on the bundled demo (`slayer datasources create demo --ingest`).

### Group by a field several relationships away

The dimension walks `items → orders → stores → regions`. The filter reads one more dataset, `products`.

```json
{
  "population": "items",
  "dimensions": ["orders.stores.regions.name"],
  "metrics": ["count(items.*)"],
  "filters": ["products.type = 'jaffle'"]
}
```

### Metrics from several datasets

A customer has many orders and many tweets. Each count is computed on its own, so neither multiplies the other.

```json
{
  "population": "customers",
  "dimensions": ["customers.loyalty_tier"],
  "metrics": ["count(customers.*)", "count(orders.*)", "count(tweets.*)"]
}
```

### Split a metric by a to-many dimension

An order can hold several product types, so its total cannot be split between them. Each row sums the orders that
contain that type, each order once. An order with both types counts in both rows, so the rows do not add up. The
response carries an `associated` warning.

```json
{
  "population": "orders",
  "dimensions": ["items.products.type"],
  "metrics": ["sum(orders.order_total)"]
}
```

Add `"to_many_handling": "error"` to make this query fail instead.

### Repeat a total on every row

`partition_by=[]` computes the aggregation over all rows and repeats the value. Here it gives the share of all
orders that contain each product type.

```json
{
  "population": "orders",
  "dimensions": ["items.products.type"],
  "metrics": [
    {"metric": "count(orders.*) / count(orders.*, partition_by=[])", "alias": "share_of_orders"}
  ]
}
```

### Filter by a related dataset

A filter across a to-many relationship keeps the rows that have at least one matching related row. This counts the
customers with at least one refunded order, each customer once.

```json
{
  "population": "customers",
  "metrics": ["count(customers.*)"],
  "filters": ["orders.status = 'refunded'"]
}
```

### Ask which population to use

`recommend-population` takes the fields and metrics you want and returns the population that fits them.

```bash
slayer recommend-population customers.name stores.name "sum(orders.order_total)"
```

```
Datasource: `jaffle_shop`
Recommended root dataset: `orders`

| Input item | Path from root |
|------------|----------------|
| `customers.name` | `customers.name` |
| `stores.name` | `stores.name` |
| `sum(orders.order_total)` | `sum(orders.order_total)` |
```

## Reference

### Multi-hop dimensions

A field reference starts with a dataset name. Each further dot follows a relationship to the next dataset, and the
last segment is the field. The same paths work in `dimensions`, `time_dimensions`, `filters`, `order` and metrics.

| Reference | What it reads |
|-----------|---------------|
| `orders.status` | A field of `orders`. |
| `customers.name` | A field of `customers`. SLayer finds the path from the population when only one leads there. |
| `stores.regions.name` | `regions`, reached through `stores`. Use this form to choose the route yourself. |
| `loyalty_accounts.referrer.name` | `customers`, reached through the relationship named `referrer`. Use a relationship's name when two relationships join the same datasets. |

A relationship can be followed in [both directions](datasets.md#bidirectional-traversal): `orders` declares its
relationship to `customers`, and a query on `customers` can still read `orders`. A path can end at a
[derived field](datasets.md#derived-fields-referencing-other-fields); SLayer adds the joins that field needs.

### Cross-dataset metrics

A metric names its dataset: `count(items.*)`, `sum(orders.order_total)`, or a saved metric such as
`orders.total_revenue`. SLayer computes it over that dataset's rows, whatever the population. How a dimension splits
the metric depends on the path from the metric's dataset to the dimension:

| Path from the metric's dataset to the dimension | Result |
|--------------------------------------------------|--------|
| Only to-one relationships | The metric is split exactly: each of its rows falls in at most one result row. |
| At least one to-many relationship | The metric is associated: each result row aggregates the rows of the metric's dataset that are related to it, each once. Result rows can overlap and do not add up. The response carries an `associated` warning. |

A relationship is to-one in a direction when it joins to the far dataset's primary key or another unique key, or
when its declared [`cardinality`](datasets.md#relationship-cardinality) says so. Every other relationship is treated
as to-many.

#### `to_many_handling`

This query field sets what happens when a metric cannot be split exactly.

| Value | What it does |
|-------|--------------|
| omitted or `"associate"` | Associates the metric and warns. |
| `"error"` | The query fails and names the metric and the dimension. |

To repeat a value across a dimension instead, give the aggregation
[`partition_by=`](expressions.md#aggregate-at-a-coarser-grain-partition_by) with the dimensions that do split it,
or `[]` for the total.

#### Where a cross-dataset metric can appear

| Position | Example |
|----------|---------|
| A metric, alone or in arithmetic | `sum(orders.order_total) / count(customers.*)` |
| An aggregation over fields of several datasets | `sum(orders.order_total * stores.tax_rate)`, computed over the dataset that reaches every field through to-one relationships. |
| With `window=`, `partition_by=`, `first` or `last` | `last(orders.order_total)`, `sum(orders.order_total, window='3m')` |
| `filters` | `count(orders.*) > 100` keeps only the result rows that pass. |
| `order` | `{"field": "count(items.*)", "direction": "desc"}`, even if the query does not return it. |
| A [dimension expression](queries.md#grouping-by-an-expression-over-an-aggregate) | `CASE WHEN count(orders.*, partition_by=stores.id) > 1000 THEN 'big' ELSE 'small' END` |

#### Column names

A result column is named after the reference as written, never after the population: `orders._count`,
`orders.order_total_sum`, `orders.total_revenue`. An aggregation's arguments are part of the name, as in
`orders.order_total_percentile_p_0_95` for `percentile(orders.order_total, p=0.95)`.

### Choosing a root dataset

The [population](queries.md#population) is the root of a query: the dataset whose rows the result lists.
`recommend-population` picks it for a list of items. The root is a dataset that reaches every requested field
through to-one relationships. When several datasets qualify, the one closest to the fields wins. With fields in the
list, metrics do not steer the choice.

| Parameter | Type | What it does |
|-----------|------|--------------|
| `items` | list of strings | The fields and metrics you want: `customers.name`, `sum(orders.order_total)`, `count(orders.*)`, `orders.total_revenue`. Each names its dataset. A bare name is accepted only for a [model-scoped metric](semantic-models.md#model-scoped-metrics). |
| `data_source` | string | The datasource to resolve names in. All items must belong to one datasource. Default: the datasource priority list decides. |
| `root_hint` | string | A dataset to use as the root. See [below](#forcing-a-root-with-root_hint). |
| `format` | string | MCP: `markdown` (default) or `json`. CLI: `text` (default) or `json`. |

The answer has these fields:

| Field | Type | What it holds |
|-------|------|---------------|
| `data_source` | string | The datasource the items resolved in. |
| `population` | string or null | The recommended population. |
| `reachable` | bool | `false` when no single dataset reaches every item, or when several do and none is closest. A warning then names them; pass one as `root_hint`. |
| `item_paths` | list of objects | When `reachable` is `true`, one entry per item: `input_item`, the `path` to write in the query, `attachment` (`true` for a metric) and `unrelated` (`true` for a metric on a dataset that no relationship path reaches). |
| `coverage` | list of objects | Filled when `reachable` is `false`: the best partial roots, each with `dataset_name`, `reachable_items` and `unreachable_items`. |
| `message` | string | A one-line summary. |
| `warnings` | list of strings | For example, why a `root_hint` was not used. |

When no dataset reaches everything, use `coverage` to split the request into the stages of a
[query list](saved-and-multistage-queries.md#query-lists).

| Surface | Call |
|---------|------|
| CLI | `slayer recommend-population ITEM... [--data-source X] [--root-hint M] [--format json]` |
| MCP | `recommend_population(items, data_source, root_hint, format)` |
| REST | `POST /recommend-population` with `{"items": [...], "data_source": null, "root_hint": null}` |
| Python | `recommend_population` on the [Python client](../reference/python-client.md) |

#### Forcing a root with `root_hint`

`root_hint` names the root you want, as `dataset` or `datasource.dataset`. Use it when you already know the grain,
for example a dataset that holds none of the items but links them.

```bash
slayer recommend-population customers.name regions.name --root-hint items
```

SLayer uses the hint when it reaches every item. Otherwise it recommends its own pick and a warning says what the
hint could not reach. The hint must be a dataset of the items' datasource; it cannot change the datasource.

## Worth knowing

- **Associated rows overlap.** Do not sum them. To get an exact split, declare the primary key or
  [`cardinality`](datasets.md#relationship-cardinality) that proves the relationship to-one.
- **The population decides which rows appear.** With `count(orders.*)` by `stores.name`, the population `stores`
  lists every store, with 0 for a store without orders. The population `orders` lists only stores that have orders.
- **A filter across a to-many relationship is an existence test.** It never multiplies rows, and the response
  carries an informational `semi_join_pushed` warning. On ClickHouse it needs server 25.4 or later; see
  [Database support](../database-support.md).
- **A dataset that no relationship path reaches can only be aggregated and filtered on its own fields.** The metric
  is computed over all its rows and repeats on every result row (per bucket when the query has a `time_spine` time
  dimension), with an `unrelated_dataset` warning. Its fields cannot be dimensions or order keys. The exception is a
  query stage without dimensions: it has at most one row, so its fields can be read directly.
