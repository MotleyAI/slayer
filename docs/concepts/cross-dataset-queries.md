# Cross-dataset queries

A query can use fields and metrics from several datasets at once. You name them, and SLayer adds the joins. It
follows the [relationships](datasets.md#relationships) between your datasets.

Your agent does not need to know the joins. It names what it wants, and gets one result: rows grouped by fields of
any related dataset, with metrics from any related dataset. Each metric is counted on its own rows, so nothing is
counted twice.

!!! example "What it looks like"

    ```json
    {
      "population": "orders",
      "dimensions": ["stores.regions.name"],
      "metrics": ["sum(orders.order_total)", "count(items.*)"]
    }
    ```

    | stores.regions.name | orders.order_total_sum | items._count |
    |---------------------|------------------------|--------------|
    | Midwest | 149107.18 | 20057 |
    | Northeast | 2758620.34 | 370763 |
    | West | 121970.28 | 16157 |

    An order has many items, but the revenue is not multiplied by them. `sum(orders.order_total)` is the same with or
    without `count(items.*)` next to it.

## The parts

- **Paths** follow relationships. In `stores.regions.name`, each dot is one step: to `stores`, to `regions`, then the
  `name` field.
- **Metrics from other datasets** each count their own rows. `count(items.*)` counts items, whatever else is in the
  query.
- **Associated metrics** are split by a dimension they have many of. An order can hold several product types, so it
  counts once under each. The rows overlap, and SLayer warns you.
- **The population** is the dataset you count. Each result row is a group of its rows. `recommend-population`
  suggests one.

## Examples

Every example runs on the bundled demo (`slayer datasources create demo --ingest`).

### Group by a field several steps away

The dimension goes `items → orders → stores → regions`. The filter reads one more dataset, `products`.

```json
{
  "population": "items",
  "dimensions": ["orders.stores.regions.name"],
  "metrics": ["count(items.*)"],
  "filters": ["products.type = 'jaffle'"]
}
```

| orders.stores.regions.name | items._count |
|----------------------------|--------------|
| Midwest | 4386 |
| Northeast | 86288 |
| West | 3595 |

### Metrics from several datasets

A customer has many orders and many tweets. Each count is taken on its own, so neither multiplies the other.

```json
{
  "population": "customers",
  "dimensions": ["customers.loyalty_tier"],
  "metrics": ["count(customers.*)", "count(orders.*)", "count(tweets.*)"]
}
```

| customers.loyalty_tier | customers._count | orders._count | tweets._count |
|------------------------|------------------|---------------|---------------|
| bronze | 333 | 49867 | 16132 |
| gold | 59 | 8875 | 2010 |
| silver | 184 | 28412 | 10956 |
| | 1208 | 188011 | 60258 |

### Split a metric by a to-many dimension

Each row sums the orders that contain that product type, each order once. An order with both types counts in both
rows.

```json
{
  "population": "orders",
  "dimensions": ["items.products.type"],
  "metrics": ["sum(orders.order_total)"]
}
```

| items.products.type | orders.order_total_sum |
|---------------------|------------------------|
| beverage | 2918279.16 |
| jaffle | 1719292.16 |
| | 0.00 |

The rows add up to more than the total revenue of 3029697.80. The response carries an `associated` warning. Add
`"to_many_handling": "error"` to make such a query fail instead.

### Repeat a total on every row

`partition_by=[]` aggregates over all rows and repeats the value. Here it gives the share of all orders that contain
each product type.

```json
{
  "population": "orders",
  "dimensions": ["items.products.type"],
  "metrics": [
    {"metric": "count(orders.*) / count(orders.*, partition_by=[])", "alias": "share_of_orders"}
  ]
}
```

| items.products.type | share_of_orders |
|---------------------|-----------------|
| beverage | 0.974 |
| jaffle | 0.237 |
| | 0.007 |

### Filter by a related dataset

A filter on the "many" side keeps the rows that have at least one match. This counts the customers with a refunded
order, each customer once.

```json
{
  "population": "customers",
  "metrics": ["count(customers.*)"],
  "filters": ["orders.status = 'refunded'"]
}
```

| customers._count |
|------------------|
| 1660 |

### Ask which population to use

`recommend-population` takes the fields and metrics you want. It returns the population and the path to write for
each one.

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

## Link two datasets

Relationships live on datasets. [Ingestion](ingestion.md) adds them from foreign keys, and you add the rest. See
[Relationships](datasets.md#relationships).

A relationship can also join on a [condition](datasets.md#relationship-conditions), such as the version of a row that
was valid on the order's date.

## Reference

### Multi-hop dimensions

A name starts with a dataset. Each further dot follows a relationship, and the last part is the field. The same
names work in `dimensions`, `time_dimensions`, `filters`, `order` and metrics.

| Name | What it reads |
|------|---------------|
| `orders.status` | A field of `orders`. |
| `customers.name` | A field of `customers`. SLayer finds the path when only one leads there. |
| `stores.regions.name` | A field of `regions`, reached through `stores`. Use this form to choose the route. |
| `loyalty_accounts.referrer.name` | A field of `customers`, reached through the relationship named `referrer`. |

A relationship works in [both directions](datasets.md#bidirectional-traversal). `orders` has the relationship to
`customers`, and a query on `customers` can still read `orders`.

### Cross-dataset metrics

A metric names its dataset: `count(items.*)`, `sum(orders.order_total)` or a saved metric such as
`orders.total_revenue`. SLayer computes it over that dataset's rows, whatever the population.

How a dimension splits the metric depends on the path between them:

| Path from the metric's dataset to the dimension | Result |
|--------------------------------------------------|--------|
| Only to-one steps | Exact. Each of the metric's rows falls in one result row at most. |
| At least one to-many step | Associated. Each result row counts its related rows once. The rows overlap and do not add up. |

A step is to-one when it joins to a primary key or a unique field. A declared
[`cardinality`](datasets.md#relationship-cardinality) can also make it to-one. Every other step is to-many.

#### `to_many_handling`

This query field sets what happens when a metric cannot be split exactly.

| Value | What it does |
|-------|--------------|
| `"associate"` | The default. Associates the metric and adds an `associated` warning. |
| `"error"` | The query fails and names the metric and the dimension. |

To repeat a value across a dimension instead, give the aggregation
[`partition_by=`](expressions.md#aggregate-at-a-coarser-grain-partition_by). List the dimensions that do split it,
or `[]` for the total.

#### Where a cross-dataset metric can appear

| Position | Example |
|----------|---------|
| A metric, alone or in arithmetic | `sum(orders.order_total) / count(customers.*)` |
| An aggregation over several datasets' fields | `sum(orders.order_total * stores.tax_rate)` |
| With `window=`, `partition_by=`, `first` or `last` | `sum(orders.order_total, window='3m')` |
| `filters` | `count(orders.*) > 100` keeps the result rows that pass. |
| `order` | `{"field": "count(items.*)", "direction": "desc"}`, even if the query does not return it. |
| A [dimension expression](queries.md#grouping-by-an-expression-over-an-aggregate) | `CASE WHEN count(orders.*, partition_by=stores.id) > 1000 THEN 'big' ELSE 'small' END` |

An aggregation over several datasets' fields is computed on the dataset that reaches them all through to-one steps.

#### Column names

A column is named after the metric as written, never after the population: `orders._count`,
`orders.order_total_sum`, `orders.total_revenue`. Arguments are part of the name:
`percentile(orders.order_total, p=0.95)` is `orders.order_total_percentile_p_0_95`.

#### Past an alias of a joined population

When the [population joins datasets](queries.md#population), a path can continue past an alias: `o.customers.name`,
`count(o.customers.*)`. It follows the relationships of the alias's dataset in both directions, so over
`stores s` joined to `orders o`, `count(s.orders.*)` follows the orders' relationship to stores backwards. The path
may reach or cross a [query-backed dataset](datasets.md#query-backed-datasets), as it may from any population.

A metric past an alias counts the rows that alias's rows reach, each once. Here the join keeps the Brooklyn store's
orders, so the query counts the customers who ordered there.

```json
{
  "population": {
    "dataset": "orders", "alias": "o",
    "joins": [{"type": "inner", "dataset": "stores", "alias": "s", "on": "o.store_id = s.id AND s.name = 'Brooklyn'"}]
  },
  "metrics": ["count(o.customers.*)"]
}
```

A filter or a dimension on another alias restricts or groups the metric through the joined rows.

### Choosing a root dataset

The [population](queries.md#population) is the root of a query. `recommend-population` picks one for a list of
fields and metrics.

The root is a dataset that reaches every field through to-one steps. When several do, the one closest to the fields
wins. Metrics do not steer the choice when the list has fields.

| Parameter | Type | What it does |
|-----------|------|--------------|
| `items` | list of strings | The fields and metrics you want, such as `customers.name` or `sum(orders.order_total)`. Each starts with its dataset. |
| `data_source` | string | The datasource for the names. Without it, SLayer uses the [datasource priority](../configuration/storage.md). |
| `root_hint` | string | A dataset to use as the root. See [below](#forcing-a-root-with-root_hint). |
| `format` | string | MCP: `markdown` (default) or `json`. CLI: `text` (default) or `json`. |

A bare name in `items` works only for a [model-scoped metric](semantic-models.md#model-scoped-metrics).

The answer:

| Field | Type | What it holds |
|-------|------|---------------|
| `data_source` | string | The datasource of the items. |
| `population` | string or null | The recommended population. |
| `reachable` | bool | `false` when SLayer cannot pick one root. A warning says why. |
| `item_paths` | list | One entry per item: `input_item` and the `path` to write in the query. |
| `item_paths[].attachment` | bool | `true` for a metric. |
| `item_paths[].unrelated` | bool | `true` for a metric on a dataset that no relationship reaches. |
| `coverage` | list | When `reachable` is `false`: the best partial roots, with what each reaches. |
| `message` | string | A one-line summary. |
| `warnings` | list of strings | Notes, such as why a `root_hint` was not used. |

When no dataset reaches everything, split the request into the stages of a
[query list](saved-and-multistage-queries.md#query-lists). `coverage` shows how.

| Interface | Call |
|-----------|------|
| CLI | `slayer recommend-population ITEM... [--data-source X] [--root-hint M] [--format json]` |
| MCP | `recommend_population(items, data_source, root_hint, format)` |
| REST | `POST /recommend-population` with `{"items": [...], "data_source": null, "root_hint": null}` |
| Python | `recommend_population` on the [Python client](../reference/python-client.md) |

#### Forcing a root with `root_hint`

`root_hint` names the root you want, as `dataset` or `datasource.dataset`. Use it when you already know the grain,
such as a dataset that links the items without holding any of them.

```bash
slayer recommend-population customers.name regions.name --root-hint items
```

SLayer uses the hint when it reaches every item. Otherwise it picks its own root, and a warning says what the hint
could not reach. The hint cannot change the datasource.

## Worth knowing

- **Associated rows overlap.** Do not add them up. A primary key or a declared
  [`cardinality`](datasets.md#relationship-cardinality) can make the split exact.
- **The population sets which rows appear.** For `count(orders.*)` by `stores.name`, the population `stores` lists
  every store, with 0 for a store without orders. The population `orders` lists only stores with orders.
- **A filter on the "many" side never multiplies rows.** It keeps the rows with a match, and adds a
  `semi_join_pushed` warning for information. On ClickHouse it needs server 25.4 or later.
- **A dataset that no relationship reaches is not split by your dimensions.** Its metric covers all its rows and
  repeats on every result row, with an `unrelated_dataset` warning. You can filter on its fields, but not group by
  them.

## See also

- [Datasets](datasets.md#relationships): how to write a relationship.
- [Queries](queries.md): the parts of a query.
- [Expressions](expressions.md): `partition_by=`, `window=` and other aggregation options.
- [Saved and multistage queries](saved-and-multistage-queries.md): when one query is not enough.
