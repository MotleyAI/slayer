# Queries

A query asks SLayer for data. It says which numbers to return and how to group them. SLayer writes the SQL, runs it
on your database and returns the rows.

Most queries come from AI agents. Your agent sends one through the MCP `query` tool whenever it needs data, and gets
rows back. Apps send the same JSON through the REST API or the Python client, and you can run one from the CLI.

!!! example "What it looks like"

    ```json
    {
      "dimensions": ["orders.status"],
      "metrics": ["count(orders.*)"]
    }
    ```

    | orders.status | orders._count |
    |---------------|---------------|
    | cancelled | 8300 |
    | completed | 247716 |
    | refunded | 19149 |

## The parts of a query

- **Metrics** are the numbers: `count(orders.*)`, `sum(orders.order_total)`, or a metric saved on a dataset.
- **Dimensions** group the numbers. You get one row per value, such as one per `orders.status`.
- **Time dimensions** group by a date, cut to a month, week or other period.
- **Filters** choose the rows to count, such as `orders.status = 'completed'`.
- **Order** and **limit** sort the rows and keep the first few.

Every name starts with its [dataset](datasets.md): `orders.status` is the `status` field of `orders`. A name can go
through related datasets, such as `stores.regions.name`. SLayer adds the joins.

## Examples

Every example runs on the bundled demo (`slayer datasources create demo --ingest`).

### Revenue by month

```json
{
  "metrics": ["sum(orders.order_total)"],
  "time_dimensions": [
    {"field": "orders.ordered_at", "granularity": "month", "date_range": "last 6 months"}
  ]
}
```

### Top 5 customers by revenue

An `alias` names a column. You can then use the name in `order`.

```json
{
  "dimensions": ["customers.name"],
  "metrics": [{"metric": "sum(orders.order_total)", "alias": "revenue"}],
  "order": [{"field": "revenue", "direction": "desc"}],
  "limit": 5
}
```

| customers.name | revenue |
|----------------|---------|
| Theodore Anderson | $9319.34 |
| Rhonda Gomez | $9303.37 |
| Joshua Wells | $9087.15 |
| Shane Yates | $8971.60 |
| Angela Huffman | $8393.82 |

### Count only some rows

All filters in the list must hold. [Filters](filters.md) covers the operators.

```json
{
  "dimensions": ["stores.name"],
  "metrics": ["count(orders.*)"],
  "filters": ["orders.status = 'completed'", "orders.order_total > 20"]
}
```

| stores.name | orders._count |
|-------------|---------------|
| Brooklyn | 12893 |
| Chicago | 1436 |
| Philadelphia | 12810 |
| San Francisco | 1241 |

### Build a metric from other metrics

A metric can use the names of other metrics in the same query. `change` compares each month with the one before.
[Expressions](expressions.md) lists the other functions.

```json
{
  "metrics": [
    {"metric": "sum(orders.order_total)", "alias": "revenue"},
    {"metric": "revenue / count(orders.*)", "alias": "avg_order"},
    {"metric": "change(revenue)", "alias": "change"}
  ],
  "time_dimensions": [{"field": "orders.ordered_at", "granularity": "month", "date_range": "last 6 months"}]
}
```

### Group by a computed value

<a id="expression-dimensions"></a>A dimension can be an expression. Give it an `alias` to name the column.

```json
{
  "dimensions": [
    {"field": "CASE WHEN orders.order_total > 20 THEN 'large' ELSE 'small' END", "alias": "size"}
  ],
  "metrics": ["count(orders.*)"]
}
```

| size | orders._count |
|------|---------------|
| large | 31540 |
| small | 243625 |

<a id="grouping-by-an-expression-over-an-aggregate"></a>The expression can also use an aggregate, if
[`partition_by=`](expressions.md#aggregate-at-a-coarser-grain-partition_by) says what to aggregate over. For example,
`sum(orders.order_total, partition_by=orders.customer_id)` is each order's customer total.

### Group by a dataset's rows

<a id="dataset-dimensions"></a>A dimension written `customers.*` groups by each customer, without showing its key. Two
customers with the same name stay two rows.

```json
{
  "dimensions": ["customers.*", "customers.name"],
  "metrics": ["count(orders.*)"]
}
```

The key is the dataset's `primary_key`. It must be a field of the dataset, and it can be `hidden`. A stage's key is
its dimensions.

### List every value as a row

<a id="filled-dimensions"></a>A query returns only the values that have rows. Write a dimension as `fill(k)` to list
every value of `k`, or `fill(k, V)` to list every value of the field `V`, from a dataset or a stage.

```json
{
  "dimensions": ["fill(stores.name)"],
  "metrics": ["count(orders.*)"]
}
```

| stores.name | orders._count |
|-------------|---------------|
| Brooklyn | 132830 |
| Chicago | 13348 |
| Los Angeles | 0 |
| New Orleans | 0 |
| Philadelphia | 118138 |
| San Francisco | 10849 |

Without `fill`, Los Angeles and New Orleans are missing. Several filled dimensions give the full grid, such as every
loyalty tier by every store. Your months and numbers depend on the day you built the demo.

- Each filled value is crossed with the rows of the other dimensions. A row the query returns without `fill` is kept.
- An empty cell takes each aggregation's empty value: 0 for counts, `[]` for `collect`, NULL otherwise. For another
  value, write `coalesce(sum(orders.amount), 0)`.
- Filters on `V`'s dataset, or on a dataset it reaches many-to-one, restrict the values. Other filters never do.
- Transforms such as `rank` and `cumsum` run over the filled rows. A metric filter such as `count(orders.*) > 0`
  removes the empty cells again.
- The column is named, filtered and ordered as `k`.

### List rows

<a id="raw-rows-distinct_dimension_values"></a>A query without metrics returns each distinct combination of its
dimensions. Set `distinct_dimension_values` to `false` to get every row instead.

```json
{
  "dimensions": ["orders.id", "orders.status", "orders.order_total"],
  "filters": "orders.order_total > 100",
  "limit": 3,
  "distinct_dimension_values": false
}
```

## Reference

### Query fields

Every field is optional.

| Field | Type | What it does |
|-------|------|--------------|
| `metrics` | list | The numbers to return. See [Metrics](#metrics). |
| `dimensions` | list | What to group by. See [Dimensions](#dimensions). |
| `time_dimensions` | list | Dates to group by, cut to a period. See [Time dimensions](#time-dimensions). |
| `filters` | string or list | Conditions that must all hold. See [Filters](filters.md). |
| `order` | list | How to sort. See [Order](#order). |
| `limit` | int | The most rows to return. |
| `offset` | int | Rows to skip. |
| `population` | string or object | The dataset to count. See [Population](#population). |
| `variables` | object | Values for `{placeholders}` in filters. See [Variables](filters.md#variables). |
| `distinct_dimension_values` | bool | `false` returns every row instead of distinct values. Default `true`. |
| `main_time_dimension` | string | The time dimension that `change` and similar functions follow, when there are several. |
| `whole_periods_only` | bool | Leaves out the current, unfinished period. See [Time](time.md#whole_periods_only). |
| `time_zone` | string | The time zone for dates and times, such as `Europe/Berlin`. See [Time zones](time.md#time-zones). |
| `to_many_handling` | string | `associate` (default) or `error`. See [Cross-dataset metrics](cross-dataset-queries.md#cross-dataset-metrics). |
| `extensions` | list | Metrics and relationships for this query only. See [Query extensions](#query-extensions). |
| `ontology` | string | Read names from an [ontology](ontologies.md) instead of from datasets. |
| `name` | string | Names the query, so that a later query in a [query list](saved-and-multistage-queries.md#query-lists) can read it. |

A saved query also has `version` and `population_inferred`. SLayer writes both.

### Metrics

A metric is a string, or an object when it needs a name. See [Expressions](expressions.md) for what you can write.

| Key | What it does |
|-----|--------------|
| `metric` | The expression, such as `sum(orders.order_total)`, or a saved metric such as `orders.total_revenue`. |
| `alias` | The column name, any text, such as `Grand Total`. Without one, `sum(orders.order_total)` is named `orders.order_total_sum`. |
| `label` | A display name. It comes back in the response's `attributes`. |
| `datatype` | Casts the column to this type. |
| `description`, `meta` | A description, and any JSON you want to keep with it. |

### Dimensions

A dimension is a string, or an object when it needs a name or a label.

| Key | What it does |
|-----|--------------|
| `field` | A field, such as `stores.regions.name`, an expression, a dataset's rows, such as `customers.*`, or [`fill(k)`](#list-every-value-as-a-row). |
| `alias` | The column name. |
| `label` | A display name. It comes back in the response's `attributes`. |

### Time dimensions

<a id="timedimension"></a>A time dimension groups by a date, cut to a period.

| Key | What it does |
|-----|--------------|
| `field` | A date or timestamp field. |
| `granularity` | The period: `second`, `minute`, `hour`, `day`, `week`, `week_sunday`, `month`, `quarter`, `year`, or a [custom one](time.md#custom-granularities). |
| `date_range` | The dates to return: `"last month"`, `"2025-Q1"`, or a pair such as `["2025-01-01", "2025-03-31"]`. See [Time](time.md#date_range). |
| `alias` | The column name. |
| `label` | A display name. |

`week` starts on Monday and `week_sunday` on Sunday.

### Order

| Key | What it does |
|-----|--------------|
| `field` | A column, a field or a metric. |
| `direction` | `asc` (default) or `desc`. |
| `nulls` | `first` or `last`. Default `last`, except on SQL Server. |

<a id="ordering-by-something-you-dont-project"></a>You can sort by a metric the query does not return, such as
`{"field": "sum(orders.order_total)", "direction": "desc"}` in a query that only counts orders.

### Population

The population is the dataset you count. Each result row is a group of its rows.

Without a `population`, SLayer takes the rows from the metrics, so a value with no data is usually left out. This
query lists only customers who have tweeted:

```json
{"dimensions": ["customers.name"], "metrics": ["count(tweets.*)"]}
```

Add `"population": "customers"` to list every customer, with 0 for those who have not. To list every value of a
dimension instead, [fill it](#list-every-value-as-a-row).

#### Joined population

`population` can also join datasets yourself, like SQL's `FROM`. References then start with an alias.

```json
{
  "population": {
    "dataset": "orders", "alias": "o",
    "joins": [{"type": "inner", "dataset": "stores", "alias": "s", "on": "o.store_id = s.id"}]
  },
  "dimensions": ["s.name"],
  "metrics": ["count(*)"]
}
```

A join has a `type` (`inner`, `left`, `right`, `full` or `cross`), a `dataset` and an optional `alias`. All types but
`cross` also take `on`, `using` or `natural: true`.

An aggregation counts each row of the aliases it reads once, however often the join repeats it. Over orders joined
to their items, `sum(o.order_total)` adds each order once. `count(*)` reads no alias, so it counts the joined rows.
To add up the joined rows themselves, list them in a [stage](saved-and-multistage-queries.md) with `distinct_dimension_values: false` and
aggregate over that stage. The response then has a `repeated_rows` warning.

A path past an alias, such as `c.orders.amount`, follows the relationships of the alias's dataset, whichever of the
two datasets declares them. A dataset that several aliases reach is read through one of them: over `customers c`
joined to `customers d`, write `c.orders.amount`, since `orders.amount` is refused.

A join can read a path from an alias instead of a dataset, with `unnest`:

```json
{"type": "cross", "unnest": "c.tags", "alias": "u", "column": "tag"}
```

- Over a list field, it gives one row per element, NULLs left out. The column is named by `column`, else the alias.
- Over a relationship path, of one hop or more, it gives the rows of the dataset the path reaches.
- Its `type` is `cross`, `inner` or `left`. `inner` and `left` take an `on`.

### Query extensions

`extensions` adds metrics or relationships to a dataset for one query. The stored dataset does not change.

```json
{
  "extensions": [
    {"dataset": "orders", "metrics": [{"name": "gross", "expression": "sum(order_total) + sum(tax_paid)"}]}
  ],
  "dimensions": ["orders.status"],
  "metrics": ["orders.gross"]
}
```

| Key | What it does |
|-----|--------------|
| `dataset` | The dataset to extend. One entry per dataset. |
| `metrics` | Metrics to add, written as on a [dataset](datasets.md#metrics). |
| `relationships` | Relationships to add, written as on a [dataset](datasets.md#relationships). |

### Names in a query

A column's name, from its `alias` or its default, works anywhere else in the same query: in other metrics, in
`filters`, in `order` and in `partition_by=`. Two columns cannot share a name. Put a name that is not a plain word
in double quotes: `"Grand Total" / count(orders.*)`.

### Response

| Field | What it holds |
|-------|---------------|
| `data` | The rows. Each row maps column names to values. |
| `columns` | The column names: dimensions, then time dimensions, then metrics, in the order you wrote them. |
| `row_count` | The number of rows. |
| `sql` | The SQL that ran. Over REST, only with `dry_run`. |
| `attributes` | Each column's label and format. |
| `population` | The population used. |
| `population_inferred` | `true` when SLayer chose the population. |
| `row_sources` | The datasets the rows came from. |
| `time_zone` | The query's time zone, or null. |
| `warnings` | Notes about how SLayer read the query. Each has a `kind`. |
| `rows`, `result_columns` | Used only by strict [Ossie Layer 3](../interfaces/ossie-layer-3.md) results. Otherwise empty. |

Column names are the same on every database. A name that is not a plain word keeps its double quotes, such as
`customers."Full Name"`. An alias comes back as you wrote it.

The warnings you are most likely to see:

| `kind` | What it tells you |
|--------|-------------------|
| `associated` | A metric could not be split by a dimension. Its rows overlap and do not add up. |
| `unrelated_dataset` | No relationship links a metric's dataset to the others, so its value repeats on every row. |
| `semi_join_pushed` | A filter on a related dataset kept the rows with at least one match. Each still counts once. |
| `repeated_rows` | A sum, count or average ran over rows that a join may have repeated. It names the join and the fix. |
| `normalization` | SLayer rewrote a loosely written part of the query. |
| `deprecated_input` | An old spelling was converted. It names the new one. |
| `read_as` | MCP ran a refused SLayer SQL statement as the one thing it can mean. It names what was written and what it was read as. The SQL API sends this as a [NOTICE](../interfaces/pg-facade.md#statements). |
| `truncated` | MCP or GraphQL returned only the first rows. It says how to get more. |
| `time_zone_undeclared` | A timestamp has no known time zone, so it was read as stored. |
| `whole_periods_non_nesting` | `whole_periods_only` was used with periods that do not fit inside each other, such as weeks and months. |
| `whole_list` | A [list field](filters.md#list-fields) was grouped or counted as a whole. |
| `absent_value` | A filter compares a field with a value missing from its sampled values. It suggests the closest one. |
| `statement_timeout_skipped` | The database did not accept SLayer's time limit, so a slow query is not stopped. It names the reason. |

## Worth knowing

- **Without metrics, you get distinct values.** Set `distinct_dimension_values` to `false` for every row.
- **Without a population, empty groups are usually left out.** Name a `population` to list them with 0.
- **Grouped results are sorted by their dimensions** unless you set `order`. `limit` keeps the first rows in that
  order, not the biggest.
- **NULLs sort last**, in both directions, unless you set `nulls`. SQL Server keeps its own order.
- **An unknown key is an error.** SLayer never ignores part of a query.

## See also

- [Datasets](datasets.md): what a query can read.
- [Expressions](expressions.md): what you can write in a metric.
- [Filters](filters.md), [Time](time.md), [Cross-dataset queries](cross-dataset-queries.md) and
  [Saved and multistage queries](saved-and-multistage-queries.md).

??? note "Sections that moved to other pages"
    - <a id="filters"></a>[Filters](filters.md#filters)
    - <a id="comparison-operators"></a>[Comparison operators](filters.md#comparison-operators)
    - <a id="boolean-logic"></a>[Boolean logic](filters.md#boolean-logic)
    - <a id="field-vs-metric-filters"></a>[Field vs metric filters](filters.md#field-vs-metric-filters)
    - <a id="scalar-functions-in-filters"></a>[Scalar functions in filters](filters.md#scalar-functions-in-filters)
    - <a id="filtering-on-computed-metrics"></a>[Filtering on computed metrics](filters.md#filtering-on-computed-metrics)
    - <a id="filters-and-auto-joins"></a>[Filters and auto-joins](filters.md#filters-and-auto-joins)
    - <a id="list-fields"></a>[List fields](filters.md#list-fields)
    - <a id="window-functions-in-filters"></a>[Window functions in filters](filters.md#window-functions-in-filters)
    - <a id="variables"></a>[Variables](filters.md#variables)
    - <a id="variables-passed-as-a-runtime-kwarg"></a>[Variables at run time](filters.md#variables-at-run-time)
    - <a id="cross-dataset-metrics"></a>[Cross-dataset metrics](cross-dataset-queries.md#cross-dataset-metrics)
    - <a id="multi-hop-dimensions"></a>[Multi-hop dimensions](cross-dataset-queries.md#multi-hop-dimensions)
    - <a id="choosing-a-root-dataset"></a>[Choosing a root dataset](cross-dataset-queries.md#choosing-a-root-dataset)
    - <a id="forcing-a-root-with-root_hint"></a>[Forcing a root with `root_hint`](cross-dataset-queries.md#forcing-a-root-with-root_hint)
    - <a id="query-lists"></a>[Query lists](saved-and-multistage-queries.md#query-lists)
    - <a id="run-a-saved-query-by-name"></a>[Run a saved query by name](saved-and-multistage-queries.md#run-a-saved-query-by-name)
    - <a id="refining-a-saved-query"></a>[Refining a saved query](saved-and-multistage-queries.md#refining-a-saved-query)
