# Queries

A query says what you want back: metrics, the dimensions to group them by, and optional filters, ordering and
limits. SLayer works out the joins and writes the SQL. A query is a JSON object, and it is the same object whether
you send it through MCP, the REST API, the CLI or Python.

```json
{
  "population": "orders",
  "dimensions": ["orders.status"],
  "metrics": ["count(orders.*)"]
}
```

This returns one row per status, for example:

| orders.status | orders._count |
|---------------|---------------|
| cancelled | 8300 |
| completed | 247716 |
| refunded | 19149 |

A reference to a field or metric names its dataset first (`orders.status`). It can follow relationships into other
datasets (`customers.name`, `stores.regions.name`), and SLayer adds the joins.

## Examples

Every example runs on the bundled demo (`slayer datasources create demo --ingest`).

### Revenue by month

```json
{
  "population": "orders",
  "metrics": ["sum(orders.order_total)"],
  "time_dimensions": [
    {"field": "orders.ordered_at", "granularity": "month", "date_range": "last 6 months"}
  ]
}
```

### Top 5 customers by revenue

```json
{
  "population": "orders",
  "dimensions": ["customers.name"],
  "metrics": [{"metric": "sum(orders.order_total)", "alias": "revenue"}],
  "order": [{"field": "revenue", "direction": "desc"}],
  "limit": 5
}
```

### Filter rows

Conditions in a list must all hold. See [Filters](filters.md#filters) for operators, `or` and variables.

```json
{
  "population": "orders",
  "dimensions": ["stores.name"],
  "metrics": ["count(orders.*)"],
  "filters": ["orders.status = 'completed'", "orders.order_total > 20"]
}
```

### Name a metric and build on it

An `alias` names a metric. Other metrics, filters and `order` can then use that name. `change` is one of the
[transforms](expressions.md); it compares each month with the one before.

```json
{
  "population": "orders",
  "metrics": [
    {"metric": "sum(orders.order_total)", "alias": "revenue"},
    {"metric": "revenue / count(orders.*)", "alias": "avg_order"},
    {"metric": "change(revenue)", "alias": "change"}
  ],
  "time_dimensions": [{"field": "orders.ordered_at", "granularity": "month"}]
}
```

### Group by a computed value

<a id="expression-dimensions"></a>A dimension can be an expression over a dataset's fields. Give it an `alias` to name the result column.

```json
{
  "population": "orders",
  "dimensions": [
    {"field": "CASE WHEN orders.order_total > 20 THEN 'large' ELSE 'small' END", "alias": "size"}
  ],
  "metrics": ["count(orders.*)"]
}
```

<a id="grouping-by-an-expression-over-an-aggregate"></a>The expression can also read an aggregate, as long as the
aggregate says what it is computed over with
[`partition_by=`](expressions.md#aggregate-at-a-coarser-grain-partition_by). For example,
`CASE WHEN sum(orders.order_total, partition_by=orders.customer_id) > 1000 THEN 'big spender' ELSE 'other' END`
groups orders by how much their customer has spent in total.

### List raw rows

<a id="raw-rows-distinct_dimension_values"></a>A query without metrics returns each distinct combination of its dimensions. Set
`distinct_dimension_values` to `false` to get one row per source row instead.

```json
{
  "population": "orders",
  "dimensions": ["orders.id", "orders.status", "orders.order_total"],
  "filters": "orders.order_total > 100",
  "order": [{"field": "orders.order_total", "direction": "desc"}],
  "limit": 3,
  "distinct_dimension_values": false
}
```

## Reference

### Query fields

Every field is optional.

| Field | Type | What it does |
|-------|------|--------------|
| `population` | string or object | The dataset whose rows the result lists. See [Population](#population). |
| `dimensions` | list | What to group by. See [Dimensions](#dimensions). |
| `time_dimensions` | list | Time fields to group by, bucketed to a granularity. See [Time dimensions](#time-dimensions). |
| `metrics` | list | The values to compute. See [Metrics](#metrics). |
| `filters` | string or list of strings | A condition, or a list of conditions that must all hold. See [Filters](filters.md#filters). |
| `order` | list | Sort keys. See [Order](#order). |
| `limit` | int | Maximum number of rows to return. |
| `offset` | int | Number of rows to skip. |
| `variables` | object | Values for `{placeholder}`s in filters. See [Variables](filters.md#variables). |
| `distinct_dimension_values` | bool | `false` lists raw rows instead of distinct dimension combinations. Default `true`. |
| `main_time_dimension` | string | The time dimension that transforms such as `change` follow, when the query has several. |
| `whole_periods_only` | bool | Leave out the current, incomplete time bucket. See [Time](time.md#whole_periods_only). |
| `time_zone` | string | IANA zone to bucket, filter and return timestamps in. See [Time zones](time.md#time-zones). |
| `to_many_handling` | string | What to do when a metric cannot be split by one of the dimensions: `associate` (default) or `error`. See [Cross-dataset metrics](cross-dataset-queries.md#cross-dataset-metrics). |
| `extensions` | list | Metrics and relationships added for this query only. See [Query extensions](#query-extensions). |
| `ontology` | string | A stored [ontology](ontologies.md) whose concepts the references name, instead of datasets. |
| `name` | string | Names this query as a stage that later queries in a [query list](saved-and-multistage-queries.md#query-lists) read from. |

A saved query also carries `version` and `population_inferred`. SLayer writes both.

### Dimensions

A dimension is a string, or an object when it needs a name or a label.

| Key | What it does |
|-----|--------------|
| `field` | A field reference (`orders.status`, `stores.regions.name`) or an expression over fields. |
| `alias` | The result column's name. Defaults to the reference itself. |
| `label` | A display name, returned in the response's `attributes`. |

### Metrics

A metric is a string, or an object when it needs a name. The string is an aggregation (`sum(orders.order_total)`),
a saved metric (`orders.total_revenue`), or arithmetic and transforms over them. See [Expressions](expressions.md).

| Key | What it does |
|-----|--------------|
| `metric` | The expression, or a saved metric's reference. |
| `alias` | The result column's name. Without one, an aggregation is named after its field and function (`orders.order_total_sum`). |
| `label` | A display name, returned in the response's `attributes`. |
| `datatype` | Casts the result column to this type. |
| `description`, `meta` | A description, and arbitrary JSON metadata for your own bookkeeping. |

### Time dimensions

<a id="timedimension"></a>A time dimension groups by a date or timestamp field, cut to a granularity.

| Key | What it does |
|-----|--------------|
| `field` | A date or timestamp field, or an expression that returns one. |
| `granularity` | `second`, `minute`, `hour`, `day`, `week` (starts Monday), `week_sunday`, `month`, `quarter`, `year`, or a [custom granularity](time.md#custom-granularities). |
| `date_range` | The period to return: one period (`"2025-Q1"`, `"last month"`) or a `[from, to]` pair such as `["2025-01-01", "2025-03-31"]`. Either end can be `null`. See [Time](time.md#date_range). |
| `alias` | The result column's name. |
| `label` | A display name, returned in the response's `attributes`. |

The string `"date_trunc('month', orders.ordered_at)"` is shorthand for a time dimension at that granularity.

### Order

| Key | What it does |
|-----|--------------|
| `field` | A result column, a field reference, or a metric expression. |
| `direction` | `asc` (default) or `desc`. |
| `nulls` | `first` or `last`. Default: last (on SQL Server, the database's own placement). |

<a id="ordering-by-something-you-dont-project"></a>You can order by a metric the query does not return, for
example `{"field": "sum(orders.order_total)", "direction": "desc"}` in a query that only counts orders.

### Population

The population is the dataset whose rows the result is about. Metrics never add or remove rows from it.

Without a `population`, the rows come from the metrics: a dimension value appears only when some metric has data for
it. This query returns only the customers who have tweeted:

<!-- doc-check: not-a-query -->
```json
{"dimensions": ["customers.name"], "metrics": ["count(tweets.*)"]}
```

Add `"population": "customers"` and it returns every customer name, with a count of 0 for those who have not.

The response reports the population it used. A query whose population cannot be worked out fails and names the
candidates; name a `population` to fix it.

#### Joined population

`population` can also join datasets explicitly, the way SQL's `FROM` does. Each join has a `type` (`inner`, `left`,
`right`, `full` or `cross`) and a `dataset` with an optional `alias`. Every type except `cross` also takes an `on`
condition, a `using` list or `natural: true`. References then start with an alias.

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

### Query extensions

`extensions` adds metrics or relationships to a dataset for one query, without changing the stored dataset.

```json
{
  "population": "orders",
  "extensions": [
    {"dataset": "orders", "metrics": [{"name": "gross", "expression": "sum(order_total) + sum(tax_paid)"}]}
  ],
  "dimensions": ["orders.status"],
  "metrics": ["orders.gross"]
}
```

| Key | What it does |
|-----|--------------|
| `dataset` | The dataset or stage to extend. Required; one entry per dataset. |
| `metrics` | Metrics to add, written as in a [dataset](datasets.md#metrics-named-expressions). |
| `relationships` | Relationships to add, written as in a [dataset](datasets.md#relationships). |

### Names in a query

An entry's `alias`, or its default result name, can be used anywhere else in the same query: in other metrics,
`filters`, `order` and `partition_by=`. Two entries cannot share an alias.

### Response

| Field | Type | What it holds |
|-------|------|---------------|
| `data` | list of objects | The rows, keyed by column name. |
| `columns` | list of strings | Column names in the order you declared them: dimensions, time dimensions, then metrics. |
| `row_count` | int | Number of rows. |
| `sql` | string | The SQL that ran. |
| `attributes` | object | Label and format for each column, under `dimensions` and `metrics`. |
| `population` | string or null | The population used. |
| `population_inferred` | bool | Whether SLayer worked the population out itself. |
| `row_sources` | list of strings | The datasets whose rows supplied the result. |
| `time_zone` | string or null | The query's time zone. |
| `warnings` | list of objects | Advisories about how the query was read. Each has a `kind`. |

The warnings a query most often returns:

| `kind` | What it tells you |
|--------|-------------------|
| `normalization` | The query was written loosely and SLayer read it in its standard form. |
| `deprecated_input` | An old spelling was converted. It names the new one and the release that drops the old. |
| `associated` | A metric could not be split by one of the dimensions, so its cells overlap and do not add up. |
| `unrelated_dataset` | A metric reads a dataset that no relationship connects to the population, so its value repeats on every row. |
| `semi_join_pushed` | A filter on another dataset was applied as an existence test. Informational. |
| `truncated` | MCP or GraphQL cut the rows to a cap. It says how to get more. |
| `statement_timeout_skipped` | The query ran without its statement timeout. |
| `time_zone_undeclared` | A timestamp has no declared source zone, so it was read as stored. |
| `whole_periods_non_nesting` | `whole_periods_only` was used with granularities that do not fit inside each other, such as `week` and `month`. |
| `whole_list` | A [list field](filters.md#list-fields) was grouped or counted as a whole set. |

A response can carry other kinds. Each one names what it is about.

Column names are the same on every database: a reference's dotted path (`orders._count`), or the alias you gave.

## Worth knowing

- **Dimensions without metrics are deduplicated.** You get distinct combinations, not one row per source row. See
  [List raw rows](#list-raw-rows).
- **Rows come from the metrics unless you name a population.** A value with no data is left out. See
  [Population](#population).
- **A grouped query is sorted even without `order`:** by its dimensions, ascending. `limit` then keeps the first
  rows in that order, not the largest values. Raw-row queries are not sorted unless you ask.
- **NULLs sort last** in both directions, whatever the database's own default. SQL Server is the exception unless
  you set `nulls`.
- **A key the query does not know is an error**, not ignored.

## Related topics

- <a id="filters"></a>[Filters](filters.md#filters)
- <a id="comparison-operators"></a>[Comparison Operators](filters.md#comparison-operators)
- <a id="boolean-logic"></a>[Boolean Logic](filters.md#boolean-logic)
- <a id="field-vs-metric-filters"></a>[Field vs metric filters](filters.md#field-vs-metric-filters)
- <a id="scalar-functions-in-filters"></a>[Scalar Functions in Filters](filters.md#scalar-functions-in-filters)
- <a id="filtering-on-computed-metrics"></a>[Filtering on Computed Metrics](filters.md#filtering-on-computed-metrics)
- <a id="filters-and-auto-joins"></a>[Filters and Auto-Joins](filters.md#filters-and-auto-joins)
- <a id="list-fields"></a>[List fields](filters.md#list-fields)
- <a id="window-functions-in-filters"></a>[Window functions in filters](filters.md#window-functions-in-filters)
- <a id="variables"></a>[Variables](filters.md#variables)
- <a id="variables-passed-as-a-runtime-kwarg"></a>[Variables passed as a runtime kwarg](filters.md#variables-passed-as-a-runtime-kwarg)
- <a id="cross-dataset-metrics"></a>[Cross-dataset metrics](cross-dataset-queries.md#cross-dataset-metrics)
- <a id="multi-hop-dimensions"></a>[Multi-hop dimensions](cross-dataset-queries.md#multi-hop-dimensions)
- <a id="choosing-a-root-dataset"></a>[Choosing a root dataset](cross-dataset-queries.md#choosing-a-root-dataset)
- <a id="forcing-a-root-with-root_hint"></a>[Forcing a root with `root_hint`](cross-dataset-queries.md#forcing-a-root-with-root_hint)
- <a id="query-lists"></a>[Query lists](saved-and-multistage-queries.md#query-lists)
- <a id="run-a-saved-query-by-name"></a>[Run a saved query by name](saved-and-multistage-queries.md#run-a-saved-query-by-name)
- <a id="refining-a-saved-query"></a>[Refining a saved query](saved-and-multistage-queries.md#refining-a-saved-query)
