# Ossie Layer 3

[Ossie](https://github.com/apache/ossie) is an open standard for semantic models. Its Layer 3 defines a simple query:
dimensions, metrics and one filter. Ossie fixes the rows such a query returns and the errors it raises.

SLayer answers Layer 3 queries through every interface, with Ossie's rows. By default it also answers many queries
that Ossie refuses. When your agent or tool needs Ossie's exact behaviour, run the query in strict mode, the
`ossie` conformance. It gets Ossie's rows, or Ossie's error code.

!!! example "What it looks like"

    Your agent sends this query through the MCP `query` tool, with `conformance` set to `ossie`:

    ```json
    {
      "dimensions": ["stores.name"],
      "metrics": [{"metric": "orders.total_revenue", "alias": "revenue"}],
      "filters": ["orders.status = 'completed'"]
    }
    ```

    | stores.name | revenue |
    |-------------|---------|
    | Brooklyn | 1309624.07 |
    | Chicago | 134984.22 |
    | Philadelphia | 1171292.62 |
    | San Francisco | 109532.81 |

## What strict mode changes

The `ossie` conformance is strict mode. Next to the default, it changes five things:

- **Only Ossie's parts.** A query has `dimensions`, `metrics` and `filters`, and nothing else.
- **One filter.** `filters` holds at most one condition, and it reads fields of one dataset.
- **Only to-one paths.** Every metric must reach each dimension's dataset through to-one relationships.
- **Ossie's error codes.** A refused query gets one code, such as `E_NO_PATH`.
- **Ossie's column names.** The [result binding](#results) names the columns: `json` or `sql`.

## Examples

Every example runs on the bundled demo (`slayer datasources create demo --ingest`).

### A query that only the default answers

Customers per order status follows a one-to-many path. The default answers it with a warning. Strict mode refuses it.

```json
{"dimensions": ["orders.status"], "metrics": ["customers.customer_count"]}
```

```text
OssieQueryError: E_NO_PATH: no metric reaches 'orders', the dataset of the dimension 'orders.status':
'customers.customer_count' has no path of to-one relationship steps to it
```

### One filter, one dataset

A filter over two datasets gets `E_CROSS_DATASET_FILTER`. Two filters get `E_DEFERRED_MULTIPLE_FILTERS`.

```json
{
  "dimensions": ["stores.name"],
  "metrics": ["orders.total_revenue"],
  "filters": ["orders.status = 'completed' AND stores.name <> 'Chicago'"]
}
```

```text
OssieQueryError: E_CROSS_DATASET_FILTER: the filter "orders.status = 'completed' AND stores.name <> 'Chicago'"
reads fields of orders, stores; a filter reads one dataset
```

### Columns with the same name

With `result_binding` set to `sql`, a column takes its field's own name, so names can repeat. Rows come back as lists.

```json
{"dimensions": ["stores.name", "customers.name"], "metrics": ["orders.order_count"]}
```

```text
{"columns": ["name", "name", "order_count"],
 "rows": [["Brooklyn", "Abigail Wolf", 193], ["Brooklyn", "Adam Reynolds", 104], …]}
```

## Run in strict mode

Strict mode is an option next to the query, never a key inside it. The default is `slayer`.

| Interface | How |
|-----------|-----|
| MCP | The `query` tool's `conformance` and `result_binding` arguments. |
| REST | `POST /query?conformance=ossie&result_binding=sql`. See [REST API](../reference/rest-api.md). |
| CLI | `slayer query --json '<json>' --conformance ossie --result-binding sql` |
| CLI, no store | `uvx --from motley-slayer slayer compile --model <document> --dialect <type> --json '<json>' --conformance ossie` prints the SQL. See [Compile offline](compile.md). |
| Python | The `conformance` and `result_binding` arguments. See [Python client](../reference/python-client.md). |

In REST, the request body is the query. The body may also hold the run options `variables`, `dry_run`, `explain`,
`name` and `refine`.

## Reference

### Options

| Option | Values | What it does |
|--------|--------|--------------|
| `conformance` | `slayer` (default), `ossie` | `ossie` turns on strict mode. |
| `result_binding` | `json` (default), `sql` | How strict mode names the columns. Refused without `ossie`. |

Any other value is refused before SLayer reads the query. `ossie` names no Ossie version: it follows the newest
Layer 3 version SLayer supports. The same value runs a [SLayer SQL](slayer-sql.md) statement under Ossie Layer 2.

### The query

| Part | What it holds |
|------|---------------|
| `dimensions` | Names as strings, or `{"field": ..., "alias": ...}` objects. |
| `metrics` | Names as strings, or `{"metric": ..., "alias": ...}` objects. |
| `filters` | A list of at most one condition. An empty list means no filter. |

Every part is optional, but a query needs a dimension or a metric. A name is `dataset.field`, `dataset.metric` or the
bare name of a [model-scoped metric](../concepts/semantic-models.md#model-scoped-metrics). An alias is one
identifier, plain (`revenue`) or in double quotes (`"Order Count"`).

Every name must be in the same [semantic model](../concepts/semantic-models.md).

Anything else is refused with `E_INVALID_QUERY`. That includes SLayer's own keys such as `population`,
`time_dimensions`, `order`, `limit` and `variables`, an expression in place of a name, and a list of queries.

### The filter

The filter is an Ossie SQL expression (`OSSIE_SQL_2026`) over the fields of one dataset.

| Allowed | Refused with `E_INVALID_QUERY` |
|---------|--------------------------------|
| Comparisons, `BETWEEN`, `IN (…)`, `LIKE`, `ILIKE` | SLayer-only operators: `~`, `->>`, `::`, `**`, `IN '…'` |
| `IS [NOT] NULL`, `IS [NOT] DISTINCT FROM` | List functions and list fields |
| `CASE WHEN`, arithmetic, `CAST` | `INTERVAL` literals and transforms |
| ISO-8601 date, time and timestamp literals | Periods and relative dates, such as `'2025-Q1'` or `'last month'` |
| Ossie scalar functions that SLayer implements, at Ossie's argument counts | `{variables}` with no value |
| `LOG(base, x)` | `LOG(x)`, `ROUND(x)`, `TRUNC(x)`, `SUBSTRING(s, start)`, a regex function's flags |
| | `PERCENTILE_DISC`, `APPROX_PERCENTILE`, `SUM(x, 1)`, `ABS(x, 1)` |

An aggregate or a metric in the filter gets `E_AGGREGATE_IN_WHERE`. A window function gets `E_WINDOW_IN_WHERE`.

### Paths

A path is a chain of to-one steps between datasets. Each relationship gives these steps:

| Relationship | Steps |
|--------------|-------|
| `many_to_one` | From its dataset to the other. |
| `one_to_many` | From the other dataset back to its own. |
| `one_to_one` | Both ways. |
| No `cardinality` | Toward each side whose join keys are a key of that side. |
| `many_to_many`, or a dataset to itself | None. |

### Errors

A refused query gets the first code in this table that applies.

| # | Code | When |
|---|------|------|
| 1 | `E_INVALID_QUERY` | The query is malformed, or has a part or property SLayer does not support. |
| 2 | `E_DEFERRED_MULTIPLE_FILTERS` | `filters` has two or more entries. |
| 3 | `E_EMPTY_AGGREGATION_QUERY` | The query has no dimensions and no metrics. |
| 4 | `E_NAME_NOT_FOUND` | A name matches nothing. |
| 5 | `E_METRIC_IN_DIMENSIONS` | A dimension names a metric. |
| 6 | `E_FIELD_IN_METRICS` | A metric names a field. |
| 7 | `E_AGGREGATE_IN_WHERE` | The filter has an aggregate or a metric. |
| 8 | `E_WINDOW_IN_WHERE` | The filter has a window function. |
| 9 | `E_CROSS_DATASET_FILTER` | The filter reads fields of several datasets. |
| 10 | `E_UNAGGREGATED_FINER_GRAIN_REFERENCE` | A model-scoped metric reads a field outside every aggregate. |
| 11 | `E_DEFERRED_WINDOWED_METRIC` | A model-scoped metric has a window function. |
| 12 | `E_AMBIGUOUS_MEASURE_GRAIN` | A model-scoped metric's aggregate reads several datasets, or none. |
| 13 | `E_NO_PATH` | No metric reaches a dimension's dataset. |
| 14 | `E_PARTIAL_DIMENSION_REACHABILITY` | Some metrics reach a dimension's dataset, but not all. |
| 15 | `E_NO_ANCHOR` | A query without metrics has no dataset to start from. |
| 16 | `E_UNSUPPORTED_FILTER_PATH` | A metric, or the starting dataset, does not reach the filter's dataset. |
| 17 | `E_AMBIGUOUS_PATH` | Two paths lead to the same dataset, or several datasets could be the start. |
| 18 | `E_UNSUPPORTED_QUERY` | SLayer cannot run an accepted query, such as a window the database cannot run. |

The `json` result binding adds one more: `E_NAME_COLLISION`, when two columns get the same name. You get it only when
no code above applies.

The error names what fails to reach what. REST answers with status 400 and
`{"detail": {"code", "message", "dimension", "filter", "metric", "anchor", ...}}`. MCP and the CLI print the message.
Errors after a query is accepted, such as a lost connection, come back as usual.

### Results

A result has one column per entry: dimensions first, then metrics, each in query order.

| Result binding | Column name | Rows |
|----------------|-------------|------|
| `json` (default) | The alias, else the whole name, such as `orders.total_amount`. | In `data`, keyed by column name. |
| `sql` | The alias, else the field's or metric's own name, such as `total_amount`. | In `rows`, as lists in column order. `data` is empty. |

Under `json`, two names that match as written, or after Ossie's rules, get `E_NAME_COLLISION`. Ossie upper-cases a
plain name and keeps a quoted one as it is, so `foo` and `"FOO"` collide.

Both bindings also return `result_columns`, one entry per column:

| Key | What it holds |
|-----|---------------|
| `name` | The column name. |
| `expression` | The name the column reads, as the model spells it. |
| `sql_name` | The column's SQL name. |
| `label` | A display name. |
| `format` | How to show the value. |

## Worth knowing

- **The default answers every Ossie query with Ossie's rows**, with one exception. Two entries with one alias are
  refused by default and answered in strict mode.
- **`explain` and dry runs check the query first.** A refused query shows its error, not SQL.
- **A saved query run by name is checked like the same query sent inline.** Its saved filters count as entries of
  `filters`. Its `variables` fill the filter first.
- **Strict mode does not yet match Ossie** in the cases that [Ossie compliance](ossie-compliance.md) marks `planned`.

## See also

- [Ossie compliance](ossie-compliance.md): which parts of Ossie SLayer passes, on which databases.
- [Queries](../concepts/queries.md): SLayer's own query, which can do more.
- [Semantic models](../concepts/semantic-models.md): the Ossie documents that datasets and metrics live in.
