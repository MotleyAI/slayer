# Ossie Layer 3

SLayer's own query language is a superset of [Ossie](https://github.com/apache/ossie)'s Layer 3 wide-table
queries: every Ossie query is a valid SLayer query and answers with Ossie's rows. SLayer also answers many queries
Ossie rejects (one-to-many paths, cross-dataset filters, ambiguous paths with a to-one choice), adding warnings
instead. Ossie's conformance rule (`wide_table_semantics.md` §9) requires such queries to be refused unless the
query asks for the extension explicitly, so SLayer offers a separate **strict binding** for clients that need
Ossie's exact behaviour. One exception to the superset: a query giving two entries one alias is refused under
`conformance="slayer"`, whose results are keyed by name (`DuplicateMetricNameError`); the strict binding answers it.

Select it with `conformance="ossie"` beside the query, never inside it. The default is `"slayer"`. For SLayer's
compliance across Ossie's layers, see [Ossie compliance](ossie-compliance.md). The strict binding does not follow the vendored
revision in the cases that page lists as planned.

## Selecting the binding

| Surface | How |
|---|---|
| Python engine | `engine.execute(query, conformance="ossie", result_binding="sql")` (and `execute_sync`) |
| Python client | `client.query(...)`, `query_sync`, `sql`, `sql_sync`, `explain`, `explain_sync` take `conformance` and `result_binding` |
| REST | `POST /query?conformance=ossie&result_binding=sql`; the body is the query, beside the run wrappers `variables`, `dry_run`, `explain`, `name` and `refine` |
| MCP | the `query` tool's `conformance` and `result_binding` arguments |
| CLI | `slayer query --json '<json>' --conformance ossie --result-binding sql`; with no store, `slayer compile --model <document> --dialect <type> --json '<json>' --conformance ossie` ([Compile offline](compile.md)) |

`result_binding` picks how the result names its columns ([Results](#results)): `json` (the default) or `sql`. It is
refused under `conformance="slayer"`, and any other value of either argument is refused before the query is read.
The value `ossie` names no Ossie version: it tracks the newest Layer 3 version SLayer supports. Its earlier spelling
`ossie-l3` is still read as `ossie`, with a deprecation warning.

## The query

A strict query has only Ossie's three parts, each optional:

```json
{
  "dimensions": ["customers.region"],
  "metrics": [
    {"metric": "orders.total_revenue", "alias": "revenue"},
    "returns.total_returns"
  ],
  "filters": ["customers.region <> 'NORTH'"]
}
```

- `dimensions`: reference strings, or `{"field": ..., "alias": ...}` objects;
- `metrics`: reference strings, or `{"metric": ..., "alias": ...}` objects;
- `filters`: a list of expression strings, at most one of which SLayer answers (two or more are deferred,
  `E_DEFERRED_MULTIPLE_FILTERS`); an empty list is no filter.

A reference is `dataset.field`, `dataset.metric` or a model-scoped metric's bare name. An alias is one identifier,
regular (`revenue`) or double-quoted (`"order amount"`). Every SLayer-only part (`population`, `time_dimensions`,
`order`, `limit`, `offset`, `extensions`, `variables`, …), `filter`, a `null`, a list of queries, a `filters` that
is not a list of strings, an entry with another property, and an expression in an entry's place are malformed
(`E_INVALID_QUERY`). Every entry of `filters` is judged before they are counted.

A saved query run by name is judged on its one stored stage after any `refine`, its stored conditions counting as the
entries of `filters`; its stored name and an inferred population are ignored, and any other stored part (an explicit
population included) is malformed. It answers as the same query submitted inline. The run's `variables` are bound into
the filter before it is judged.

## The filter

The filter, the one entry of `filters`, is an `OSSIE_SQL_2026` expression over the fields of one dataset. Admitted: comparisons, `BETWEEN`,
`IN (…)`, `LIKE` / `ILIKE`, `IS [NOT] NULL`, `IS [NOT] DISTINCT FROM`, `CASE WHEN`, arithmetic, `CAST`, ISO-8601
date, time and timestamp literals, and the Ossie scalar functions SLayer implements with Ossie's meaning, each at an
argument count Ossie defines (`LOG(base, x)` is admitted; `LOG(x)`, `ROUND(x)`, `TRUNC(x)`, `SUBSTRING(s, start)` and
a regex function's flags argument are malformed). SLayer-only syntax
is malformed: `~`, `->>`, `::`, `**`, list functions and list fields, `IN '…'`, `INTERVAL` literals, transforms,
deprecated spellings, unbound `{variables}` and period or relative time strings such as `'2025-Q1'` or
`'last month'`. An Ossie function SLayer does not implement yet is malformed too, as a property the engine does not
support (§3.5): `PERCENTILE_DISC` and `APPROX_PERCENTILE`, an aggregate with an argument besides its
value (`SUM(x, 1)`), and a call with an argument count SLayer does not take (`ABS(x, 1)`). A filter with no field references (`FALSE`) applies in every branch.

## Errors

A refusal is an `OssieQueryError` (a `SlayerError`) whose `code` is the first of Ossie's §8 codes that applies:

| # | Code | When |
|---|---|---|
| 1 | `E_INVALID_QUERY` | malformed, or a part or property SLayer does not support |
| 2 | `E_DEFERRED_MULTIPLE_FILTERS` | `filters` has two or more entries |
| 3 | `E_EMPTY_AGGREGATION_QUERY` | neither dimensions nor metrics |
| 4 | `E_NAME_NOT_FOUND` | a reference resolves to nothing |
| 5 | `E_METRIC_IN_DIMENSIONS` | a dimension names a metric |
| 6 | `E_FIELD_IN_METRICS` | a metric entry names a field |
| 7 | `E_AGGREGATE_IN_WHERE` | the filter has an aggregate or a metric reference |
| 8 | `E_WINDOW_IN_WHERE` | the filter has a window function |
| 9 | `E_CROSS_DATASET_FILTER` | the filter reads fields of several datasets |
| 10 | `E_UNAGGREGATED_FINER_GRAIN_REFERENCE` | a model-scoped metric reads a field outside every aggregate |
| 11 | `E_DEFERRED_WINDOWED_METRIC` | a model-scoped metric has a window function |
| 12 | `E_AMBIGUOUS_MEASURE_GRAIN` | a model-scoped metric's aggregate reads several datasets or none |
| 13 | `E_NO_PATH` | no metric reaches a dimension's dataset |
| 14 | `E_PARTIAL_DIMENSION_REACHABILITY` | some but not all metrics reach a dimension's dataset |
| 15 | `E_NO_ANCHOR` | a query without metrics has no anchor |
| 16 | `E_UNSUPPORTED_FILTER_PATH` | a metric, or the anchor, does not reach the filter's dataset |
| 17 | `E_AMBIGUOUS_PATH` | two paths lead where the lowering joins, or several datasets qualify as the anchor |
| 18 | `E_UNSUPPORTED_QUERY` | SLayer cannot evaluate the admitted query (below) |

`E_NAME_COLLISION` is no row of this table: it is the JSON result binding's error ([Results](#results)), raised only
for a query that raises none of these codes.

Of these codes, a window function is refused in the filter (8) and in a model-scoped metric (11). An admitted query
whose evaluation raises a query type error, such as a dataset-scoped windowed metric the database cannot window
(`WindowFunctionError`, [database support](../database-support.md#window-functions)), is declined with
`E_UNSUPPORTED_QUERY`, naming that error and carrying it as the cause; under `conformance="slayer"` the same query raises
the native error. Any other error after admission, such as a connection failure, propagates unchanged.

Paths follow Ossie steps, each to-one in its direction of travel. A relationship steps from its declaring dataset (a
document relationship's `from`) to its target when it is many-to-one or one-to-one, and back when it is one-to-many or
one-to-one; an unset cardinality steps towards each side whose relationship keys are a key of it. Many-to-many
relationships and a dataset's relationships to itself give no step.

The error names what fails to reach what, also as its `dimension`, `filter`, `metric` and `anchor` attributes:

```text
OssieQueryError: E_PARTIAL_DIMENSION_REACHABILITY: not every metric reaches 'customers', the dataset of the dimension 'customers.region': 'tickets.ticket_count' has no path of to-one relationship steps to it
```

REST answers a refusal with status 400 and `{"detail": {"code", "message", "dimension", "filter", "metric",
"anchor", …}}`; the remote client raises it again as `OssieQueryError`. MCP and the CLI print its text.

## Results

An admitted query returns Ossie's rows (§5), answered by SLayer's own evaluation of the same query, with one column
per entry, dimensions first, then metrics, each in query order. The result binding names the columns.

**The JSON result binding** (`result_binding="json"`, the default) names a column by its alias without quotes, else
its whole reference in the model's spelling, and keys the rows by those names. Upstream's `a27_json_same_metric_name`:

```json
{"dimensions": ["customers.region"], "metrics": ["orders.total_amount", "returns.total_amount"]}
```

returns the columns `customers.region`, `orders.total_amount` and `returns.total_amount`. Names equal as strings or
after Ossie's identifier normalization (a regular identifier upper-cased, a quoted one exact) raise
`E_NAME_COLLISION`: `foo` and `"FOO"`, `foo` and `"foo"`, or one reference listed twice.

**The SQL result binding** (`result_binding="sql"`) names a column by its alias without quotes, else the declared name
of the field or metric it reads; names may repeat, and the rows are positional. Upstream's `a25_duplicate_output_names`:

```json
{"dimensions": ["customers.customer_id", "orders.customer_id"],
 "metrics": [{"metric": "orders.total_revenue", "alias": "customer_id"}]}
```

returns three columns named `customer_id`. Such a result carries its rows in `rows`, each a list in column order, and
no rows keyed by name (`data` is empty).

Under either binding the result's `result_columns` list each column's `name`, `expression` (its reference in the
model's spelling), `sql_name`, `label` and `format`, in column order; tables printed by MCP and the CLI format each
column by its own entry. Under `conformance="slayer"` the result keys stay SLayer's (`customers.region`).

`explain` and dry runs judge the query first, a decline and a name collision included, then show the admitted query's
lowering.
