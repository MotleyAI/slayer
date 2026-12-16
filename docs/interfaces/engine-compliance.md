# Engine compliance: measure-relation sources

Ossie lets a dataset-scoped metric evaluate a measure of its dataset's `source` with `AGG(source.measure)`, but only
when the source is a *measure relation*. The Ossie specification ("Measure Relation as a `source`") sets four
conditions for that:

1. **One row per key.** The relation has a key, and each key identifies exactly one row.
2. **Measures evaluate in context.** `AGG(m)` evaluates measure `m` over the rows of the query's group, with the
   query's filters.
3. **No other read.** A measure is read only through `AGG`, never as a plain column.
4. **Joinable without duplication.** The relation joins to other tables, and a join that repeats its rows never
   counts a row twice.

Rule 9 of Ossie's Metric Scoping requires a consumer to reject `AGG` on a column that is not a measure, and never to
replace `AGG` with an ordinary aggregate. So SLayer evaluates `AGG(source.measure)` only where all four conditions
hold. Everywhere else such a metric loads with a warning, and every query reading it fails with a typed error naming
the engine or the unsupported source form.

This page records what each engine's measure-carrying object does, as SLayer's probes found it in December 2026.

| Engine | Object with measures | Evaluator | Verdict |
|---|---|---|---|
| BigQuery | graph measures through `GRAPH_EXPAND('<graph>')` | `AGG(m)` | **evaluated** |
| Snowflake (10.44.101) | semantic views | `AGG(m)` | refused: fails conditions 1 and 4 |
| DuckDB 1.5.2 | third-party `yardstick` extension | `AGGREGATE(m)` | refused: fails condition 4 |
| Spark (4.2.1, 4.3.0) | metric views | `MEASURE(m)` | refused: fails conditions 2 and 4 |
| Oracle (26ai Free 23.26.4) | analytic views | `AV_AGGREGATE` | refused: fails condition 4 |
| Databricks | Unity Catalog metric views | `MEASURE(m)` | refused: fails condition 4 (from its documentation) |

## BigQuery: `GRAPH_EXPAND`

A dataset whose source is exactly

```sql
SELECT * FROM GRAPH_EXPAND('<graph>'[, start_node => '<label>'][, flatten_results => TRUE])
```

on a BigQuery datasource evaluates `AGG(source.m)` metrics. SLayer reads which columns are measures, and every
column's type, from `BQ.SHOW_GRAPH_EXPAND_SCHEMA`. It reads them once per graph, start node and flatten mode, and
reuses them for as long as it reuses live column types.

Every Ossie condition holds:

- **Conditions 1–3.** A measure keeps one value per graph `KEY` and evaluates under the query's grouping and filters.
  BigQuery refuses a measure read outside `AGG`.
- **Condition 4.** `AGG(m)` counts each measure key once under inner, left, full, cross and self joins. In the probe,
  a region fanned out to two team members gave EU 80 against a naive 160, and an inner-join grand total gave 220
  against 300. A measure also survives CTEs, a `SELECT *` derived table, projections and filtered subqueries.

BigQuery refuses, and SLayer therefore never emits over a measure:

- `AGG(DISTINCT …)` and `AGG(…) OVER`;
- `ROLLUP`, `CUBE` and `GROUPING SETS`;
- a measure passing through an aggregation or `UNION ALL`;
- a top-level `SELECT *` returning a measure.

Any other form of source over `GRAPH_EXPAND` is refused, and the refusal names its deviation: a projection, a
`WHERE`, a CTE, an alias, a set operator, another argument, or `flatten_results => FALSE`. Express those as dataset
fields and filters instead.

Caveats:

- BigQuery does not enforce `KEY` uniqueness. A graph whose key repeats breaks condition 1, and SLayer does not check
  it.
- Measures need an on-demand or Enterprise edition reservation.
- Changes to a graph don't invalidate BigQuery's cached results for queries calling `GRAPH_EXPAND`, so SLayer runs
  every statement reading `GRAPH_EXPAND` with cached-result retrieval disabled.

## Snowflake: semantic views

Snowflake refuses any join in a semantic view's query block (error 010275), as well as windows and `ROLLUP`, so
condition 4 fails. A view over several tables also fails condition 1: grouping one metric gave the groups ENT, GOV
and SMB, another gave ENT and SMB, and `region × customer_count` summed to 7 against 4.

## DuckDB: `yardstick`

`yardstick` is a third-party extension. An inner-join grand total gave 360 where 220 is correct, so condition 4 fails.
Grouping by a joined column raised a binder error, and `SUM(measure)` silently returned NULL instead of being refused.

## Spark: metric views

Every join of a metric view failed with an `INTERNAL_ERROR` or a resolution error, and a measure could not pass
through a subquery. `MEASURE(m) FILTER (…)` silently ignored the filter, which breaks condition 2.

## Oracle: analytic views

With `FACT ROWS` and `AV_AGGREGATE`, Oracle refuses every join (ORA-18388). The hierarchical form duplicates under
joins without any error, giving 300 against 220.

## Databricks: metric views

Databricks documents that metric views "cannot be directly joined with other tables at query time", which fails
condition 4. Databricks is Tier 2, so this verdict comes from its documentation, not a live probe.
