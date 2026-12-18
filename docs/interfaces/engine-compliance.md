# Engine compliance: measure-relation sources

Some databases have their own objects that carry measures, such as BigQuery graphs or Snowflake semantic views. An
Ossie dataset can use such an object as its source, and read a measure with `AGG(source.measure)`. This page reports
on which databases such a model works in SLayer.

If you move such a model into SLayer, it works only on BigQuery, through `GRAPH_EXPAND`. There, a metric that reads
`AGG(source.m)` returns the measure's values. On every other database, the dataset loads with a warning, and a query
that reads such a metric fails with an error naming the database.

| Engine | Object with measures | Evaluator | Verdict |
|---|---|---|---|
| BigQuery | graph measures through `GRAPH_EXPAND('<graph>')` | `AGG(m)` | **evaluated** |
| Snowflake (10.44.101) | semantic views | `AGG(m)` | refused: fails conditions 1 and 4 |
| DuckDB 1.5.2 | third-party `yardstick` extension | `AGGREGATE(m)` | refused: fails condition 4 |
| Spark (4.2.1, 4.3.0) | metric views | `MEASURE(m)` | refused: fails conditions 2 and 4 |
| Oracle (26ai Free 23.26.4) | analytic views | `AV_AGGREGATE` | refused: fails condition 4 |
| Databricks | Unity Catalog metric views | `MEASURE(m)` | refused: fails condition 4 (from its documentation) |

We tested each database on the version shown, in December 2026. The Databricks verdict comes from its documentation.

## The four conditions

Ossie calls such a source a *measure relation*. Its specification sets four conditions, and a database must meet all
of them:

1. **One row per key.** The relation has a key, and each key matches exactly one row.
2. **Measures follow the query.** `AGG(m)` evaluates `m` over the rows of the query's group, with the query's filters.
3. **No other read.** A measure is read only through `AGG`, never as a plain column.
4. **Joins never double count.** The relation joins to other tables, and a join that repeats its rows counts each
   row once.

Ossie also forbids replacing `AGG` with an ordinary aggregate, such as `SUM`. So where a database fails a condition,
SLayer refuses instead of guessing.

## BigQuery: `GRAPH_EXPAND`

On a BigQuery datasource, a dataset whose source is exactly this form can use `AGG(source.m)` metrics:

```sql
SELECT * FROM GRAPH_EXPAND('<graph>'[, start_node => '<label>'][, flatten_results => TRUE])
```

You list no measures and no types. SLayer reads both from BigQuery's `BQ.SHOW_GRAPH_EXPAND_SCHEMA` the first time a
query reads the graph. After you change a graph, restart SLayer so it reads the graph again.

All four conditions hold:

- **Conditions 1 to 3.** A measure has one value per graph `KEY`, and follows the query's grouping and filters.
  BigQuery refuses a measure read outside `AGG`.
- **Condition 4.** `AGG(m)` counts each key once under inner, left, full, cross and self joins. In our test, a
  region joined to two team members gave EU 80, not 160. An inner-join grand total gave 220, not 300.
- **Measures pass through** CTEs, a `SELECT *` derived table, projections and filtered subqueries.

BigQuery refuses these over a measure, so SLayer never writes them:

- `AGG(DISTINCT …)` and `AGG(…) OVER`.
- `ROLLUP`, `CUBE` and `GROUPING SETS`.
- A measure passing through an aggregation or `UNION ALL`.
- A top-level `SELECT *` that returns a measure.

Any other source over `GRAPH_EXPAND` is refused, and the error names what differs: a projection, a `WHERE`, a CTE, an
alias, a set operator, another argument, or `flatten_results => FALSE`. Write those as dataset fields and filters
instead.

Worth knowing:

- **BigQuery does not enforce `KEY` uniqueness.** A graph with a repeated key breaks condition 1, and SLayer does not
  check for it.
- **Measures need an on-demand or Enterprise edition reservation.**
- **A query over a graph never comes from BigQuery's result cache.** That cache does not notice a change to a graph,
  so SLayer turns it off for these statements. Each such query runs in full, as an uncached query.

## Snowflake: semantic views

Snowflake refuses any join in a semantic view's query block (error 010275), and also windows and `ROLLUP`. So
condition 4 fails.

A view over several tables also fails condition 1. Grouped the same way, one metric gave the groups ENT, GOV and SMB,
and another gave only ENT and SMB. `region × customer_count` summed to 7, not 4.

## DuckDB: `yardstick`

`yardstick` is a third-party extension. An inner-join grand total gave 360, not 220, so condition 4 fails. Grouping by
a joined column raised a binder error, and `SUM(measure)` returned NULL without an error.

## Spark: metric views

Every join of a metric view failed with an `INTERNAL_ERROR` or a resolution error, and a measure could not pass
through a subquery. `MEASURE(m) FILTER (…)` ignored the filter without an error, which breaks condition 2.

## Oracle: analytic views

With `FACT ROWS` and `AV_AGGREGATE`, Oracle refuses every join (ORA-18388). The hierarchical form repeats rows under
joins without an error, giving 300, not 220.

## Databricks: metric views

Databricks documents that metric views "cannot be directly joined with other tables at query time". That fails
condition 4. We did not test Databricks on a real instance, so this verdict comes from its documentation.

## See also

- [Semantic models](../concepts/semantic-models.md): datasets and metrics in Ossie format.
- [Database support](../database-support.md): what each database supports.
- [Ossie compliance](ossie-compliance.md): which parts of Ossie SLayer passes.
