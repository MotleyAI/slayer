# SLayer vs dbt

dbt builds the tables in your warehouse from SQL models. Its semantic layer, MetricFlow, adds metrics on top of those
tables. SLayer is a semantic layer only: it reads tables that already exist and answers queries about them.

The two work well together. dbt builds and tests the tables, and SLayer serves them to your agent through MCP, REST
and SQL. If you already have MetricFlow definitions, [import them](dbt_import.md) and get SLayer datasets with the
same metrics.

## At a glance

| | dbt Semantic Layer | SLayer |
|-|--------------------|--------|
| Builds tables | Yes. That is dbt's main job. | No. It reads tables and views as they are. |
| Where you define it | Semantic models and metrics, in YAML in the dbt project. | Datasets, in YAML. |
| Aggregation | Fixed on each measure: `agg: sum`. | Chosen in the query: `sum(orders.order_total)`. |
| A new metric | Add it to the YAML. | Write it in the query, or save it on a dataset. |
| Joins | Between semantic models that share an entity. | Along relationships, with named key columns. |
| Filters | Jinja: `{{ Dimension('order__status') }} = 'completed'`. | Plain SQL: `orders.status = 'completed'`. |
| Running totals and period changes | Cumulative and derived metrics in YAML. | Functions in the query: `cumsum`, `change`, `time_shift`. |
| Analysis in several steps | A new dbt model. | A [query list](../concepts/saved-and-multistage-queries.md), with no new files. |
| Funnels | Conversion metrics. | No equivalent. |

## One metric, two ways

In dbt, revenue per order needs a measure for each part and a ratio metric that divides them.

!!! note "Illustrative schema"
    A dbt project, not the bundled demo.

```yaml
semantic_models:
  - name: orders
    measures:
      - {name: revenue, agg: sum, expr: order_total}
      - {name: order_count, agg: count, expr: id}
metrics:
  - name: avg_order
    type: ratio
    type_params: {numerator: {name: revenue}, denominator: {name: order_count}}
```

In SLayer, your agent writes the same metric in its query. This runs on the demo with no change to any dataset.

```json
{
  "metrics": [
    {"metric": "sum(orders.order_total)", "alias": "revenue"},
    {"metric": "revenue / count(orders.*)", "alias": "avg_order"},
    {"metric": "change_pct(revenue)", "alias": "growth"}
  ],
  "time_dimensions": [{"field": "orders.ordered_at", "granularity": "month", "date_range": "last 3 months"}]
}
```

It returns rows like these. Your months and numbers depend on the day you built the demo.

| orders.ordered_at | revenue | avg_order | growth |
|-------------------|---------|-----------|--------|
| 2026-09-01 | 237808.85 | 11.08 | 0.131 |
| 2026-10-01 | 204491.65 | 11.11 | -0.140 |
| 2026-11-01 | 207829.19 | 10.65 | 0.016 |

The same query also adds month-over-month growth, which dbt would need as one more metric.

Save a metric on the dataset when you want every query to use the same definition.

## dbt concepts in SLayer

| dbt | SLayer |
|-----|--------|
| Semantic model | A [dataset](../concepts/datasets.md). |
| Dimension | A field. |
| Primary entity | The dataset's primary key field. |
| Foreign entity | A relationship to the dataset that owns the key. |
| Measure | A field, and a saved metric that aggregates it: `sum(order_total)`. |
| Simple metric with a filter | A saved metric over a field that has the filter. |
| Ratio metric | A saved metric: `revenue / nullif(order_count, 0)`. |
| Derived metric | A saved metric. An `offset_window` becomes `time_shift(revenue, -1, 'month')`. |
| Cumulative metric | `cumsum(revenue)`. A trailing window is `sum(orders.order_total, window='30d')` in the query. |
| `non_additive_dimension` | Two steps: each account's `last(balance, snapshot_date)`, then a `sum` of those. |
| `agg_time_dimension` | One `default_time_dimension` per dataset. The query picks the date it groups by. |
| Saved query | A [saved query](../concepts/saved-and-multistage-queries.md). |
| Conversion metric | None. |
| Cumulative `grain_to_date` | None. |

## Worth knowing

- **Each SLayer field takes any aggregation that fits its type.** You do not define `sum` and `avg` separately.
- **SLayer joins along the relationships listed on datasets.** Two datasets with a column of the same name are not
  joined unless a relationship links them.
- **The importer converts only what SLayer computes exactly.** It reports everything else. See
  [Limitations](dbt_import.md#limitations).

## See also

- [Import from dbt](dbt_import.md): turn a MetricFlow project into SLayer datasets.
- [From dbt MetricFlow to SLayer](../examples/11_dbt_metricflow/dbt_metricflow.md): a worked example.
- [Expressions](../concepts/expressions.md): aggregations and functions a query can use.
