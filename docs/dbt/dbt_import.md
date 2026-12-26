# Import from dbt

If your metrics are already defined in dbt's semantic layer, MetricFlow, one command makes them ready for your agent
to query through MCP. Each dbt semantic model becomes one SLayer dataset, with its fields, metrics and relationships.

Your agent also gets dbt's descriptions, to read through `search` and `inspect`. Anything that does not convert
exactly is listed in a report.

!!! example "How it works"

    ```bash
    slayer import-dbt ./jaffle_dbt --datasource jaffle_shop
    ```

    ```text
    Imported dataset: orders (7 fields, 4 metrics)
    Imported dataset: customers (2 fields, 0 metrics)

    Conversion report:
    ## windowed_cumulative (1)
      - [dropped] revenue_30d: Cumulative metric 'revenue_30d' has a rolling window; ...

    Done: 2 datasets, 0 hidden, 0 unconverted, 1 dropped
    ```

## What you get

- **A dataset per semantic model.** It reads the table the model builds.
- **Fields** for the dimensions and for the columns the measures read.
- **A saved metric** for each measure, and for each metric that adds something: a filter, a ratio, a formula or a
  running total.
- **Relationships** from the entities, so queries can join the datasets.
- **A report** of what did not convert, and what to do instead.

## Steps

1. Create a [datasource](../configuration/datasources.md) for the database dbt builds into. The importer reads the
   column types from it.
2. Run `slayer import-dbt` with the project folder and the datasource name.
3. Read the report. Most items come with a workaround.
4. Check what your agent sees: `slayer inspect orders --type dataset`.

The datasource does not have to be reachable. Without it, types come from `data_type` in the dbt YAML, then from each
measure's aggregation.

## Example

This small dbt project reads the demo's `orders` and `customers` tables. Save it as `jaffle_dbt/models/semantic.yml`
and run the command above. It replaces the demo's own `orders` and `customers` datasets, so try it on a fresh demo.

```yaml
semantic_models:
  - name: orders
    description: One row per order.
    model: ref('orders')
    defaults: {agg_time_dimension: ordered_at}
    entities:
      - {name: order, type: primary, expr: id}
      - {name: customer, type: foreign, expr: customer_id}
    dimensions:
      - {name: status, type: categorical}
      - {name: ordered_at, type: time, type_params: {time_granularity: day}}
    measures:
      - {name: revenue, agg: sum, expr: order_total}
      - {name: tax, agg: sum, expr: tax_paid}
  - name: customers
    model: ref('customers')
    entities:
      - {name: customer, type: primary, expr: id}
    dimensions:
      - {name: name, type: categorical}

metrics:
  - name: completed_revenue
    type: simple
    type_params: {measure: revenue}
    filter: "{{ Dimension('order__status') }} = 'completed'"
  - name: tax_rate
    type: ratio
    type_params: {numerator: {name: tax}, denominator: {name: revenue}}
  - name: revenue_30d
    type: cumulative
    type_params: {measure: revenue, window: 30 days}
```

The `orders` dataset it writes, shortened. `revenue_30d` is in the report, because SLayer computes a trailing window
in the query instead.

```yaml
name: orders
source: orders
description: One row per order.
default_time_dimension: ordered_at
primary_key: [id]
fields:
  - {name: id, datatype: String}
  - {name: status, datatype: String}
  - {name: ordered_at, datatype: Date}
  - {name: order_total, datatype: Decimal}
  - {name: tax_paid, datatype: Decimal}
  - {name: customer_id, hidden: true}
  - {name: revenue_filtered, expression: order_total, filter: "orders.status = 'completed'"}
metrics:
  - {name: revenue, expression: "sum(order_total)"}
  - {name: tax, expression: "sum(tax_paid)"}
  - {name: completed_revenue, expression: "sum(revenue_filtered)"}
  - {name: tax_rate, expression: "tax / nullif(revenue, 0)"}
relationships:
  - {to: customers, from_columns: [customer_id], to_columns: [id], cardinality: many_to_one, join_type: inner}
```

Your agent can now ask for the dbt metrics by name:

<!-- doc-check: needs-setup -->
```json
{
  "metrics": ["orders.revenue", "orders.completed_revenue", "orders.tax_rate"],
  "time_dimensions": [{"field": "orders.ordered_at", "granularity": "month", "date_range": "last 3 months"}]
}
```

It returns rows like these. Your months and numbers depend on the day you built the demo.

| orders.ordered_at | orders.revenue | orders.completed_revenue | orders.tax_rate |
|-------------------|----------------|--------------------------|-----------------|
| 2026-09-01 | 238188.38 | 214900.86 | 0.050 |
| 2026-10-01 | 211528.52 | 190719.47 | 0.050 |
| 2026-11-01 | 204262.47 | 184546.11 | 0.052 |

## Reference

### Semantic models

| dbt | SLayer |
|-----|--------|
| Semantic model | A dataset with the same `name`. |
| `model: ref('orders')` | `source: orders`. If the project has the model's `.sql` file, the dataset uses that SQL as its `source`. |
| `{{ source('shop', 'orders') }}` in model SQL | The table the project's `sources:` names. |
| `description` | `description`. |
| `label`, `config.meta` | `meta`. |
| `defaults.agg_time_dimension` | `default_time_dimension`. |
| Categorical dimension | A field. |
| Time dimension | A date field. |
| Dimension `expr` | The field's `expression`. |
| Dimension `label`, `description` | The field's `label` and `description`. |

### Entities

| dbt | SLayer |
|-----|--------|
| Primary or unique entity | The field that reads its column goes in the dataset's `primary_key`. |
| Foreign entity | A `many_to_one` relationship to the dataset that owns the entity, with an inner join. |
| Two models with the same primary entity | One `one_to_one` relationship between them. |
| An entity column no dimension reads | A new field for the column. It is hidden for a foreign entity. |
| A natural entity on a model whose time dimensions set `validity_params` | A [range key](../concepts/datasets.md#range-keys): `key` the entity's field, `start` and `end` the `is_start` and `is_end` dimensions. |
| A foreign entity naming that natural entity | A relationship whose [condition](../concepts/datasets.md#relationship-conditions) picks the version valid at the model's aggregation time dimension. |

A model whose measures use no aggregation time dimension, or several, gets no versioned relationship. The import
report says why. So does a validity window on a model with no natural entity.

### Measures

Each measure becomes a field for its column and a saved metric that aggregates it. Measures that read the same column
share one field.

| dbt | SLayer |
|-----|--------|
| `expr: order_total` | A field named `order_total`. |
| `expr: order_total - tax_paid` | A field named after the measure, with `_col`, such as `net_col`. |
| `agg: sum`, `average`, `min`, `max`, `count`, `count_distinct`, `median` | `sum(...)`, `avg(...)`, `min(...)`, `max(...)`, `count(...)`, `count_distinct(...)`, `median(...)`. |
| `agg: percentile` | `percentile(col, p=0.5)`. |
| `agg: percentile` with `use_discrete_percentile` | `percentile_disc(col, p=0.5)`. |
| `agg: percentile` with `use_approximate_percentile` | `percentile_approx(col, p=0.5)`. |
| `agg: count_distinct_approx` | `count_distinct_approx(col)`. |
| `agg: sum_boolean` | `sum` over an `Integer` field that is 1 where the condition holds. |
| `label`, `description` | The metric's `label` and `description`. |

### Metrics

A dbt metric becomes a saved metric on the dataset its measures come from.

| dbt | SLayer |
|-----|--------|
| Simple metric | Nothing new, and no name of its own. Query its measure, such as `orders.revenue`. |
| Simple metric with a `filter` | A metric over a field that has the filter: `sum(revenue_filtered)`. |
| `fill_nulls_with: 0` | `coalesce(..., 0)` around the metric. |
| Ratio metric | `tax / nullif(revenue, 0)`. |
| Derived metric | The same formula over the input metrics. |
| Derived input with `offset_window: 1 month` | `time_shift(revenue, -1, 'month')`. |
| Cumulative metric without a window | `cumsum(revenue)`. |
| A filter written as a list | One filter, with the parts joined by `AND`. |

### Filters

dbt filters are Jinja. The importer rewrites them as plain SLayer filters.

| dbt | SLayer |
|-----|--------|
| `{{ Dimension('order__status') }}` on the model's own entity | `orders.status` |
| `{{ Dimension('customer__name') }}` on a foreign entity | `customers.name` |
| `{{ TimeDimension('ordered_at', 'day') }}` | `orders.ordered_at`. The query picks the period. |
| `{{ Entity('customer') }}` | The entity's column, such as `customer_id`. |

### Command

| Argument | What it does |
|----------|--------------|
| `dbt_project_path` | Required. The dbt project folder, or its `models` folder. |
| `--datasource` | Required. The datasource the datasets read. |
| `--storage` | Where to write the datasets: a folder, or a `.db` or `.sqlite` file. Default: `$SLAYER_STORAGE`, else the platform data folder. |
| `--include-hidden-datasets` | Also import the dbt models that have no semantic model. See [below](#regular-dbt-models-hidden-import). |
| `--debug` | Shows the full traceback when the command fails. |

The importer reads every `.yml` and `.yaml` file under the folder. It takes `semantic_models`, `metrics`, `models`
and `sources`.

## Regular dbt Models (Hidden Import)

By default, only models that have a semantic model become datasets. With `--include-hidden-datasets`, every other
dbt model also becomes a dataset, read from its table in the database.

These datasets are hidden. They are left out of listings, so your agent sees only the curated ones. It can still
query a hidden dataset by name.

```bash
slayer import-dbt ./jaffle_dbt --datasource jaffle_shop --include-hidden-datasets
```

- The datasource must connect, because SLayer reads each table's columns.
- Install the `dbt` extra: `pip install 'motley-slayer[dbt]'`. SLayer needs it to find these models, unless the
  project already has `target/manifest.json`.
- Each hidden dataset gets its model's schema, and the descriptions of the model and its columns, from dbt.
- A model whose table cannot be read is skipped with a warning.
- To show a hidden dataset, set `hidden: false` with the MCP `edit_dataset` tool.

## Limitations

<a id="clean-fail-and-unsupported"></a>The importer never writes an approximate metric. Each of these is left out and
listed in the report. Most also keep their dbt definition in the dataset's `meta`, under `dbt_unconverted`.

| dbt | What to do in SLayer |
|-----|----------------------|
| Cumulative metric with a `window` | Query `sum(orders.order_total, window='30d')`. |
| Cumulative metric with `grain_to_date` | No direct equivalent. |
| Cumulative `period_agg` other than `first` | Use the default `period_agg`. |
| `non_additive_dimension` | Take `last(balance, snapshot_date)` per account in a [query list](../concepts/saved-and-multistage-queries.md), then sum. |
| Conversion metric | Build the funnel as a query list. |
| `offset_to_grain` on a derived input | No direct equivalent. |
| `offset_window` on a ratio or derived input | Build it as a query list. |
| A filter on a derived metric itself | Put the filter on its inputs. |
| A custom granularity, such as `fortnight` | Use `day`, `week`, `month`, `quarter` or `year`. |
| A simple metric with no measure | Add a measure to the semantic model. |
| A filter on a model the metric cannot join to | Add the missing relationship, or filter on the metric's own model. |
| A ratio or derived metric over two semantic models | Write it in the query: `orders.revenue / customers.customer_total`. |

## Worth knowing

- **Joins from entities are inner joins.** Grouping orders by `customers.name` leaves out orders with no customer.
- **A dimension and a measure with the same name stop the import.** In SLayer they would share one name. Rename one in
  dbt.
- **The import never builds tables.** Run dbt first, so the tables exist.

## See also

- [SLayer vs dbt](slayer_vs_dbt.md): how the two compare.
- [From dbt MetricFlow to SLayer](../examples/11_dbt_metricflow/dbt_metricflow.md): a worked example on a real dbt
  project.
- [Datasets](../concepts/datasets.md): what the import writes.
