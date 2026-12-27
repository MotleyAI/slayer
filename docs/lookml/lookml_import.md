# Import from Looker

If you have a Looker project, one command makes its views and explores ready for your agent to query through MCP.
Each view becomes a hidden SLayer [dataset](../concepts/datasets.md): dimensions become fields, and measures become
metrics. Each explore becomes a [composite dataset](../concepts/composite-datasets.md) over those datasets, under the
explore's name.

It reads the LookML files on disk. It needs no Looker instance and no network. You also get a report of anything that
did not import as written.

!!! example "How it works"

    ```bash
    slayer import-lookml ./looker_project --datasource shop --storage ./slayer_data
    ```

    ```text
    Imported dataset: customers_view [hidden] (4 fields, 1 metrics)
    Imported dataset: order_items_view [hidden] (5 fields, 0 metrics)
    Imported dataset: orders_view [hidden] (6 fields, 2 metrics)
    Imported dataset: regions_view [hidden] (2 fields, 0 metrics)
    Imported dataset: orders (explore) (0 fields, 0 metrics)

    Done: 5 datasets saved; report: 0 dropped, 0 adapted, 0 unconverted, 1 info (slayer_data/lookml_import_report.json).
    ```

## Steps

1. **Point it at your project.** Give the project's root folder. SLayer reads every `.lkml` file below it, and each
   model's `include` statements decide what the model holds.
2. **Name the datasource.** `--datasource` is the SLayer datasource the datasets belong to. If it is configured,
   SLayer reads column types from the database. If not, types come from LookML.
3. **Read the report.** The command prints the counts and writes every entry to `lookml_import_report.json`.
4. **Query the explores.** Your agent names an explore as its `population`, and reads its views' fields through it.

!!! note "Illustrative schema"
    The examples on this page use a small shop, not the bundled demo: views `orders`, `customers` and `regions`, and an
    explore `orders` that joins `customers` and `regions`.

```json
{
  "population": "orders",
  "dimensions": ["orders.customers_tier"],
  "metrics": ["orders.orders_total_amount"]
}
```

| orders.customers_tier | orders.orders_total_amount |
|-----------------------|----------------------------|
| gold | 150 |
| silver | 70 |
| | 5 |

## What each part becomes

| LookML | SLayer |
|--------|--------|
| A view | A hidden dataset named `<view>_view`, reading the view's `sql_table_name`, `derived_table.sql`, or the table of its name. |
| A derived table with `explore_source` | A [saved query](../concepts/saved-and-multistage-queries.md) over the explore's composite. |
| A dimension | A field. `primary_key: yes` makes it the dataset's primary key. |
| A `tier` or `case` dimension | A field with Looker's labels. |
| A `dimension_group` of `type: time` | One time field, named after the group. A query buckets it by day, month and so on. |
| A timeframe such as `day_of_week` or `month_name` | A field named `<group>_<timeframe>`. |
| A `dimension_group` of `type: duration` | A field for each interval, named `<interval>s_<group>`. |
| A measure | A metric. |
| A measure's `filters` | A condition inside the metric's aggregation. |
| `sum_distinct` and the other distinct types | A metric that counts each `sql_distinct_key` once. |
| `period_over_period` | A metric over [`time_shift`](../concepts/expressions.md#transform-functions). |
| An explore | A composite dataset. Each join is a member, under the join's name. |
| `label`, `description`, `hidden`, `group_label`, `value_format_name` | The field's or metric's settings. A metric has no format, so its format name stays in `meta`. |

Every view's field and metric is also a name of each explore that holds the view, as `<join>_<name>`:
`orders.customers_tier` reads `tier` of the join `customers`. A join that is to-many from the explore's rows has no
such names. Read its fields as `orders.order_items.sku`.

## Examples

### An explore becomes a composite dataset

```lookml
explore: orders {
  join: customers {
    relationship: many_to_one
    sql_on: ${orders.customer_id} = ${customers.id} ;;
  }
}
```

```yaml
name: orders
composite:
  base: {dataset: orders_view, alias: orders, flatten: {prefix: orders_}}
  members:
    - {dataset: customers_view, alias: customers, 'on': {customer_id: id}, cardinality: many_to_one,
       flatten: {prefix: customers_}}
```

A join's `fields:` and the explore's `fields:` decide what each member exposes. A field that reads another view, such
as `CONCAT(${customers.name}, ' ', ${status})`, becomes a field of the explore, `orders.orders_label_line`.

### A time group is one field

`dimension_group: created` with `timeframes: [date, month, day_of_week]` gives the field `created`, bucketed by the
query, and the field `created_day_of_week`.

```json
{
  "population": "orders_view",
  "time_dimensions": [{"field": "orders_view.created", "granularity": "month"}],
  "metrics": ["orders_view.total_amount"]
}
```

The report lists each Looker name with the SLayer name that replaces it, such as `orders.created_month as
orders_view.created at month`.

### Liquid becomes variables

A parameter in a derived table's SQL becomes a [variable](../concepts/datasets.md#variables-in-dataset-sql), with the
parameter's `default_value` as its default.

| LookML | SLayer |
|--------|--------|
| `{% parameter min_amount %}` | `{min_amount}`, quoted for a string or date parameter. |
| `{% condition status_pick %} status {% endcondition %}` | `{? status IN ({status_pick}) ?}`: every row when no value is given. |
| `{% date_start window %}`, `{% date_end window %}` | `'{window_start}'`, `'{window_end}'`. |
| `{{ _user_attributes['region'] }}` | `{region}`, a required variable. |

A variable takes its parameter's name. When two views declare the same name, each takes `<view>_<name>`, and the
report says so.

## Adapted forms

Two kinds of construct import in a form whose values can differ from Looker's. The report marks each one `adapted` and
says how it differs.

| LookML | SLayer | How it can differ |
|--------|--------|-------------------|
| `percent_of_total` | `100 * m / sum(m, partition_by=[])` | The total covers every row passing the query's filters, not only the rows a limited result shows. |
| `running_total` | `cumsum(m)` | It runs along the query's time dimension, not the result's sort order. |
| `percent_of_previous` | `100 * m / lag(m)` | It compares with the previous time bucket, not the previous row. |
| An `inner` join | A left join | A row without a match reads NULL, where Looker drops it from a query that reads the join. |
| A `full_outer`, `cross` or non-equality join | A `relation` composite, always joined | The explore's rows are the joined rows, whatever a query reads. |

A join under `always_join` imports as written. Every measure still counts its own view's rows once, through either
kind of composite.

## What does not convert

Each item below is listed in the report. The rest of the view or explore still imports unless the item says otherwise.

- **Liquid that chooses SQL**: `{% if %}`, `_in_query`, `_is_selected`, `_is_filtered`, `type: unquoted` parameters
  and Liquid in a table name. The field, measure or view holding it is dropped.
- **Explore filters users can change**: `always_filter` and `conditionally_filter` are not applied. An explore with
  `sql_always_having` does not import.
- **Security**: `access_filter` and `required_access_grants` are not converted.
- **Geography**: `location` and `distance` dimensions.
- **Caching**: `persist_for`, `datagroup_trigger`, `aggregate_table` and other persistence settings change nothing.
- **A join with `sql_where`**, or whose condition is not SQL every database runs, is dropped with every join joined
  from it.

## Command options

| Option | What it does |
|--------|--------------|
| `--datasource NAME` | The datasource for every model, when the project uses one Looker connection. |
| `--connection LOOKER=NAME` | The datasource for one Looker connection. Repeat it for each. A model whose connection is not mapped is skipped. |
| `--project-path PROJECT=DIR` | The folder of another LookML project the models include, such as `//common/views/regions.view`. Default: the folder of that name beside the project. |
| `--storage PATH` | Where the datasets are stored. |
| `--report PATH` | Where the report is written. Default: `lookml_import_report.json` beside the storage. |

## Worth knowing

- **Explores keep their names; views take `_view`.** Your agent queries `orders`, the explore, and reads
  `orders.orders.status`. The view's dataset `orders_view` is hidden.
- **An explore's rows never depend on the query.** A join Looker applies only when read is imported in its adapted
  form, so the same query always counts the same rows.
- **Import again after you change the project.** Re-importing the same project stores the same datasets.

## See also

- [Composite datasets](../concepts/composite-datasets.md): how an explore reads.
- [Import from Cube](../cube/cube_import.md) and [Import from dbt](../dbt/dbt_import.md): the other importers.
