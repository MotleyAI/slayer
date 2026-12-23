# Import from Cube

If you already have a [Cube](https://cube.dev) project, one command makes its cubes and views ready for your agent to
query through MCP. Each cube becomes one SLayer [dataset](../concepts/datasets.md): measures become metrics, and
dimensions become fields. Each view becomes a [composite dataset](../concepts/composite-datasets.md) over those
datasets.

It reads models written in YAML or JavaScript. You also get a report of anything that did not convert.

!!! example "How it works"

    ```bash
    slayer import-cube ./cube_project --datasource shop_cube --storage ./slayer_data
    ```

    ```text
    Imported dataset: customers (3 fields, 0 metrics)
    Imported dataset: orders (5 fields, 2 metrics)
    Imported dataset: order_facts (5 fields, 2 metrics)
    Imported dataset: orders_overview (view) (2 fields, 2 metrics)
      INFO [filter_params_variable/order_facts]: FILTER_PARAMS member 'region' → optional variable(s) ['region'].
      INFO [filter_params_variable/order_facts]: FILTER_PARAMS member 'category' → required variable(s) ['category'].

    Done: 4 of 4 datasets saved (0 hidden, 1 views), 2 report issues. Report: ./slayer_data/cube_import_report.json
    ```

## Steps

1. **Point it at your project.** Give the project folder or its `model` folder. SLayer reads every `.yml`, `.yaml`
   and `.js` file below it.
2. **Name the datasource.** `--datasource` is the SLayer datasource the datasets belong to. If it is configured,
   SLayer reads column types from the database. If not, types come from Cube.
3. **Read the report.** The command prints a summary and writes every issue to `cube_import_report.json`.
4. **Query the datasets.** Your agent asks for a cube's measures as metrics, and its dimensions as fields.

!!! note "Illustrative schema"
    The examples on this page use the sample project of the [Cube tutorial](../examples/17_cube_import/cube_import.md),
    not the bundled demo.

```json
{
  "dimensions": ["orders.status"],
  "metrics": ["orders.count", "orders.total_amount"]
}
```

| orders.status | orders.count | orders.total_amount |
|---------------|--------------|---------------------|
| completed | 5 | 1250.0 |
| pending | 1 | 150.0 |

## What each part becomes

| Cube | SLayer |
|------|--------|
| A cube | A dataset whose `source` is the cube's `sql_table` or `sql`. |
| A view | A [composite dataset](#a-view-becomes-a-composite-dataset) over the cubes' datasets. |
| A dimension | A field. |
| A dimension with `primary_key: true` | A field in the dataset's `primary_key`. |
| A measure | A metric, plus a field for the value it adds up. |
| A calculated measure, such as `{revenue} / {count}` | A metric over other metrics: `revenue / count`. |
| A measure's `filters` | A metric over a hidden field that is NULL where the filter fails. |
| A trailing `rolling_window` | A windowed metric, such as `sum(amount, window='30d')`. |
| A segment | A boolean field, such as `orders.completed`. |
| A join | A relationship, with its cardinality. Every join is a left join. |
| `extends` | The child gets the parent's members. The child wins where both have one. |
| `public: false` | `hidden: true`. |
| A member's `title` | The field's or metric's `label`. |
| A cube's `title` | `meta.cube_title`. |
| `description`, `meta` | `description`, `meta`. |
| `format` | The field's format: `percent`, `currency` or `number`. |
| `FILTER_PARAMS` | Dataset variables. See [below](#filter_params-pushdowns). |

Dimension types map like this:

| Cube `type` | SLayer `datatype` |
|-------------|-------------------|
| `string` | `String` |
| `number` | `Float` |
| `boolean` | `Boolean` |
| `time` | `DateTime` |

With a configured datasource, the database's column type wins.

A view converts like this:

| Cube view | SLayer composite dataset |
|-----------|--------------------------|
| `cubes` entries that all start at one root cube | A `base` composite. The root is the base, and each cube on a `join_path` is a member, at any depth. |
| `cubes` entries that start at several root cubes | A `shared` composite. A root that another root joins becomes a shared relationship to its dataset. The other roots are members. |
| A dimension with `shared: true` | A shared value of a `shared` composite. Each entry's `dimension_remap` says which field binds it. A `time` dimension becomes the composite's time axis. |
| One cube reached twice, under two join aliases or two entry `alias`es | Two members. |
| `includes` (a list or `"*"`) and `excludes` | What each member exposes. |
| `prefix: true`, and a member's `alias`, `title`, `description`, `format` and `meta` | The member's name and settings on the view. The cube's own field or metric is unchanged. |
| A dimension of a cube reached over a to-many join | Stays on its member, read as `<view>.<member>.<dimension>`. Reported. |
| The view's own `measures` and `dimensions` | The composite's metrics and fields, over the view's names. |
| `default_filters` | The composite's `filters`. |
| `public: false` | A hidden composite. |
| `folders` | Kept in `meta`. Reported. |

## Examples

### A measure becomes a field and a metric

Cube puts the aggregation in the measure. SLayer keeps the column as a field and the aggregation as a metric.

```yaml
# Cube
measures:
  - {name: total_amount, type: sum, sql: "{CUBE}.amount"}
```

```yaml
# SLayer
fields:
  - {name: amount, datatype: Float}
metrics:
  - {name: total_amount, expression: "sum(amount)"}
```

### A view becomes a composite dataset

The view reads the cubes' own fields and metrics, so nothing is copied. Its join path becomes a member joined as the
cube's join is.

```yaml
# Cube
views:
  - name: orders_overview
    cubes:
      - {join_path: orders, includes: [count, total_amount, status]}
      - {join_path: orders.customers, includes: [region]}
```

```yaml
# SLayer
name: orders_overview
composite:
  base: {dataset: orders, fields: [status], metrics: [count, total_amount]}
  members:
    - {dataset: customers, 'on': {customer_id: customer_id}, cardinality: many_to_one, fields: [region], metrics: []}
fields:
  - {name: status, expression: orders.status}
  - {name: region, expression: customers.region}
metrics:
  - {name: count, expression: orders.count}
  - {name: total_amount, expression: orders.total_amount}
```

<!-- doc-check: needs-setup -->
```json
{
  "dimensions": ["orders_overview.region"],
  "metrics": ["orders_overview.total_amount"]
}
```

| orders_overview.region | orders_overview.total_amount |
|------------------------|------------------------------|
| North | 750.0 |
| South | 650.0 |

### FILTER_PARAMS pushdowns

Cube's `FILTER_PARAMS` put a caller's filter inside a cube's SQL. SLayer turns each one into a
[variable](../concepts/datasets.md#variables-in-dataset-sql) that you pass with the query.

<!-- doc-check: needs-setup -->
```json
{
  "dimensions": ["order_facts.region"],
  "metrics": ["order_facts.total_amount"],
  "variables": {"category": "Beverages"}
}
```

| order_facts.region | order_facts.total_amount |
|--------------------|--------------------------|
| North | 400.0 |
| South | 250.0 |

The two forms convert like this:

| Cube | SLayer SQL | Variables |
|------|------------|-----------|
| `.filter('c.region')` | `{? c.region IN ({region}) ?}` | Optional. Pass a list or a single value. Without it, the filter is left out. |
| The same, on a member with `meta.required: true` | `c.region IN ({region})` | Required. The query fails without it. |
| `.filter((from, to) => ...)` | The body, with `{<member>_from}` and `{<member>_to}` | One for each bound. JavaScript models only. |

`--ignore-required-meta` makes every variable optional, as in Cube.

## What does not convert

Each item below is listed in the report. The rest of the cube still converts unless the item says otherwise.

- **Caching and infrastructure**: `pre_aggregations`, `refresh_key`, `calendar`, `sql_alias` and a cube's own
  `data_source`. SLayer keeps them under `meta.cube_unmapped`.
- **Presentation and security**: `hierarchies`, `drill_members`, folders, dimension `links` and `order`, and
  `access_policy`.
- **Members SLayer has no equivalent for**: `geo` and `sub_query` dimensions, and custom `granularities`.
- **Features that need Cube's Tesseract engine**: `switch` dimensions, `number_agg` measures and `case` measures are
  skipped.
- **Joins** whose `ON` is not equality between columns are dropped.
- **Jinja templates** (`{{ }}` or `{% %}`): the file or member is skipped.
- **Dynamic JavaScript**, such as a helper call, a spread or a computed key: the member is skipped.
- **Other `FILTER_PARAMS` shapes**, such as a reference to another cube: the cube is dropped.
- **View settings**: a `default_filters` entry with `unless`, or with an operator other than `equals` or `in`, a view's
  `access_policy`, and a view measure with `multi_stage`. The view imports without them.
- **Views SLayer cannot place**: a view naming a cube that did not import or a join that was dropped, and a time
  `dimension_remap` that is neither a cube's own time dimension nor the key of a join to a date cube. The view is
  dropped.

## Reference

### Command

```text
slayer import-cube <cube_project_path> --datasource NAME [options]
```

| Argument or flag | What it does |
|------------------|--------------|
| `cube_project_path` | The Cube project folder, or its `model` folder. |
| `--datasource NAME` | Required. The SLayer datasource the datasets belong to. |
| `--storage PATH` | The storage folder or `.db` file. Default: `$SLAYER_STORAGE`, then the platform data folder. |
| `--report PATH` | Where to write the JSON report. Default: `cube_import_report.json` in the storage folder. |
| `--include-hidden` | Also prints the hidden datasets in the summary. |
| `--ignore-required-meta` | Makes every `FILTER_PARAMS` variable optional, ignoring `meta.required`. |
| `--debug` | Shows the full traceback when the command fails. |

### Report

The report is JSON. It has `issues`, `dataset_count`, `hidden_count` and `view_count`.

| Issue key | What it holds |
|-----------|---------------|
| `category` | The kind of issue, such as `unmapped_infra`, `unsupported_join`, `filter_params_variable` or `view_access_policy`. |
| `severity` | `info`, `warning` or `error`. |
| `cube`, `view`, `member` | Where the issue is. |
| `message` | What happened. |
| `raw` | The Cube text involved, when it helps. |

## Worth knowing

- **Unquoted names follow the database's case rules.** On Postgres, Redshift, Snowflake and Oracle,
  `{CUBE}.OrderAmount` reads the column `orderamount`. Quote a name to keep its case.
- **Without a configured datasource, mixed-case names are refused.** SLayer cannot tell how the database reads an
  unquoted name such as `OrderAmount`, so it stops. Configure the datasource first.
- **A join declared from both sides imports once.** SLayer follows every relationship
  [in both directions](../concepts/datasets.md#bidirectional-traversal).
- **A view reads its cubes' datasets.** Edit a cube's imported metric, and the view returns the new values without
  being imported again.
- **An empty list is not "no filter".** To skip an optional `FILTER_PARAMS` filter, leave the variable out.

## See also

- [From Cube to SLayer](../examples/17_cube_import/cube_import.md): the tutorial, with a notebook that runs offline.
- [Datasets](../concepts/datasets.md): what the import writes.
- [Variables in dataset SQL](../concepts/datasets.md#variables-in-dataset-sql): how variables fill in SQL.
- [CLI reference](../reference/cli.md#slayer-import-cube).
