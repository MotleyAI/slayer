# Move a Cube project to SLayer

In this tutorial, you import a small [Cube](https://cube.dev) project into SLayer and query it. At the end, you have
queried a Cube view and passed the values of Cube's `FILTER_PARAMS` as variables.

The project is in the `cube_project/` folder next to this page: two cubes and a view in YAML, and one cube in
JavaScript. The [notebook](https://github.com/MotleyAI/slayer/blob/main/docs/examples/17_cube_import/cube_import_nb.ipynb) runs the same steps,
offline.

## 1. Get the data

Run the notebook's first step. It builds a small shop database at `.cache/shop.duckdb`, with orders, customers and
products. Run the commands below from the notebook's folder, `docs/examples/17_cube_import/`.

## 2. Add the datasource

```bash
slayer datasources create "duckdb:///$PWD/.cache/shop.duckdb" --name shop_cube
```

```text
Created datasource 'shop_cube' (duckdb).
```

## 3. Import the project

```bash
slayer import-cube cube_project --datasource shop_cube
```

```text
Imported dataset: customers (3 fields, 0 metrics)
Imported dataset: orders (5 fields, 2 metrics)
Imported dataset: order_facts (5 fields, 2 metrics)
Imported dataset: orders_overview (view) (2 fields, 2 metrics)
  INFO [filter_params_variable/order_facts]: FILTER_PARAMS member 'region' → optional variable(s) ['region'].
  INFO [filter_params_variable/order_facts]: FILTER_PARAMS member 'category' → required variable(s) ['category'].

Done: 4 of 4 datasets saved (0 hidden, 1 views), 2 report issues. Report: ...
```

Each cube became a dataset, and the view a [composite dataset](../../concepts/composite-datasets.md) over them. The
last two lines say that `order_facts` takes two variables.

## 4. Query the view

!!! note "Illustrative schema"
    The datasets here come from the Cube project in step 3, not from the demo.

```json
{
  "population": "orders_overview",
  "metrics": ["orders_overview.total_amount"],
  "dimensions": ["orders_overview.region"],
  "order": [{"field": "orders_overview.region"}]
}
```

| orders_overview.region | orders_overview.total_amount |
|------------------------|------------------------------|
| North | $750 |
| South | $650 |

The view reads `region` from its member `customers`, joined as the `orders` cube joins it.

## 5. See the variables

```bash
slayer inspect order_facts --type dataset
```

```text
# `order_facts`
Fields: status, region, category, amount
Metrics: count, total_amount
Aggregations: _(none)_
Relationships to: _(none)_
Variables: category (required), region
```

`category` is required, because its member has `meta.required` in the Cube file. `region` is optional.

## 6. Pass the variables

Pass a list, or a single value:

!!! note "Illustrative schema"
    The datasets here come from the Cube project in step 3, not from the demo.

```json
{
  "population": "order_facts",
  "metrics": ["order_facts.count"],
  "variables": {"category": ["Beverages", "Bakery"], "region": "North"}
}
```

| order_facts.count |
|-------------------|
| 4 |

| Variables | order_facts.count |
|-----------|-------------------|
| `category` and `region` | 4 |
| `category` only: the `region` filter drops out | 6 |
| `region` only | An error that names the missing `category` |

## Next

- [Import from Cube](../../cube/cube_import.md): what each part of a Cube project becomes, and the report.
- [Variables in dataset SQL](../../concepts/datasets.md#variables-in-dataset-sql): how variables work in a
  dataset's SQL.
