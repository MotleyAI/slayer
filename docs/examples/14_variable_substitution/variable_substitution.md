# Variable substitution

In this tutorial, you write a query or a dataset once and pass the value that changes, such as a store or a price
floor, each time you run it. At the end, you have a dataset with an optional filter, the way `slayer import-cube`
writes Cube's `FILTER_PARAMS`.

You need the demo: run `slayer datasources create demo --ingest`. The [notebook](variable_substitution_nb.ipynb)
runs the same steps in Python, and a few more.

A `{name}` in a query or a dataset is a variable. Its value comes from `variables`. A variable is always a value,
never a field name or SQL.

## 1. Put a variable in a filter

Write the quotes around a string yourself.

```json
{
  "population": "orders",
  "metrics": ["count(orders.*)", "sum(orders.order_total)"],
  "filters": ["stores.name = '{store}'"],
  "variables": {"store": "Brooklyn"}
}
```

| orders._count | orders.order_total_sum |
|---------------|------------------------|
| 132830 | 1454657.90 |

Change `"Brooklyn"` to `"Chicago"` to get Chicago's numbers from the same query.

## 2. Put a variable in a metric

A number goes in without quotes.

```json
{
  "population": "orders",
  "metrics": ["sum(orders.order_total) * {rate} / 100"],
  "variables": {"rate": 2.5}
}
```

| orders.order_total_sum_rate_100 |
|---------------------------------|
| 75742.445 |

The result column keeps the same name for every rate.

## 3. Put a variable in a dataset

A variable also works in a dataset's own SQL, so it applies before any metric adds rows up. Save this dataset as
`orders_over_floor.yaml`:

```yaml
name: orders_over_floor
data_source: jaffle_shop
sql_table: orders
filters:
  - order_total >= {floor}
fields:
  - name: id
    datatype: String
    primary_key: true
  - name: order_total
    datatype: Float
```

```bash
slayer datasets create orders_over_floor.yaml
```

Then pass the floor with the query:

!!! note "Illustrative schema"
    You save `orders_over_floor` in this step. It is not part of the demo datasets.

```json
{
  "population": "orders_over_floor",
  "metrics": ["count(orders_over_floor.*)"],
  "variables": {"floor": 50}
}
```

| orders_over_floor._count |
|--------------------------|
| 5429 |

Without `floor`, the query fails and names the missing variable.

## 4. Give the variable a default

Add `query_variables` to the dataset, and save it again:

```yaml
query_variables:
  floor: 50
```

Now a query without `floor` uses 50. A query that passes `floor` still wins over the default.

## 5. Make a filter optional

An optional block, `{? ... ?}`, drops out when its variable has no value. Save this dataset as
`orders_by_store.yaml` and run `slayer datasets create orders_by_store.yaml`:

```yaml
name: orders_by_store
data_source: jaffle_shop
sql: >-
  SELECT o.id, s.name AS store_name
  FROM orders o LEFT JOIN stores s ON o.store_id = s.id
  WHERE 1=1 AND {? s.name IN ({stores}) ?}
fields:
  - name: id
    datatype: String
    primary_key: true
  - name: store_name
    datatype: String
```

Pass a list. SLayer quotes each item for you:

!!! note "Illustrative schema"
    You save `orders_by_store` in this step. It is not part of the demo datasets.

```json
{
  "population": "orders_by_store",
  "metrics": ["count(orders_by_store.*)"],
  "variables": {"stores": ["Brooklyn", "Philadelphia"]}
}
```

| orders_by_store._count |
|------------------------|
| 250968 |

Leave out `stores`, and the query counts every order: 275165.

## Next

- [Variables in filters](../../concepts/filters.md#variables): every place a variable works in a query, and how to
  pass one at run time.
- [Variables in dataset SQL](../../concepts/datasets.md#variables-in-dataset-sql): the forms a variable takes in a
  dataset.
- [FILTER_PARAMS pushdowns](../../cube/cube_import.md#filter_params-pushdowns): how a Cube import uses optional blocks.
