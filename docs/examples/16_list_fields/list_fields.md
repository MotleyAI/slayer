# List fields

In this tutorial, you query list fields: columns that hold a list in each row, such as a contractor's skills or a
product's ingredients. At the end, you can filter rows by what their list holds, count the items, and build lists of
your own.

You use two list fields of the demo. `products.ingredients` lists the supplies a product is made from.
`orders.item_skus` lists the SKU of each unit on an order, with repeats. SLayer finds list columns by itself when it
reads your tables. The [notebook](list_fields_nb.ipynb) runs the same queries and a few more.

## 1. Filter by what a list holds

`contains_all` keeps the rows whose list holds every value you give. `length` counts the distinct items in a list.

```json
{
  "population": "products",
  "dimensions": ["products.name", {"field": "length(products.ingredients)", "alias": "ingredient_count"}],
  "filters": ["contains_all(products.ingredients, ['bread', 'cheese'])"]
}
```

| products.name | ingredient_count |
|---------------|------------------|
| doctor stew | 7 |
| flame impala | 9 |
| mel-bun | 8 |
| the krautback | 9 |

`contains` tests one value, and `contains_any` tests for at least one of several.

## 2. Pass the values as a variable

A list variable fills the list for you:

```json
{
  "population": "orders",
  "metrics": ["count(orders.*)"],
  "filters": ["contains_any(orders.item_skus, {wanted})"],
  "variables": {"wanted": ["JAF-004", "JAF-005"]}
}
```

| orders._count |
|---------------|
| 31759 |

## 3. Group by the items

`orders.item_skus.value` gives one row per item. Group by it to count, for each SKU, the orders that hold it and the
units sold.

```json
{
  "population": "orders",
  "dimensions": ["orders.item_skus.value"],
  "metrics": [
    {"metric": "count(orders.*)", "alias": "orders_with_sku"},
    {"metric": "count(orders.item_skus.*)", "alias": "units"}
  ]
}
```

| orders.item_skus.value | orders_with_sku | units |
|------------------------|-----------------|-------|
| BEV-001 | 60093 | 62330 |
| BEV-002 | 60689 | 62979 |
| ... | | |
| JAF-005 | 17174 | 18863 |

`units` is larger, because some orders hold a SKU more than once. SLayer also warns that the groups overlap: an order
with two SKUs counts under both.

## 4. Collect values into a list

`collect` builds a list from the values in each group, sorted and without repeats:

```json
{
  "population": "products",
  "dimensions": ["products.type"],
  "metrics": [{"metric": "collect(products.name)", "alias": "product_names"}]
}
```

| products.type | product_names |
|---------------|---------------|
| beverage | ["adele-ade", "chai and mighty", "for richer or pourover ", "tangaroo", "vanilla ice"] |
| jaffle | ["doctor stew", "flame impala", "mel-bun", "nutellaphone who dis?", "the krautback"] |

## 5. Collect from a related dataset

Here are each customer's order statuses, fewest orders first:

```json
{
  "population": "customers",
  "dimensions": ["customers.name"],
  "metrics": [
    {"metric": "count(orders.*)", "alias": "order_count"},
    {"metric": "collect(orders.status)", "alias": "statuses"}
  ],
  "order": [{"field": "order_count", "direction": "asc"}, {"field": "customers.name"}],
  "limit": 5
}
```

| customers.name | order_count | statuses |
|----------------|-------------|----------|
| Gabriel Watkins | 1 | ["completed"] |
| John Moore | 1 | ["cancelled"] |
| Lisa Duncan | 1 | ["completed"] |
| Teresa Keller | 1 | ["cancelled"] |
| Anthony Franco | 2 | ["cancelled", "completed"] |

## 6. Use a collected list in the next stage

A collected list is still a list in a later stage. The first stage collects each customer's SKUs. The second counts
the customers who ever bought `JAF-005`.

```json
[
  {"name": "baskets", "population": "orders", "dimensions": ["orders.customer_id"],
   "metrics": [{"metric": "collect(orders.item_skus.value)", "alias": "skus"}]},
  {"population": "baskets", "metrics": ["count(baskets.*)"], "filters": ["contains(baskets.skus, 'JAF-005')"]}
]
```

| baskets._count |
|----------------|
| 1081 |

## Next

- [List fields](../../concepts/filters.md#list-fields): every list function, and how lists compare and group.
- [Lists](../../concepts/references.md#lists): the list functions and their other spellings.
- [Database support](../../database-support.md): the databases that run list fields.
