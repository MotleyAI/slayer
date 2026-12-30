# Upgrading queries over a joined population

Read this page if you have JSON queries from SLayer 2.3 to 2.6 whose `population` has `joins` and whose metrics are
plain aggregations, such as `sum(o.order_total)`, or queries from 2.3 to 2.7 with a metric
[past an alias](#a-metric-past-an-alias), such as `o.customers.customer_count`. You can skip it if your queries only
use saved metrics of the aliases themselves, and none of them reads another dataset. If you only send SQL, read
[SLayer SQL](#slayer-sql) first.

An aggregation over a joined population now counts each row of the aliases it reads once. Before, it counted a row
once for every row the join matched it with, so a one-to-many join inflated the total.

## What changes

This query joins orders to their items. An order has many items.

```json
{
  "population": {
    "dataset": "orders", "alias": "o",
    "joins": [{"type": "inner", "dataset": "items", "alias": "i", "on": "i.order_id = o.id"}]
  },
  "metrics": ["sum(o.order_total)"]
}
```

| | Result |
|---|--------|
| 2.3 to 2.6 | 8082959.19. Each order was added once per item. |
| Now | 3029697.8. Each order is added once. |

The same holds for every aggregation, and for one in a filter or an order entry. `count(*)` reads no alias and still
counts the joined rows. A saved metric, such as `o.total_revenue`, already counted each row once and does not change,
unless its definition reads another dataset. Then it is a [metric past an alias](#a-metric-past-an-alias).

A query saved in a query-backed dataset changes in the same way. Nothing in your store is rewritten.

## A metric past an alias

A metric of a dataset reached through an alias, such as `count(o.customers.*)` or a saved metric
`o.customers.customer_count`, now counts only the rows that alias's rows reach. Before, it counted the whole dataset,
as if the join were not there. A plain aggregation with a filter or a dimension on another alias was already right.

A saved metric of the alias itself changes in the same way when its definition reads another dataset, such as a
metric on `orders` defined as `count(customers.id)`.

This query joins orders to the Brooklyn store and counts their customers.

```json
{
  "population": {
    "dataset": "orders", "alias": "o",
    "joins": [{"type": "inner", "dataset": "stores", "alias": "s", "on": "o.store_id = s.id AND s.name = 'Brooklyn'"}]
  },
  "metrics": ["count(o.customers.*)"]
}
```

| | Result |
|---|--------|
| 2.3 to 2.7 | 1784. Every customer was counted. |
| Now | 701. Only customers with an order at the Brooklyn store are counted. |

A filter or a dimension on another alias now restricts or groups a saved metric through the joined rows too. It
used to fail as reached "by more than one path", or was grouped by the wrong alias's rows.
A metric read through a stage that lists the joined rows changes in the same way. Nothing in your store is rewritten.

## To keep the old figure

For a metric past an alias, name its dataset instead of the alias: `count(customers.*)`.

For an aggregation over an alias, list the joined rows in a stage, then aggregate over that stage:

```json
[
  {
    "name": "j",
    "population": {
      "dataset": "orders", "alias": "o",
      "joins": [{"type": "inner", "dataset": "items", "alias": "i", "on": "i.order_id = o.id"}]
    },
    "dimensions": [{"field": "o.order_total", "alias": "order_total"}],
    "distinct_dimension_values": false
  },
  {"population": "j", "metrics": ["sum(j.order_total)"]}
]
```

The response has a `repeated_rows` warning, because the sum runs over rows the join repeats. Under
`"to_many_handling": "error"` the query is refused instead.

## SLayer SQL

A metric past an alias changes in a statement as it does in a JSON query.

A statement returns the same rows as before. `SUM(o.order_total)` over a written join keeps SQL's meaning, and now
carries the `repeated_rows` warning. With `to_many_handling = 'error'` the statement is now refused instead.
`AGG(SUM(o.order_total))` counts each order once. Under `ossie`, define the sum as `METRIC(...)` in a subquery
on `orders` and read it with `AGG(<name>)`. See
[SLayer SQL](../interfaces/slayer-sql.md#count-each-row-once-over-a-join).
