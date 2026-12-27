# Upgrading queries over a joined population

Read this page if you have JSON queries from SLayer 2.3 to 2.6 whose `population` has `joins` and whose metrics are
plain aggregations, such as `sum(o.order_total)`. You can skip it if your queries only use saved metrics. If you
only send SQL, read [SLayer SQL](#slayer-sql) alone.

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
counts the joined rows. A saved metric, such as `o.total_revenue`, already counted each row once and does not change.

A query saved in a query-backed dataset changes in the same way. Nothing in your store is rewritten.

## To keep the old figure

List the joined rows in a stage, then aggregate over that stage:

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

A statement returns the same rows as before. `SUM(o.order_total)` over a written join keeps SQL's meaning, and now
carries the `repeated_rows` warning. With `to_many_handling = 'error'` the statement is now refused instead.
`AGG(SUM(o.order_total))` counts each order once. Under `ossie`, define the sum as `METRIC(...)` in a subquery
on `orders` and read it with `AGG(<name>)`. See
[SLayer SQL](../interfaces/slayer-sql.md#count-each-row-once-over-a-join).
