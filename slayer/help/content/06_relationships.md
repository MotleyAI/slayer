# Relationships and the population

Never write joins. Every reference starts at a dataset (`regions.name`,
`customers.regions.name`) in any expression position; the engine reaches that dataset
from the dataset reading it (an aggregation's own dataset for its dimensions and filters,
else the population) over the declared relationships, in either direction: by its only
to-one path, else its only route. Two to-one paths, or several routes and none to-one,
error naming each explicit path (`orders.customers.regions.name`): write one of them.
A relationship name never starts a reference; a role is a route from its dataset
(`orders.buyer.name`). Result keys are the reference as written, never the population.

## Choosing the root

`population` decides which rows exist: every row of the root appears unless a
condition removes it. Rooted at `orders` and enriched from `customers`, customers
without orders are absent; rooted at `customers` they appear with counts of 0 and
other aggregates NULL. When the question lists entities ("every region", "all
customers"), root the query at that dataset. Every region with its number of orders, 0 included:

```json flavor:json
{"population": "regions", "dimensions": ["regions.name"],
 "metrics": [{"metric": "count(customers.orders.id)", "alias": "orders"}]}
```

```sql flavor:sql
SELECT regions.name, COUNT(customers.orders.id) AS orders FROM regions GROUP BY 1
```
 Omit `population` and the rows are every
dimension combination some metric's rows reach — the dimension values alone with no
metrics, one row with no dimensions (reported back). A metric that cannot reach every
dimension adds the combinations of a dimension's own dataset that alone reaches every other
dimension's dataset along declared many-to-one relationships, else of the closest dataset
determining them all (the one every other dataset that determines them reaches them
through); dimensions with no join path
between them combine as a product, and when several datasets determine them and none is
closest the query is refused (name `population`).
`recommend_population` proposes a root for a list of `dataset.field` items.

## Aggregating joined fields

Each aggregation runs over its own dataset's rows exactly once, whatever the root:
`sum(customers.credit)` from `orders` counts each customer once (no fan-out), and
`count(orders.id)` from `customers` counts orders. When such an aggregate is sliced by
a dimension it cannot be attributed to (an order's status for customer credit),
`to_many_handling` decides:

- omitted (default) or `associate`: each row gets the aggregate over the entities
  associated with it (the credit of the customers having orders in that status), with
  an `associated` warning;
- `error`: the query is refused.

To repeat the total on every row instead, give the aggregate a coarser grain:
`sum(customers.credit, partition_by=[])`.

## Patterns

- Rows without a match (anti-join): rooted at `customers`, the condition
  `orders.id is null` keeps customers without orders.
- Conditional counts over a joined dataset: from `regions`,
  `sum(iif(customers.orders.order_date >= '2025-01-01', 1, 0))`, aliased; NULL where a region has no orders, so
  add a `count(...)` beside it when a 0 matters.
- A list field `orders.tags` is a child with one row per element, `orders.tags.value`: the
  condition `orders.tags.value = 'x'` keeps the rows having element x; it as a dimension with
  `associate` counts the rows per element. Every `orders.tags.value` condition reads the same
  element, so `= 'x'` with `= 'y'` matches nothing: write
  `contains_all(orders.tags, ['x', 'y'])`; `not contains(orders.tags, 'x')` keeps the rows without x.
- A per-query field: an expression where it is used, e.g. the computed dimension `orders.amount > 100`,
  aliased `is_big`. A per-query metric or relationship: a query object's `extensions`
  ([help:json_queries](help:json_queries)), a statement's `EXTEND`
  ([help:sql_queries](help:sql_queries)).
