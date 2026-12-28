# Aggregations

An aggregation is a function call over a field, a joined field or a row-level
expression, each reference starting at its dataset; it may reach across to-one
relationships (`sum(orders.amount * customers.credit)`). It is valid in every expression
position: metrics, filters, order, and computed dimensions.

## Catalogue

`count(<dataset>.*)`, `count(x)`, `count_distinct(x)` (or `count(distinct x)`),
`count_distinct_approx(x)`, `sum`, `avg`, `min`, `max`, `sum_distinct(x)` (or
`sum(distinct x)`), `avg_distinct(x)`, `median(x)`, `percentile(x, p=0.95)` (or
`PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY x)`), `percentile_disc(x, p=0.95)` (an observed value of any
ordered type; or `PERCENTILE_DISC(…) WITHIN GROUP (…)`), `percentile_approx(x, p=0.95)` (or
`APPROX_PERCENTILE(x, 0.95)`; exact where the database has no approximation), `weighted_avg(x, weight=w)`, `stddev_samp`, `stddev_pop`,
`var_samp`, `var_pop`, `corr(x, other=y)`, `covar_samp(x, other=y)`,
`covar_pop(x, other=y)`, `first(x[, key])` / `last(x[, key])` (the earliest /
latest record's value in each group; over an aggregate, `last(sum(x))`, the latest time bucket's value, the bucket
consumed from its grain), `collect(x)` (the distinct sorted values in each
group, as a list), plus the dataset's custom aggregations
(`inspect` the dataset to list them). Any field argument may be a row-level expression:
`weighted_avg(x, weight=orders.qty * 2)`, `last(x, coalesce(orders.updated_at, orders.created_at))`.
In an aggregation or transform call, `name = value` is a keyword argument when `name` is
one of its parameters (`weighted_avg(x, weight = orders.qty)`) and a comparison otherwise
(`sum(orders.status = 'paid')` counts the paid rows). In a scalar function
(`iif(orders.status = 'paid', …)`) `=` compares.

A sole primary-key field only takes `count`, `count_distinct`,
`count_distinct_approx`, `min`, `max` and `collect`; a field's `allowed_aggregations` may
restrict it further. Expressions are not gated: `sum(orders.price * orders.quantity)` works.

## Expressions and booleans

`sum(orders.amount - orders.cost)`, `count_distinct(upper(customers.email))`,
`percentile(orders.price * orders.qty, p=0.5)`. A comparison aggregates as 1 / 0:
`sum(orders.amount > 15)` counts the rows above 15. A conditional aggregate uses `iif`:
`sum(iif(orders.status = 'paid', orders.amount, 0))`; always give it an `alias`.
`agg(x) FILTER (WHERE c)` aggregates only the rows where the row-level condition `c`
holds: `sum(orders.amount) FILTER (WHERE orders.status = 'paid')`. `FILTER` follows any
aggregate-valued term too, putting `c` on every aggregation inside it that reads rows:
`orders.revenue FILTER (WHERE year(orders.order_date) = 1997)`, `AGG(orders.revenue) FILTER (…)`,
`(sum(orders.amount) / count(orders.*)) FILTER (…)`, `cumsum(orders.revenue) FILTER (…)`. An
aggregation over an aggregate takes none itself (`rank(sum(x)) FILTER (WHERE c)` ranks the
filtered sums); filter ranks with a query filter. The paid orders of each region:

```json flavor:json
{"population": "orders", "dimensions": ["customers.regions.name"],
 "metrics": [{"metric": "count(orders.*) FILTER (WHERE orders.status = 'paid')", "alias": "paid"}]}
```

```sql flavor:sql
SELECT customers.regions.name, COUNT(*) FILTER (WHERE orders.status = 'paid') AS paid FROM orders GROUP BY 1
```

## Empty input

An aggregate over no rows (a parent without joined rows, an empty window) is 0 for the
`count` family, `[]` for `collect`, and NULL for everything else, `sum(iif(...))` included.
On a group with rows but none matching `c`, `sum(x) FILTER (WHERE c)` is NULL while
`sum(iif(c, x, 0))` is 0.

## Result names

`sum(orders.amount)` returns `orders.amount_sum` and `count(orders.*)` returns
`orders._count`, whatever the population; an expression is sanitized after its common
dataset (`sum(orders.amount - orders.cost)` → `orders.amount_cost_sum`). An `alias` is the
key itself. An alias equal to a field of the source dataset is refused with a suggested
free name.

## partition_by

`partition_by=` computes the aggregate at a coarser grain and repeats it on every row:
one key, a list, a dotted path for a joined field, or `[]` for the grand total. Keys
are spelled exactly like the query's dimensions, an expression key (`upper(city)`) being
the computed dimension with that expression. A dataset's rows (`part.*`, `lineitem.part.*`) are its
primary-key fields (hidden ones included), a stage's its dimensions; another keyless dataset is refused. In a metric, filter, order or
transform input every key must be one of the query's dimensions (a time dimension
partitions by its bucket). The coarser total is computed over the rows that pass the
row-level conditions; aggregate conditions and `limit` never change it.

`partition_by=plus(k, ...)` / `partition_by=except(k, ...)` are relative: the enclosing
aggregation's grain (else the query's dimensions) with the keys added or removed, so a saved
metric adapts to each query: `avg(sum(orders.amount, partition_by=plus(orders.customer_id)))`
averages customer totals per row; `except(orders.ordered_at)` drops each of its buckets.

## window

`window='90d'` aggregates source rows in a trailing interval ending at each output
bucket's end. Units: `y`, `m` (months), `w`, `d`, `h`, `min`, `s`, combinable
(`'1y2m'`); only this compact form is accepted: `'3m'` for three months. The query needs exactly one time
dimension (or `main_time_dimension`). The window reads rows before the query's date
range. A window adds no dialect support: `median` and `percentile` stay unavailable on
MySQL and SQL Server.

## Nesting

`avg(sum(orders.amount, partition_by=[customers.regions.name, customers.id]), partition_by=[customers.regions.name])`
averages the per-customer totals in each region: the outer aggregation runs over one row per
inner group, never over the base rows. The top-level `partition_by` must be a subset of
the query's dimensions; inner ones need not be. An outer aggregation's parameters must be
fixed by the inner grain, e.g. `weight=count(orders.id, partition_by=[customers.regions.name, customers.name])`.

An inner key may be a finer time bucket (`plus(date_trunc('day', orders.ordered_at))`). A finer
bucket of the time spine ([help:time](help:time); the spine needs a lower bound) or a
`fill(k, V)` / `fill(k)` member is filled: every in-frame bucket, or every value of `V` (of `k`), crossed with the
other keys, empty cells taking the empty value: `avg(coalesce(sum(orders.amount,
partition_by=plus(fill(orders.customer_id, customers.id))), 0))` counts customers without orders as 0. Such a fill
changes values, never rows; a filled query dimension adds rows ([help:json_queries](help:json_queries)).
