# SLayer SQL statements

A statement is a `SELECT` over the datasets as tables; {{product}} plans and runs it, joins included. `FROM` takes
a dataset's name, or the `<datasource>.<dataset>` id that `search` and `inspect` show. This page states what a SQL
writer cannot assume; the rest is SQL.

## Paths and joins

Reach a related dataset's field by its path, with no join: `customers.regions.name` in a statement
`FROM orders`. An aggregate over a path counts each row of its own dataset once.

```sql
SELECT customers.regions.name AS region, SUM(orders.amount) AS amount, COUNT(*) AS orders
FROM orders GROUP BY 1 ORDER BY 2 DESC
```

When you write a `JOIN`, put every aggregate inside `AGG`: `AGG(SUM(o.amount))`,
`AGG(SUM(o.amount) / COUNT(c.id))`. Inside `AGG`, each row of the tables the aggregate reads counts once,
however often the join repeats it; the join only decides which rows are read. Outside `AGG` an aggregate counts
the joined rows, as in SQL, and the reply warns when the join may have repeated them. Here each order has one or
more items: `amount` is 490, `amount_per_item` 600, with a warning on it.

```sql
SELECT AGG(SUM(o.amount)) AS amount, SUM(o.amount) AS amount_per_item
FROM orders o JOIN order_items i ON i.order_id = o.id
```

```sql
SELECT o.status, AGG(SUM(o.amount)) AS amount, AGG(SUM(o.amount) / COUNT(o.id)) AS per_order
FROM orders o JOIN order_items i ON i.order_id = o.id GROUP BY 1
```

Every join form works (`INNER`, `LEFT`, `RIGHT`, `FULL`, `CROSS`; `ON`, `USING`, `NATURAL`), as do subqueries,
`EXISTS` and `IN`.

## Saved metrics

A saved metric is read as `AGG(orders.revenue)`, or by its bare name: `revenue`. Combine metrics outside `AGG`:
`AGG(a) / AGG(b)`.

```sql
SELECT customers.name, AGG(orders.revenue) AS revenue FROM orders GROUP BY 1
```

## Grouping and time

A select item reading a column outside the `GROUP BY` keys is a grouping key; `GROUP BY ALL`, `ROLLUP`, `CUBE` and `GROUPING SETS`
work. The time axis is a `date_trunc` grouping key: `date_trunc('month', orders.order_date)`. `date_part` gives a
number (the month of the year), never an axis.

A period transform (`change`, `change_pct`, `time_shift`, `lag`, `lead`) or a running total (`cumsum`) takes an
aggregate and follows the one `date_trunc` key. A look-back still reads the rows a `WHERE` on the date excludes:
below, January 2025's change is against December 2024, and the running total starts in January.

```sql
SELECT date_trunc('month', orders.order_date) AS month, SUM(orders.amount) AS amount,
       change(SUM(orders.amount)) AS vs_prior, cumsum(SUM(orders.amount)) AS running
FROM orders WHERE orders.order_date >= DATE '2025-01-01' GROUP BY 1 ORDER BY 1
```

## Trailing windows and conditions

An aggregate takes `window=` for a trailing interval ending at each time bucket, reading rows before the
statement's date range too. `FILTER (WHERE c)` after an aggregate or a metric keeps the rows passing `c`.

```sql
SELECT date_trunc('month', orders.order_date) AS month, SUM(orders.amount, window='90d') AS trailing_90d,
       COUNT(*) FILTER (WHERE orders.status = 'paid') AS paid_orders
FROM orders GROUP BY 1 ORDER BY 1
```

## Windows over aggregates

A window over aggregates sees the statement's groups: `SUM(SUM(orders.amount)) OVER ()` is the grand total.
`OVER (PARTITION BY EXCLUDING k)` partitions by the groups less `k`. `QUALIFY` filters on window values, after
`HAVING`.

```sql
SELECT customers.regions.name AS region, customers.name AS customer,
       SUM(orders.amount) / SUM(SUM(orders.amount)) OVER (PARTITION BY EXCLUDING customers.name) AS share_of_region
FROM orders GROUP BY 1, 2
QUALIFY RANK() OVER (PARTITION BY EXCLUDING customers.name ORDER BY SUM(orders.amount) DESC) = 1
```

## Aggregates of aggregates: PER and WITH FILL

`AVG(SUM(orders.amount) PER (customers.name))` sums per customer inside each group, then averages those sums. A
`PER` key `WITH FILL` also counts the key's values that have no rows, as 0 or NULL, and adds no result row.
`GROUP BY k WITH FILL` lists every value of `k` as a row; `WITH FILL FROM customers.id` takes that field's values
under the statement's filters on `customers`, `WITH FILL FROM (<query>)` the query's one column.

```sql
SELECT customers.regions.name AS region, AVG(SUM(orders.amount) PER (customers.name)) AS avg_customer_total
FROM orders GROUP BY 1
```

```sql
SELECT customers.regions.name AS region, AVG(COUNT(*) PER (customers.name WITH FILL)) AS avg_orders
FROM orders GROUP BY 1
```

## CTEs, METRIC and EXTEND

A CTE or subquery is a stage; the outer statement reads its columns by name.

```sql
WITH per_customer AS (SELECT customers.name AS name, SUM(orders.amount) AS total FROM orders GROUP BY 1)
SELECT AVG(per_customer.total) AS avg_total FROM per_customer
```

`METRIC(<aggregate>) AS name` in a CTE without `GROUP BY` is computed per the outer statement's groups.

```sql
WITH spend AS (SELECT customers.regions.name AS region, METRIC(SUM(orders.amount)) AS amount FROM orders)
SELECT spend.region, spend.amount FROM spend GROUP BY 1
```

`WITH EXTEND <dataset> (METRIC name AS <aggregate>, RELATIONSHIP name TO <dataset> ON (a) = (b))` adds metrics
and relationships to a dataset for one statement. `UNION`, `INTERSECT` and `EXCEPT` combine statements.

```sql
WITH EXTEND orders (METRIC paid AS SUM(amount) FILTER (WHERE status = 'paid'))
SELECT customers.name, AGG(orders.paid) AS paid FROM orders GROUP BY 1
```

## List fields

A list field groups and compares as the set of its distinct elements and is counted, never summed. `UNNEST`
reads its elements, one row each; `<list>.value` reads them without repeating rows, so `COUNT(*)` beside it counts
rows, not elements.

```sql
SELECT t AS tag, COUNT(*) AS items FROM order_items i CROSS JOIN UNNEST(i.tags) AS t GROUP BY 1
```

## Functions outside standard SQL

Standard SQL functions work as written. Calling an unknown function fails with the list of every known one.

- Aggregations: `count_distinct(x)`, `count_distinct_approx(x)`, `sum_distinct(x)`, `avg_distinct(x)`,
  `median(x)`, `percentile(x, p=0.9)`, `percentile_disc(x, p=0.9)` (an observed value),
  `percentile_approx(x, p=0.9)`, `weighted_avg(x, weight=w)`, `first(x)` and `last(x)` (the earliest and latest
  row's value by the dataset's time field; `last(x, key)` orders by `key`), `collect(x)` (the distinct values,
  sorted, as a list).
- Transforms, over an aggregate: `cumsum(agg)`, `change(agg)`, `change_pct(agg)`, `time_shift(agg, -1)` and
  `time_shift(agg, -1, 'year')` (the value one bucket, or one year, away), `lag(agg, n)` and `lead(agg, n)` (by
  result row), `consecutive_periods(condition)` (the current run of buckets where it holds),
  `rank(agg, direction='desc')` and `dense_rank(agg, direction='desc')` (a direction is required),
  `percent_rank(agg)`, `ntile(agg, n=4)`.
- Dates: `date_part('dow', x)`, `date_diff('day', start, end)`, `date_add(x, 3, 'month')`, `interval(n, 'week')`,
  `now()`.
- Conditions and NULLs: `iif(condition, a, b)`, `ifnull(x, y)`, `zeroifnull(x)`, `nullifzero(x)`,
  `greatest(a, b)`, `least(a, b)` (NULL when any argument is NULL, unlike Postgres and DuckDB; to skip NULLs write
  `least(ifnull(a, b), ifnull(b, a))`).
- Text: `concat(a, b)`, `concat_ws(separator, a, b)`, `length(s)`, `left(s, n)`, `right(s, n)`,
  `substr(s, start, n)`, `instr(s, part)`, `replace(s, old, new)`, `reverse(s)`, `repeat(s, n)`,
  `lpad(s, n, fill)`, `rpad(s, n, fill)`, `ltrim(s)`, `rtrim(s)`, `split_part(s, delimiter, n)`,
  `starts_with(s, prefix)`, `ends_with(s, suffix)`, `like(s, pattern)`, `ilike(s, pattern)`, `ascii(s)`, `chr(n)`,
  `regexp_like(s, pattern)`, `regexp_extract(s, pattern, group)`, `regexp_replace(s, pattern, replacement)`,
  `regexp_count(s, pattern)`, `json_value(json, '$.a')`.
- Lists: `contains(list, value)`, `contains_any(list, values)`, `contains_all(list, values)`; `length(list)`
  counts the elements.
- Numbers: `round(x, digits)`, `trunc(x, digits)`, `log(x)` (base 10) and `log(b, x)`, `log2(x)`, `pow(x, y)`,
  `div(a, b)` (integer division), `sign(x)`, `cbrt(x)`, `atan2(y, x)`, `degrees(x)`, `radians(x)`, `pi()`. A bare
  `x::numeric` keeps the fraction (a float to 9 decimal places); `DECIMAL(p)` has none.

```sql
SELECT customers.name, weighted_avg(orders.amount, weight=orders.id) AS weighted,
       percentile(orders.amount, p=0.9) AS p90, last(orders.status) AS latest_status
FROM orders GROUP BY 1
```

```sql
SELECT date_trunc('month', orders.order_date) AS month, time_shift(SUM(orders.amount), -1, 'year') AS last_year,
       lag(SUM(orders.amount), 1) AS previous_row, consecutive_periods(SUM(orders.amount) > 50) AS streak
FROM orders GROUP BY 1
```

```sql
SELECT customers.name, rank(SUM(orders.amount), direction='desc') AS place, ntile(SUM(orders.amount), n=2) AS half
FROM orders GROUP BY 1
```

```sql
SELECT orders.id, date_add(orders.order_date, 1, 'month') AS next_month,
       date_diff('day', DATE '2025-01-01', orders.order_date) AS days_since,
       date_part('dow', orders.order_date) AS weekday, iif(orders.amount > 50, 'big', 'small') AS size
FROM orders WHERE orders.id <= 3
```

```sql
SELECT order_items.product, contains_any(order_items.tags, ['gift', 'sale']) AS gift FROM order_items
```

```sql
SELECT split_part(customers.name, 'a', 1) AS head, lpad(customers.name, 8, '*') AS padded,
       regexp_extract(customers.name, '^(.)', 1) AS initial
FROM customers
```

## Rows

Without its own `LIMIT`, a statement returns at most 20 rows, with a notice; add a `LIMIT` for more. Result columns
come back in select-list order.

A `{name}` variable, a saved query's included, takes its value from the statement's trailing setting:
`SELECT * FROM tier_revenue WITH (variables = (tier = 'gold'))`.
