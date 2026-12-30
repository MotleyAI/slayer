# Expressions

An expression says how to compute a number, such as `sum(orders.order_total)`. For instance, it can add up a column,
divide one total by another, or compare a month with the month before. SLayer turns it into SQL that runs in your
database.

Your agent writes expressions in a query's `metrics` and in filters on metrics. You can also save them as a dataset's
metrics, and your agent then reuses them by name.

!!! example "What it looks like"

    ```json
    {
      "dimensions": ["orders.status"],
      "metrics": [
        {"metric": "sum(orders.order_total)", "alias": "revenue"},
        {"metric": "round(revenue / count(orders.*), 2)", "alias": "avg_order"}
      ]
    }
    ```

    | orders.status | revenue | avg_order |
    |---------------|---------|-----------|
    | cancelled | 92078.95 | 11.09 |
    | completed | 2725433.72 | 11.0 |
    | refunded | 212185.13 | 11.08 |

## The parts of an expression

- **Aggregations** turn many rows into one value: `sum(orders.order_total)`, `count(orders.*)`.
- **Names** reuse a value: a saved metric such as `orders.total_revenue`, or another metric of the query such as
  `revenue`.
- **Arithmetic and functions** combine values: `revenue / count(orders.*)`, `round(x, 2)`.
- **Options** tune an aggregation: `window=` reads a trailing period, `partition_by=` totals over fewer dimensions
  and `FILTER (WHERE …)` keeps only some rows.
- **Transforms** read a metric's values in other rows of the result: `change`, `cumsum`, `rank`, `lag`.
- **Conditionals** choose between values: `CASE WHEN … END` and `iif`.

The parts nest: `round(change_pct(revenue) * 100, 1)`. Every field name starts with its dataset, as in
[queries](queries.md).

## Examples

Every example runs on the bundled demo (`slayer datasources create demo --ingest`).

### Change from the previous month

`change` is this month's value minus last month's. `change_pct` divides that by last month's value.

```json
{
  "metrics": [
    {"metric": "sum(orders.order_total)", "alias": "revenue"},
    {"metric": "change(revenue)", "alias": "change"},
    {"metric": "change_pct(revenue)", "alias": "growth"}
  ],
  "time_dimensions": [
    {"field": "orders.ordered_at", "granularity": "month", "date_range": "last 3 months"}
  ]
}
```

It returns rows like these. Your months and numbers depend on the day you built the demo.

| orders.ordered_at | revenue | change | growth |
|-------------------|---------|--------|--------|
| 2026-09-01 | 237808.85 | 27607.83 | 0.131 |
| 2026-10-01 | 204491.65 | -33317.2 | -0.140 |
| 2026-11-01 | 207829.19 | 3337.54 | 0.016 |

September's change reads August's revenue, which is outside the range.

### Running total

`cumsum` adds up the values so far.

```json
{
  "metrics": [
    {"metric": "sum(orders.order_total)", "alias": "revenue"},
    {"metric": "cumsum(revenue)", "alias": "running_total"}
  ],
  "time_dimensions": [
    {"field": "orders.ordered_at", "granularity": "month", "date_range": "last 6 months"}
  ]
}
```

### Same month last year

`time_shift` reads the value from another period, here one year back.

```json
{
  "metrics": [
    {"metric": "sum(orders.order_total)", "alias": "revenue"},
    {"metric": "time_shift(revenue, -1, 'year')", "alias": "revenue_last_year"}
  ],
  "time_dimensions": [
    {"field": "orders.ordered_at", "granularity": "month", "date_range": "last 6 months"}
  ]
}
```

### Last 90 days

`window=` makes an aggregation read a trailing period. Each month's `revenue_90d` sums the 90 days that end with that
month.

```json
{
  "metrics": [
    {"metric": "sum(orders.order_total)", "alias": "revenue"},
    {"metric": "sum(orders.order_total, window='90d')", "alias": "revenue_90d"}
  ],
  "time_dimensions": [
    {"field": "orders.ordered_at", "granularity": "month", "date_range": "last 6 months"}
  ]
}
```

### Share of a total

`partition_by=` totals over fewer dimensions. `region_revenue` is the region's total, repeated on each store's row.

```json
{
  "population": "orders",
  "dimensions": ["stores.regions.name", "stores.name"],
  "metrics": [
    {"metric": "sum(orders.order_total)", "alias": "store_revenue"},
    {"metric": "sum(orders.order_total, partition_by=stores.regions.name)", "alias": "region_revenue"},
    {"metric": "store_revenue / region_revenue", "alias": "share_of_region"}
  ]
}
```

### Top 5 customers

`rank` numbers the rows by a value. A filter on the rank keeps the top five.

```json
{
  "dimensions": ["customers.name"],
  "metrics": [
    {"metric": "sum(orders.order_total)", "alias": "revenue"},
    {"metric": "rank(revenue, direction='desc')", "alias": "position"}
  ],
  "filters": "position <= 5",
  "order": [{"field": "position"}]
}
```

| customers.name | revenue | position |
|----------------|---------|----------|
| Theodore Anderson | 9319.34 | 1 |
| Rhonda Gomez | 9303.37 | 2 |
| Joshua Wells | 9087.15 | 3 |
| Shane Yates | 8971.6 | 4 |
| Angela Huffman | 8393.82 | 5 |

### Count only some rows

<a id="expression-aggregation"></a>An aggregation can read a calculation on each row. A comparison counts as 1 or 0,
so `sum(orders.order_total > 20)` counts the orders above 20.

<a id="filtered-aggregation-filter-where"></a>`FILTER (WHERE …)` makes an aggregation read only the rows that match.

```json
{
  "dimensions": ["stores.name"],
  "metrics": [
    {"metric": "sum(orders.order_total - orders.tax_paid)", "alias": "net"},
    {"metric": "sum(orders.order_total > 20)", "alias": "large_orders"},
    {"metric": "count(orders.*) FILTER (WHERE orders.status = 'refunded')", "alias": "refunds"}
  ]
}
```

### Average of group totals

An aggregation around another aggregation works on the group totals. This is each region's average revenue per store.

```json
{
  "dimensions": ["stores.regions.name"],
  "metrics": [
    {
      "metric": "avg(sum(orders.order_total, partition_by=[stores.name, stores.regions.name]))",
      "alias": "avg_store_revenue"
    }
  ]
}
```

### Label each store

`CASE` and `iif` choose a value by a condition.

```json
{
  "dimensions": ["stores.name"],
  "metrics": [
    {"metric": "CASE WHEN sum(orders.order_total) >= 500000 THEN 'large' ELSE 'small' END", "alias": "size"},
    {"metric": "iif(count(orders.*) > 30000, 1, 0)", "alias": "busy"}
  ]
}
```

### Number each store's orders

SQL's `OVER` syntax works too. With no aggregation inside, it numbers the dataset's rows, so you use it as a
dimension.

```json
{
  "distinct_dimension_values": false,
  "dimensions": [
    "orders.id",
    {"field": "ROW_NUMBER() OVER (PARTITION BY orders.store_id ORDER BY orders.ordered_at)", "alias": "n"}
  ],
  "filters": "orders.order_total > 100",
  "limit": 5
}
```

To save an expression under a name, add it to a dataset's [metrics](datasets.md#metrics).

## Reference

### What an expression can contain

| Element | Example |
|---------|---------|
| Aggregation of a field | `sum(orders.order_total)` |
| Row count | `count(orders.*)` |
| [Saved metric](datasets.md#metrics-named-expressions) | `orders.total_revenue` |
| Another metric of the same query, by name | `revenue` |
| Number or string | `100`, `'completed'` |
| Arithmetic | `sum(orders.order_total) / count(orders.*)` |
| [Scalar function](#scalar-functions) | `round(sum(orders.order_total), 2)` |
| [Conditional](#conditionals-case-when-iif) | `CASE WHEN … THEN … ELSE … END` |
| [Transform](#transform-functions) | `change(sum(orders.order_total))` |
| [SQL window function](#sql-window-functions-over) | `RANK() OVER (ORDER BY sum(orders.order_total) DESC)` |

Outside an aggregation, a metric can read a field only if that field is a dimension of the query.
It can also read a field the dimensions fix to one value, such as an employee's name when you group by the employee
number.

Without an `alias`, the column is named after the expression. `sum(orders.order_total)` becomes
`orders.order_total_sum`.

### Aggregations

| Aggregation | What it returns |
|-------------|-----------------|
| `sum(x)`, `avg(x)`, `min(x)`, `max(x)` | The sum, average, smallest or largest value. |
| `count(x)` | The number of non-null values. `count(orders.*)` counts rows. |
| `count_distinct(x)` | The number of distinct non-null values. Same as `count(distinct x)`. |
| `count_distinct_approx(x)` | An approximate number of distinct values. |
| `sum_distinct(x)`, `avg_distinct(x)` | The sum or average of the distinct values. |
| `median(x)` | The median. |
| `percentile(x, p=0.9)` | The percentile at fraction `p`, interpolated. |
| `percentile_disc(x, p=0.9)` | A value from the data, at the percentile `p`. |
| `percentile_approx(x, p=0.9)` | An approximate percentile. |
| `stddev_samp(x)`, `stddev_pop(x)` | The sample or population standard deviation. |
| `var_samp(x)`, `var_pop(x)` | The sample or population variance. |
| `weighted_avg(x, weight=w)` | The average of `x`, weighted by `w`. |
| `corr(x, other=y)` | The correlation of `x` with `y`. |
| `covar_samp(x, other=y)`, `covar_pop(x, other=y)` | The sample or population covariance of `x` with `y`. |
| `first(x)`, `last(x)` | The value in the earliest or latest row. See [`first` and `last`](datasets.md#the-first-and-last-aggregations). |
| `collect(x)` | The distinct values as a sorted list. See [List fields](filters.md#list-fields). |
| `ARRAY_AGG(x ORDER BY y)` | Every value as a list, NULLs included. |

`stddev` means `stddev_samp`. `var` and `variance` mean `var_samp`.

Over no rows, the `count` aggregations return 0 and `collect` returns `[]`. The others return NULL.

A dataset can add [its own aggregations](datasets.md#custom-aggregations), which you call the same way. A field can
limit the aggregations it accepts: see [Aggregation eligibility](datasets.md#aggregation-eligibility).

### Aggregation arguments

| Argument | Works with | What it does |
|----------|------------|--------------|
| First argument | Every aggregation | The value: a field, or a calculation on one row. `orders.*` works with `count` only. |
| `p=` | The percentiles | The fraction, from 0 to 1. |
| `weight=` | `weighted_avg` | The weight: a field or a calculation on one row. |
| `other=` | `corr`, `covar_samp`, `covar_pop` | The second value: a field or a calculation on one row. |
| Second argument | `first`, `last` | What to order by, such as `orders.ordered_at`. Default: the query's date, then the dataset's `default_time_dimension`. |
| `window='90d'` | Every aggregation | Reads a trailing period. See [Windowed aggregations](#windowed-aggregations). |
| `partition_by=` | Every aggregation | Totals over fewer dimensions. See [`partition_by=`](#aggregate-at-a-coarser-grain-partition_by). |
| `FILTER (WHERE c)` | Every aggregation | Written after the call. Reads only the rows where `c` holds. |

`p`, `weight` and `other` are required unless the dataset sets a default. You can also pass them by position:
`percentile(orders.order_total, 0.9)`.

`FILTER (WHERE c)` can also follow a saved metric or an expression in brackets. It then applies to every aggregation
inside: `(sum(orders.order_total) / count(orders.*)) FILTER (WHERE orders.status = 'completed')`.

Over an aggregation, `first` and `last` pick a value by time bucket. `first(revenue)` is the revenue of the first
bucket, repeated on every row.

### Windowed aggregations

`window=` takes a quoted length of time: a number and a unit, such as `'90d'`. Units can combine, as in `'1y2m'`.

| Unit | Meaning |
|------|---------|
| `y` | Years |
| `m` | Months |
| `w` | Weeks |
| `d` | Days |
| `h` | Hours |
| `min` | Minutes |
| `s` | Seconds |

For each time bucket, the aggregation reads the period that ends when the bucket ends. The period can be longer or
shorter than the bucket. The query needs a time dimension.

A windowed aggregation works wherever an aggregation does, including inside a transform, a filter or `order`.

### Aggregate at a coarser grain (`partition_by=`)

`partition_by=` lists the dimensions to total over. The value repeats on every row of the group.

| Value | Result |
|-------|--------|
| `partition_by=stores.name` | One value per store. |
| `partition_by=[stores.name, orders.status]` | One value per combination. |
| `partition_by=[]` | The grand total. |
| `partition_by=orders.ordered_at` | One value per bucket of that time dimension. |
| `partition_by=stores.*` | One value per row of the dataset, by its primary key, which can be a `hidden` field. |

A key can also be a calculation or a [name of the query](queries.md#names-in-a-query). Each key must be a dimension
of the query, or have one value per row, such as a store's region when you group by store.

Keys can be finer than the query's dimensions in two places: a [re-aggregation](#re-aggregation-aggregate-over-an-attached-value)
and a [dimension computed from an aggregate](queries.md#grouping-by-an-expression-over-an-aggregate).

Filters on fields apply before the total. Filters on metrics, `limit` and `offset` only remove rows. They never change
the total.

An aggregation's own argument can use `partition_by=`. `sum(orders.order_total > avg(orders.order_total,
partition_by=[]))` counts the orders above the overall average.

#### Relative partitions (`plus(…)` / `except(…)`)

`partition_by=plus(k, …)` adds keys to the grain around the aggregation, and `partition_by=except(k, …)` removes
them. That grain is the enclosing aggregation's, or the query's dimensions at the top. One saved metric then fits
every query.

| Example | What it returns |
|---------|-----------------|
| `avg(sum(orders.amount, partition_by=plus(orders.customer_id)))` | The average customer total in each row of the result. |
| `sum(orders.amount, partition_by=except(orders.ordered_at))` | The total over every dimension except the time bucket. |

- A time field removes every bucket of it. A bucket removes only itself.
- `except` removes only the keys it names, never keys they determine.
- A key already in the grain (`plus`), or not in it (`except`), changes nothing. It must still exist.
- The relative form is the whole `partition_by=` value, with at least one key.
- `rank`, `dense_rank`, `percent_rank`, `ntile` and a window's `PARTITION BY` take it too, unless the window reads
  the dataset's rows.
- A top-level dimension aggregate has no grain around it, so it needs an absolute `partition_by=`.

### Re-aggregation (aggregate over an attached value)

`outer(inner(x, partition_by=[…]))` computes `inner` once per group, then `outer` over those values. List the query's
dimensions among the keys, plus the finer ones.

Each group counts once, whatever its size. `avg(sum(…))` is the average group total, not a per-row average.

The inner aggregation can be `first` or `last`. `sum(last(orders.order_total, partition_by=[orders.customer_id,
stores.name]))` adds up each customer's latest order at each store.

#### Finer and filled inner levels

The inner key can be a time bucket finer than the query's. By month, `avg(sum(orders.amount,
partition_by=plus(date_trunc('day', orders.ordered_at))))` is the average daily revenue over the days with orders.

A **filled** inner level counts the empty cells too. Two kinds of key fill:

| Key | The cells it fills |
|-----|--------------------|
| A [time spine](time.md#time-spine) bucket, such as `date_trunc('day', time_spine.timestamp)` | Every bucket from the spine's start to its end. |
| `fill(k, V)` | Every distinct non-NULL value of the field `V`, from a dataset or a stage. Filters on `V`'s dataset, and on datasets it reaches many-to-one, apply. |
| `fill(k)` | Every distinct non-NULL value of `k` over its dataset's rows. `k` can be any row-level expression. |

`avg(coalesce(sum(orders.amount, partition_by=plus(fill(orders.customer_id, customers.id))), 0))` averages the
customer totals, a customer without orders counting as 0. An empty cell gets the inner aggregation's empty value: 0 for counts, `[]` for `collect`, NULL
otherwise. A fill changes the metric's value, never the result's rows.

To return every value as a row, write `fill` in the query's dimensions instead: see
[List every value as a row](queries.md#list-every-value-as-a-row).

### Operators

| Operator | What it does |
|----------|--------------|
| `+`, `-`, `*` | Add, subtract, multiply. |
| `/` | Divide. `5 / 2` is `2.5`. Division by zero gives NULL. |
| `**` | Power. |
| `%` | Remainder. It has the sign of the left side. |

Precedence, tightest first: `::`, `**`, unary `-` and `+`, `*` `/` `%`, `+` `-`, `||` `->` `->>`, comparisons, `NOT`,
`AND`, `OR`. [Filters](filters.md#comparison-operators) lists the comparisons.

### Transform functions

A transform reads a metric's values in other rows of the result.

| Transform | What it returns |
|-----------|-----------------|
| `cumsum(x)` | The running total of `x` over time. |
| `change(x)` | `x` minus its value in the previous time bucket. |
| `change_pct(x)` | That change divided by the previous value. NULL if the previous value is 0 or missing. |
| `time_shift(x, periods)` | `x` from `periods` buckets away. Negative is back, positive is ahead. |
| `time_shift(x, periods, granularity)` | `x` from `periods` of `granularity` away, such as `-1, 'year'`. |
| `lag(x, periods)` | `x` from `periods` rows back. Default 1. |
| `lead(x, periods)` | `x` from `periods` rows ahead. Default 1. |
| `consecutive_periods(condition)` | How many buckets in a row, up to this one, the condition holds. 0 if it does not. |
| `rank(x, direction=…)` | The row's position by `x`. Ties share a position, then one is skipped: 1, 1, 3. |
| `dense_rank(x, direction=…)` | The same, with no gap after ties: 1, 1, 2. |
| `percent_rank(x)` | The relative position, from 0 for the lowest value to 1. |
| `ntile(x, n=…)` | The group number, from 1 to `n`, after splitting the rows into `n` equal groups. Group 1 has the lowest values. |
| `rank(order_by=[desc(x), asc(y)])` | The position by several values in turn. Each later value breaks ties in the ones before. |

| Keyword | Works with | What it does |
|---------|------------|--------------|
| `periods=` | `time_shift`, `lag`, `lead` | A whole number. Required for `time_shift`. |
| `granularity=` | `time_shift` | The unit of the shift. Default: the query's granularity. |
| `direction=` | `rank`, `dense_rank`, `percent_rank`, `ntile` | `'desc'` puts the highest value first, `'asc'` the lowest. Required for `rank` and `dense_rank`. Default `'asc'` for the others. |
| `order_by=` | `rank`, `dense_rank`, `percent_rank`, `ntile` | A list of values, each in `asc(…)` or `desc(…)`. Use it instead of `x` and `direction=`. |
| `n=` | `ntile` | Required. The number of groups. |
| `partition_by=` | `rank`, `dense_rank`, `percent_rank`, `ntile` | Ranks within each group instead of across the result. |

You can pass `periods` and `granularity` by position. `direction=` also takes `'descending'` and `'ascending'`.

`cumsum`, `change`, `change_pct`, `time_shift`, `lag`, `lead` and `consecutive_periods` follow time. The query needs a
time dimension. With several, set the query's `main_time_dimension`.

Over an inner level with a finer time bucket, the transform steps along that bucket. By month,
`max(change(coalesce(sum(orders.amount, partition_by=plus(date_trunc('day', time_spine.timestamp))), 0)))` steps by
day. With a time dimension, the bucket must be on its field. With none, the operand must have only one time field,
and that field supplies the steps.

These time transforms run once per group of the other dimensions. Grouped by `orders.status`, `cumsum` keeps one
running total per status.

The ranks need no time dimension. A row whose value is NULL gets a NULL rank.

### SQL window functions (`OVER`)

You can write SQL window syntax:
`function(args) OVER ([PARTITION BY …] [ORDER BY … [ASC|DESC] [NULLS FIRST|LAST]] [ROWS|RANGE frame])`.

| Kind | Functions |
|------|-----------|
| Ranking | `ROW_NUMBER`, `RANK`, `DENSE_RANK`, `PERCENT_RANK`, `CUME_DIST`, `NTILE(n)` |
| Offset | `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, `NTH_VALUE` |
| Aggregate | `SUM`, `COUNT`, `AVG`, `MIN`, `MAX`, `STDDEV`, `STDDEV_SAMP`, `STDDEV_POP`, `VARIANCE`, `VAR_SAMP`, `VAR_POP`, `MEDIAN`, `PERCENTILE_CONT`. `FILTER (WHERE …)` works with them. |

With an aggregation inside, the window runs over the rows of the result, like a transform. Grouped by `stores.name`,
`RANK() OVER (ORDER BY sum(orders.order_total) DESC)` ranks the stores by revenue.

With no aggregation inside, it runs over the dataset's rows, after filters on fields. Use it as a dimension or in a
[filter](filters.md#window-functions-in-filters).

Without `NULLS FIRST` or `NULLS LAST`, NULL sorts as the largest value. `COUNT(DISTINCT …)`, `MEDIAN` and
`PERCENTILE_CONT` with `OVER` run only on some databases. See [Database support](../database-support.md#window-functions).

### Conditionals (`CASE WHEN` / `iif`)

| Form | Example |
|------|---------|
| `CASE WHEN … THEN … END` | `CASE WHEN sum(orders.order_total) >= 500000 THEN 'large' ELSE 'small' END` |
| `CASE x WHEN … THEN … END` | `sum(CASE orders.status WHEN 'completed' THEN 1 ELSE 0 END)` |
| `iif(condition, then, otherwise)` | `iif(count(orders.*) > 30000, 1, 0)` |

Without an `ELSE`, a row that matches no branch gets NULL. All branches must return the same kind of value.

### Scalar functions

A scalar function works on one value, such as `round(x, 2)`. It can wrap an aggregation or any other part of an
expression.

Math, text and date functions are in the [portable function library](references.md#the-portable-function-library).
Functions outside the library are not accepted. A value a function cannot take, such as a field value of 0 in `ln`,
gives NULL.

## Worth knowing

- **Transforms are computed before filters on metrics.** A filter removes rows but does not renumber the ranks of the
  rest. `lag` can still read a removed row.
- **A date range does not limit what `change`, `time_shift` and `window=` read.** The first month's `change` uses the
  month before the range. See [Time](time.md#time-bounds-do-not-clip-the-window).
- **`lag` and `lead` step by row, `time_shift` by calendar.** `lag` sees only the result's rows, so the first row
  gets NULL and a month with no data is skipped.
- **Time transforms restart for each group. Ranks do not**, unless you give them `partition_by=`.

## See also

- [Queries](queries.md): where metrics go.
- [Datasets](datasets.md#metrics): saving an expression as a metric.
- [Filters](filters.md): the same language in conditions.
- [SQL and query expressions](references.md): names, paths and the function library.
- [Time](time.md) and [Cross-dataset queries](cross-dataset-queries.md).
- [Aggregations notebook](https://github.com/MotleyAI/slayer/blob/main/docs/examples/07_aggregations/aggregations_nb.ipynb): every aggregation, run from Python.
