# Expressions

An expression is the string that defines a metric. It is an aggregation of a field, or arithmetic, functions and
transforms over aggregations. SLayer compiles it to SQL, so everything runs in the database. Filters are written in
the same language; see [Filters](filters.md#filters).

```json
{
  "population": "orders",
  "dimensions": ["orders.status"],
  "metrics": [
    "sum(orders.order_total)",
    {"metric": "sum(orders.order_total) / count(orders.*)", "alias": "avg_order"}
  ]
}
```

`sum(orders.order_total)` aggregates a field and `count(orders.*)` counts rows. The second metric divides one by the
other, and its `alias` names the result. Every reference starts with its dataset and can follow relationships into
other datasets; see [Cross-dataset metrics](cross-dataset-queries.md#cross-dataset-metrics).

## Examples

Every example runs on the bundled demo (`slayer datasources create demo --ingest`).

### Change from the previous period

`change` subtracts the previous bucket's value. `change_pct` divides that difference by the previous value.

```json
{
  "population": "orders",
  "metrics": [
    {"metric": "sum(orders.order_total)", "alias": "revenue"},
    {"metric": "change(revenue)", "alias": "change"},
    {"metric": "change_pct(revenue)", "alias": "growth"}
  ],
  "time_dimensions": [
    {"field": "orders.ordered_at", "granularity": "month", "date_range": "last 6 months"}
  ]
}
```

### Running total

```json
{
  "population": "orders",
  "metrics": [
    "sum(orders.order_total)",
    {"metric": "cumsum(sum(orders.order_total))", "alias": "running_total"}
  ],
  "time_dimensions": [
    {"field": "orders.ordered_at", "granularity": "month", "date_range": "last 6 months"}
  ]
}
```

### Same period last year

`time_shift` reads the value from another time bucket, here the same month one year back.

```json
{
  "population": "orders",
  "metrics": [
    {"metric": "sum(orders.order_total)", "alias": "revenue"},
    {"metric": "time_shift(revenue, -1, 'year')", "alias": "revenue_last_year"}
  ],
  "time_dimensions": [
    {"field": "orders.ordered_at", "granularity": "month", "date_range": "last 6 months"}
  ]
}
```

### Trailing window

`window=` makes an aggregation read a trailing period. Each month's `revenue_90d` sums the orders of the 90 days
that end with that month.

```json
{
  "population": "orders",
  "metrics": [
    "sum(orders.order_total)",
    {"metric": "sum(orders.order_total, window='90d')", "alias": "revenue_90d"}
  ],
  "time_dimensions": [
    {"field": "orders.ordered_at", "granularity": "month", "date_range": "last 6 months"}
  ]
}
```

### Share of a total

`partition_by=` computes an aggregation over fewer dimensions than the query has. `region_revenue` is the region's
total, repeated on each of its store rows.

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

### Rank and top N

`rank` numbers the rows by a value. A filter on the rank keeps the top rows.

```json
{
  "population": "orders",
  "dimensions": ["customers.name"],
  "metrics": [
    {"metric": "sum(orders.order_total)", "alias": "revenue"},
    {"metric": "rank(revenue, direction='desc')", "alias": "position"}
  ],
  "filters": "position <= 5",
  "order": [{"field": "position"}]
}
```

### Aggregate an expression, or only some rows

<a id="expression-aggregation"></a>An aggregation can read an expression over a row's fields instead of one field. A
comparison aggregates as 1 or 0, so `sum(orders.order_total > 20)` counts the orders above 20.

<a id="filtered-aggregation-filter-where"></a>`FILTER (WHERE …)` makes an aggregation read only the rows that pass
a condition.

```json
{
  "population": "orders",
  "dimensions": ["stores.name"],
  "metrics": [
    {"metric": "sum(orders.order_total - orders.tax_paid)", "alias": "net"},
    {"metric": "sum(orders.order_total > 20)", "alias": "large_orders"},
    {"metric": "count(orders.*) FILTER (WHERE orders.status = 'refunded')", "alias": "refunds"}
  ]
}
```

### Average of group totals

Wrapping an aggregation that has `partition_by=` in a second aggregation aggregates the group values, not the rows.
This returns each region's average revenue per store.

```json
{
  "population": "orders",
  "dimensions": ["stores.regions.name"],
  "metrics": [
    {
      "metric": "avg(sum(orders.order_total, partition_by=[stores.name, stores.regions.name]))",
      "alias": "avg_store_revenue"
    }
  ]
}
```

### First and last period

<a id="first-and-last-over-an-aggregate"></a>Over an aggregation, `first` and `last` pick the value of the earliest
or latest time bucket. This returns each month's revenue with the first and the last month's revenue on every row.

```json
{
  "population": "orders",
  "metrics": [
    {"metric": "sum(orders.order_total)", "alias": "revenue"},
    {"metric": "first(revenue)", "alias": "first_month"},
    {"metric": "last(revenue)", "alias": "last_month"}
  ],
  "time_dimensions": [
    {"field": "orders.ordered_at", "granularity": "month", "date_range": "last 6 months"}
  ]
}
```

## Reference

### What an expression can contain

| Element | Example |
|---------|---------|
| Aggregation of a field | `sum(orders.order_total)` |
| Row count | `count(orders.*)` |
| [Saved metric](datasets.md#metrics-named-expressions) of a dataset | `orders.total_revenue`, or `AGG(orders.total_revenue)` |
| Name of another entry in the same query | `revenue` |
| Number or string literal | `100`, `'completed'` |
| Arithmetic | `sum(orders.order_total) / count(orders.*)` |
| Scalar function | `round(sum(orders.order_total), 2)` |
| Conditional | `CASE WHEN … THEN … ELSE … END` |
| Transform | `change(sum(orders.order_total))` |
| SQL window function | `RANK() OVER (ORDER BY sum(orders.order_total) DESC)` |

These combine and nest: `cumsum(orders.total_revenue)`, `round(change_pct(revenue) * 100, 1)`,
`last(change(revenue))`. Outside an aggregation, a metric can read a field only when that field is a dimension of
the query.

Without an `alias`, the result column is named after the expression: `sum(orders.order_total) / count(orders.*)`
returns as `orders.order_total_sum_count`.

### Aggregations

| Aggregation | What it returns |
|-------------|-----------------|
| `sum(x)`, `avg(x)`, `min(x)`, `max(x)` | Sum, average, smallest and largest value. |
| `count(x)` | Number of non-null values. `count(orders.*)` counts rows. |
| `count_distinct(x)` | Number of distinct non-null values. `count(distinct x)` is the same. |
| `count_distinct_approx(x)` | Approximate number of distinct non-null values. |
| `sum_distinct(x)`, `avg_distinct(x)` | Sum and average of the distinct values. |
| `median(x)` | Median. |
| `percentile(x, p=0.9)` | Continuous percentile at the fraction `p`. |
| `percentile_disc(x, p=0.9)` | The observed value at the percentile `p`. |
| `percentile_approx(x, p=0.9)` | Approximate percentile at the fraction `p`. |
| `stddev_samp(x)`, `stddev_pop(x)` | Sample and population standard deviation. |
| `var_samp(x)`, `var_pop(x)` | Sample and population variance. |
| `weighted_avg(x, weight=w)` | Average of `x`, weighted by `w`. |
| `corr(x, other=y)` | Correlation of `x` with `y`. |
| `covar_samp(x, other=y)`, `covar_pop(x, other=y)` | Sample and population covariance of `x` with `y`. |
| `first(x)`, `last(x)` | The value in the earliest or latest row, by time. See [`first` and `last`](datasets.md#the-first-and-last-aggregations). |
| `collect(x)` | The distinct values as a sorted list. See [List fields](filters.md#list-fields). |
| `ARRAY_AGG(x ORDER BY y)` | SQL's `ARRAY_AGG`: every value as a list, NULLs kept. |

`stddev` means `stddev_samp`, and `var` and `variance` mean `var_samp`. A dataset can define
[its own aggregations](datasets.md), which are called the same way. A field can limit the aggregations it accepts;
see [Aggregation eligibility](datasets.md#aggregation-eligibility).

An aggregation over no rows returns 0 for the `count` aggregations, `[]` for `collect`, and NULL for the others.

### Aggregation arguments

| Argument | Applies to | What it does |
|----------|------------|--------------|
| first argument | every aggregation | The value to aggregate: a field, or an expression over fields of its dataset and of datasets that dataset reaches through to-one relationships. `dataset.*` is for `count` only. |
| `p=` | `percentile`, `percentile_disc`, `percentile_approx` | The fraction, a number from 0 to 1. |
| `weight=` | `weighted_avg` | The weight: a field or a row-level expression. |
| `other=` | `corr`, `covar_samp`, `covar_pop` | The second value: a field or a row-level expression. |
| second argument | `first`, `last` | The value to rank by, as in `last(orders.order_total, orders.ordered_at)`. Default: time. |
| `window='90d'` | every aggregation | Aggregates a trailing period. See [Windowed aggregations](#windowed-aggregations). |
| `partition_by=` | every aggregation | Aggregates over fewer dimensions. See [`partition_by=`](#aggregate-at-a-coarser-grain-partition_by). |
| `FILTER (WHERE c)` | every aggregation | Written after the call. Aggregates only the rows where the row-level condition `c` holds. |

`p`, `weight` and `other` are required, unless the dataset sets a default for them. They can also be passed by
position: `percentile(orders.order_total, 0.9)`.

`FILTER (WHERE c)` can also follow a saved metric or a parenthesised expression. It then applies to every
aggregation inside: `(sum(orders.order_total) / count(orders.*)) FILTER (WHERE orders.status = 'completed')`.

Over an aggregation, the ranking value of `first` and `last` can be another aggregation:
`last(sum(orders.order_total), count(orders.*), partition_by=stores.regions.name)` is the revenue of each region's
busiest store.

### Windowed aggregations

`window=` takes a quoted duration: a whole number and a unit, or several in a row, such as `'90d'`, `'6h'` or
`'1y2m'`.

| Unit | Meaning |
|------|---------|
| `y` | years |
| `m` | months |
| `w` | weeks |
| `d` | days |
| `h` | hours |
| `min` | minutes |
| `s` | seconds |

For each time bucket, the aggregation reads the rows of the period that ends when the bucket ends. The window is
measured on the raw timestamps, so it can be longer or shorter than the bucket. The query needs a time dimension.
A windowed aggregation works wherever an aggregation does, including inside a transform, a filter and `order`.

### Aggregate at a coarser grain (`partition_by=`)

`partition_by=` names the dimensions to aggregate over. The value repeats on every finer row.

| Value | Result |
|-------|--------|
| `partition_by=stores.name` | One value per store. |
| `partition_by=[stores.name, orders.status]` | One value per combination. |
| `partition_by=[]` | The grand total. |
| `partition_by=orders.ordered_at` | One value per bucket of that time dimension. |
| `partition_by=stores.*` | One value per row of the dataset, by its primary key. |

A key can also be a row-level expression or a [name of the query](queries.md#names-in-a-query). In a metric, each
key must be a dimension of the query or a value that the dimensions determine. The keys can be finer than the
query's dimensions in two places: inside a [re-aggregation](#re-aggregation-aggregate-over-an-attached-value), and
in a [dimension computed from an aggregate](queries.md#grouping-by-an-expression-over-an-aggregate).

The query's filters on rows apply before the aggregation. Filters on metrics, `limit` and `offset` change which
rows are returned and never change the total.

An expression can mix aggregations with different `partition_by=` keys. An aggregation's own argument can read one
too: `sum(orders.order_total > avg(orders.order_total, partition_by=[]))` counts the orders above the overall
average.

### Re-aggregation (aggregate over an attached value)

`outer(inner(x, partition_by=[…]))` first computes `inner` once per combination of the keys, then applies `outer`
to those values. List the query's dimensions among the keys, plus the finer ones. The result is an unweighted
aggregate of the groups: `avg(sum(…))` is the average group total, not a per-row average.

The outer aggregation takes `window=`, `partition_by=` and `FILTER (WHERE …)` like any other. The inner one can be
a `first` or `last`: `sum(last(orders.order_total, partition_by=[orders.customer_id, stores.name]))` adds up each
customer's latest order per store.

### Operators

| Operator | What it does |
|----------|--------------|
| `+`, `-`, `*` | Add, subtract, multiply. |
| `/` | Divide. The result is not truncated: `5 / 2` is `2.5`. Division by zero is NULL. |
| `**` | Power. |
| `%` | Remainder. It takes the sign of the left operand. |

Precedence, tightest first: `::`, `**`, unary `-` and `+`, `*` `/` `%`, `+` `-`, `||` `->` `->>`, comparisons, `NOT`,
`AND`, `OR`. [Filters](filters.md#comparison-operators) lists the comparison operators.

### Transform functions

A transform computes a value from a metric's values in other rows of the result.

| Transform | What it returns |
|-----------|-----------------|
| `cumsum(x)` | Running total of `x` over time. |
| `change(x)` | `x` minus its value in the previous time bucket. |
| `change_pct(x)` | That change divided by the previous value. NULL when the previous value is 0 or missing. |
| `time_shift(x, periods)` | `x` from the bucket `periods` buckets away. Negative is back, positive is ahead. |
| `time_shift(x, periods, granularity)` | `x` from the bucket that is `periods` of `granularity` away, such as `-1, 'year'`. |
| `lag(x, periods)` | `x` from `periods` rows back. `periods` defaults to 1. |
| `lead(x, periods)` | `x` from `periods` rows ahead. `periods` defaults to 1. |
| `consecutive_periods(condition)` | The number of buckets in a row, ending with this one, where `condition` holds. 0 when it does not. A bucket missing from the result ends the run. |
| `rank(x, direction=…)` | Position of the row by `x`. Ties share a position and the next one is skipped: 1, 1, 3. |
| `dense_rank(x, direction=…)` | The same, without gaps after ties: 1, 1, 2. |
| `percent_rank(x)` | Relative position from 0 to 1. The lowest value is 0. |
| `ntile(x, n=…)` | The number of the bucket, from 1 to `n`, when the rows are split into `n` equal groups. Bucket 1 holds the lowest values. |

| Keyword | Applies to | What it does |
|---------|------------|--------------|
| `periods=` | `time_shift` (required), `lag`, `lead` | A whole number. Also accepted by position. |
| `granularity=` | `time_shift` | The unit of the shift. Default: the query's granularity. Also accepted by position. |
| `direction=` | `rank`, `dense_rank` | Required. `'desc'` gives the highest value position 1, `'asc'` the lowest. `'descending'` and `'ascending'` also work. |
| `n=` | `ntile` | Required. A positive whole number. |
| `partition_by=` | `rank`, `dense_rank`, `percent_rank`, `ntile` | Ranks within each group instead of across the whole result. Takes the same keys as an aggregation's `partition_by=`. |

`cumsum`, `change`, `change_pct`, `time_shift`, `lag`, `lead` and `consecutive_periods` follow time. The query needs
a time dimension. When it has several, set the query's `main_time_dimension`. These transforms run separately for
each combination of the query's other dimensions: grouped by `orders.status`, `cumsum` keeps one total per status.

`rank`, `dense_rank`, `percent_rank` and `ntile` need no time dimension. A row whose value is NULL gets NULL, and
the other rows are ranked as if it were absent.

This example counts how many months in a row revenue has grown:

```json
{
  "population": "orders",
  "metrics": [
    {"metric": "sum(orders.order_total)", "alias": "revenue"},
    {"metric": "consecutive_periods(change(revenue) > 0)", "alias": "growth_streak"}
  ],
  "time_dimensions": [
    {"field": "orders.ordered_at", "granularity": "month", "date_range": "last 6 months"}
  ]
}
```

### SQL window functions (`OVER`)

An expression can also use SQL window syntax:
`function(args) OVER ([PARTITION BY …] [ORDER BY … [ASC|DESC] [NULLS FIRST|LAST]] [ROWS|RANGE frame])`.

| Kind | Functions |
|------|-----------|
| Ranking | `ROW_NUMBER`, `RANK`, `DENSE_RANK`, `PERCENT_RANK`, `CUME_DIST`, `NTILE(n)` |
| Offset | `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, `NTH_VALUE` |
| Aggregate | `SUM`, `COUNT`, `AVG`, `MIN`, `MAX`, `STDDEV`, `STDDEV_SAMP`, `STDDEV_POP`, `VARIANCE`, `VAR_SAMP`, `VAR_POP`, `MEDIAN`, `PERCENTILE_CONT`, with or without `FILTER (WHERE …)`. No other aggregation: not `first`, `last`, `collect` or a dataset's own. |

A window with an aggregation inside it works like a transform: it is computed over the rows of the result.
Dimensions that it does not name in `PARTITION BY` do not partition it. As a metric grouped by `stores.name`,
`RANK() OVER (ORDER BY sum(orders.order_total) DESC)` ranks the stores by revenue.

A window with no aggregation inside it is computed over the dataset's rows, after the query's filters on fields.
Use it as a dimension or in a [filter](filters.md#window-functions-in-filters). This numbers each store's orders
above 100 by time:

```json
{
  "population": "orders",
  "distinct_dimension_values": false,
  "dimensions": [
    "orders.id",
    {"field": "ROW_NUMBER() OVER (PARTITION BY orders.store_id ORDER BY orders.ordered_at)", "alias": "n"}
  ],
  "filters": "orders.order_total > 100",
  "limit": 5
}
```

Without `NULLS FIRST` or `NULLS LAST`, a NULL sorts as the largest value. `COUNT(DISTINCT …)`, `MEDIAN` and
`PERCENTILE_CONT` under `OVER` run only on databases that support them as window functions; see
[Database support](../database-support.md#window-functions).

### Conditionals (`CASE WHEN` / `iif`)

Any expression can branch with SQL `CASE`. `iif(condition, then, otherwise)` is the short form.

```json
{
  "population": "orders",
  "dimensions": ["stores.name"],
  "metrics": [
    {"metric": "CASE WHEN sum(orders.order_total) >= 500000 THEN 'large' ELSE 'small' END", "alias": "size"},
    {"metric": "iif(count(orders.*) > 30000, 1, 0)", "alias": "busy"}
  ]
}
```

Both forms of `CASE` work: `CASE WHEN c1 THEN v1 … END` and `CASE x WHEN v1 THEN r1 … END`. Without an `ELSE`, the
result is NULL when no branch matches. The branches must return compatible types.

### Scalar functions

A scalar function can wrap an aggregation or any other part of an expression:
`round(sum(orders.order_total) / count(orders.*), 2)`. The math functions:

| Function | What it returns |
|----------|-----------------|
| `ln(x)`, `log10(x)`, `log2(x)` | Natural, base-10 and base-2 logarithm. |
| `log(b, x)` | Logarithm of `x` to the base `b`. The base comes first. |
| `exp(x)` | `e` to the power `x`. |
| `sqrt(x)` | Square root. |
| `pow(x, n)`, `power(x, n)` | `x` to the power `n`. |
| `round(x[, digits])` | `x` rounded to `digits` decimal places. Default 0. A negative `digits` rounds left of the point. |
| `trunc(x[, digits])` | `x` cut toward zero to `digits` decimal places. Default 0. `truncate` is the same. |
| `abs(x)` | Absolute value. |
| `floor(x)`, `ceil(x)` | `x` rounded down or up to a whole number. `ceiling` is `ceil`. |
| `sign(x)` | -1, 0 or 1. |
| `mod(a, b)` | Remainder, as `a % b`. |

The other functions (text, dates, `coalesce`, `div`, `pi`, trigonometry and more) are in the
[portable function library](references.md#the-portable-function-library). A scalar function outside the library is
not accepted.

## Worth knowing

- **A date range does not limit what `time_shift`, `change`, `change_pct` and `window=` read.** They reach data
  before the first returned bucket. See [Time](time.md#time-bounds-do-not-clip-the-window).
- **`lag` and `lead` step by row, not by calendar.** They see only the returned rows, so the first row's `lag` is
  NULL. Where a period has no rows, the previous row is an earlier period. `time_shift` steps by calendar.
- **Time transforms restart for each group; ranks do not.** `rank` ranks across the whole result unless it has
  `partition_by=`.
- **A filter on a rank drops rows whose value is NULL**, because their rank is NULL.
- **Division by zero is NULL**, not an error.
