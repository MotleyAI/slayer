# SQL and query expressions

An expression is a formula written like SQL, such as `upper(status)`. You write expressions in two places: in
queries and in datasets. What changes is how you write names, and which functions you can call.

In a query, which your agent writes, an expression is a metric, a dimension or a filter. In a dataset, which you
write, it is a field, a saved metric or a filter. SLayer turns each one into SQL for your database and runs it.

In a query, every name starts with its dataset: `orders.status`. Inside a dataset, the dataset is understood, so
you write `status`.

!!! example "What it looks like"

    ```json
    {
      "dimensions": [{"field": "upper(orders.status)", "alias": "status"}],
      "metrics": ["sum(orders.order_total)"]
    }
    ```

    | status | orders.order_total_sum |
    |--------|------------------------|
    | CANCELLED | 92078.95 |
    | COMPLETED | 2725433.72 |
    | REFUNDED | 212185.13 |

    The same expression as a field of the `orders` dataset:

    ```yaml
    fields:
      - {name: status_upper, expression: "upper(status)"}
    ```

Queries, saved metrics and fields call the [portable functions](#the-portable-function-library). They give the same
result on every database. A dataset's `filters`, a field's `filter` and a field written for one database take your
database's own SQL instead.

## The parts

- **Names**: `orders.status` in a query, `status` inside a dataset.
- **Operators**: `+`, `=`, `AND`, `LIKE`, `CASE`, `CAST` and the other SQL forms.
- **Aggregations**: `sum(orders.order_total)`, `count(orders.*)`. [Expressions](expressions.md) lists them.
- **Portable functions**: math, text, dates, lists, regular expressions and JSON.
- **Database SQL**: any function your database has, in the places a dataset allows it.

## Examples

Every example runs on the bundled demo (`slayer datasources create demo --ingest`).

### Follow a relationship

A name can go through related datasets. Each step after the first is a relationship.

```json
{
  "dimensions": ["stores.regions.name"],
  "metrics": ["count(orders.*)"]
}
```

| stores.regions.name | orders._count |
|---------------------|---------------|
| Midwest | 13348 |
| Northeast | 250968 |
| West | 10849 |

### Pick one of two relationships

`loyalty_accounts` joins `customers` twice, as `customer` and as `referrer`. Name the one you want.

```json
{
  "dimensions": ["loyalty_accounts.referrer.name"],
  "metrics": ["count(loyalty_accounts.*)"]
}
```

### Call functions in a dimension and a filter

```json
{
  "dimensions": [{"field": "split_part(customers.name, ' ', 1)", "alias": "first_name"}],
  "metrics": ["count(customers.*)"],
  "filters": ["lower(customers.name) like 'a%'", "length(customers.name) > 12"]
}
```

### Work with dates

`date_part` reads a part of a date, `date_diff` counts the days between two dates, and `date_add` moves a date.

```json
{
  "dimensions": [{"field": "date_part('day_of_week', orders.ordered_at)", "alias": "weekday"}],
  "metrics": [
    {"metric": "avg(date_diff('day', stores.opened_at, orders.ordered_at))", "alias": "store_age_days"}
  ],
  "filters": ["orders.ordered_at >= date_add(current_date(), -30, 'day')"]
}
```

### Use your database's own SQL in a dataset

`dayname` is a DuckDB function, not a portable one. The `weekday` field uses it in an entry for DuckDB, and the
dataset's `filters` use it directly. The names are the table's columns.

```yaml
name: completed_orders
data_source: jaffle_shop
source: orders
primary_key: [id]
fields:
  - {name: id}
  - {name: order_total, datatype: Decimal}
  - name: weekday
    expression:
      nonportable_dialects:
        - {dialect: DUCKDB, expression: "dayname(ordered_at)"}
filters:
  - "status = 'completed'"
  - "dayname(ordered_at) <> 'Sunday'"
metrics:
  - {name: revenue, expression: "sum(order_total)"}
```

Save it with `slayer datasets create completed_orders.yaml`. Queries read it like any other dataset:

<!-- doc-check: needs-setup -->
```json
{
  "dimensions": ["completed_orders.weekday"],
  "metrics": ["completed_orders.revenue"]
}
```

## Reference

### Where each kind is written

<a id="the-two-mode-table"></a>

| Where | Functions | A bare name is |
|-------|-----------|----------------|
| A query's `metrics`, `dimensions`, `time_dimensions`, `filters`, `order` and `main_time_dimension` | Portable | An alias in the query, or a model-scoped metric. |
| A saved metric's `expression` | Portable | A field or metric of the dataset. |
| A field's `expression` | Portable | A column of the table. |
| A field's entry for one database, in `nonportable_dialects` | Your database's | A column of the table. |
| A field's `filter`, a dataset's `filters` | Your database's | A column of the table. |

A field, a field's `filter` and a dataset's `filters` work on one row, so they cannot aggregate. Database SQL cannot
use SLayer's transforms or saved metrics. Both kinds take `{variable}` placeholders: see
[Variables](filters.md#variables) and [Variables in dataset SQL](datasets.md#variables-in-dataset-sql).

### Names

<a id="dsl-mode-queries-datasetmetricexpression"></a>In a query, a name starts with a dataset.

| Name | What it reads |
|------|---------------|
| `orders.status` | A field. |
| `orders.total_revenue` | A saved metric. |
| `orders.*` | The rows, as in `count(orders.*)`. |
| `stores.regions.name` | A field through relationships. Each step is a relationship name or the dataset it leads to. |
| `revenue` | The alias of another entry in the query, or a [model-scoped metric](semantic-models.md#model-scoped-metrics). |
| `per_store.revenue` | A column of an earlier query in a [query list](saved-and-multistage-queries.md#query-lists). |
| `time_spine.timestamp` | The built-in [time spine](time.md#time-spine). |

Inside a dataset, a name with a dot reads a field. It can be a related dataset's field, such as `customers.name`, or
the dataset's own, such as `orders.status`. In a saved metric, it can also read a related dataset's metric.

- **Names match in any case.** When two names differ only in case, spell the one you want exactly.
- **Double quotes make a name, single quotes make a string**: `sum("order total")`, `'O''Brien'`. Quote any name
  that is not a plain word, such as one with a space or a dot: `customers."Full Name"`.
- **Only dots separate steps.** `__` is an ordinary part of a name.
- **A relationship works in [both directions](datasets.md#bidirectional-traversal).**
- **An aggregation reads the dataset it names.** See [Cross-dataset metrics](cross-dataset-queries.md#cross-dataset-metrics).

A result column is named after what you wrote: `sum(orders.order_total)` returns as `orders.order_total_sum`. A name
that needs quotes keeps them in the column name: `customers."Full Name"`. An `alias` replaces the name.

### Aggregation syntax

An aggregation is a function call. It is written the same way wherever an aggregation is allowed.

| Form | Example |
|------|---------|
| Field | `sum(orders.order_total)`, `count(orders.status)` |
| Row count | `count(orders.*)` |
| Row-level expression | `sum(orders.order_total - orders.tax_paid)` |
| Named argument | `percentile(orders.order_total, p=0.9)`, `weighted_avg(orders.order_total, weight=orders.subtotal)` |
| Positional argument | `percentile(orders.order_total, 0.9)` |
| Ranking value of `first` and `last` | `last(orders.order_total, orders.ordered_at)` |
| Trailing window | `sum(orders.order_total, window='90d')` |
| Coarser grain | `sum(orders.order_total, partition_by=stores.name)` |
| Row condition | `sum(orders.order_total) FILTER (WHERE orders.status = 'completed')` |
| Distinct count | `count(distinct orders.customer_id)`, the same as `count_distinct(orders.customer_id)` |

[Expressions](expressions.md) lists the aggregations and their arguments. A dataset's own aggregations are called
the same way.

Aggregation names match in any case. These spellings work too:

| Spelling | Means |
|----------|-------|
| `countD`, `countDistinct` | `count_distinct` |
| `approx_count_distinct` | `count_distinct_approx` |
| `approx_percentile`, `approx_quantile` | `percentile_approx` |

Inside a call, `name = value` is an argument when the call has a parameter called `name`. Otherwise it is a
comparison: `sum(orders.status = 'completed')` counts the completed orders.

### Operators and SQL forms

Keywords match in any case.

| Group | Forms |
|-------|-------|
| Arithmetic | `+`, `-`, `*`, `/`, `%`, `**` (power), unary `-` |
| Comparison | `=`, `<>`, `!=`, `<`, `<=`, `>`, `>=`, `[NOT] BETWEEN a AND b`, `[NOT] IN (…)`, `IS [NOT] NULL`, `IS [NOT] DISTINCT FROM`, `IS [NOT] TRUE`, `IS [NOT] FALSE` |
| Boolean | `AND`, `OR`, `NOT` |
| Text | `a \|\| b` (the same as `concat(a, b)`), `[NOT] LIKE`, `[NOT] ILIKE`, the regex operators `~`, `~*`, `!~`, `!~*` |
| JSON | `x ->> 'key'`, `x -> 'a' ->> 'b'` |
| Conditional | `CASE WHEN c THEN v … [ELSE d] END`, `CASE x WHEN v THEN r … END` |
| Cast | `CAST(x AS type)`, `TRY_CAST(x AS type)`, `x::type` |
| SQL call forms | `EXTRACT(part FROM ts)`, `POSITION(a IN b)`, `SUBSTRING(x FROM a FOR b)` |
| Literals | `'text'`, numbers, `TRUE`, `FALSE`, `NULL`, `DATE '2025-01-31'`, `TIMESTAMP '2025-01-31 10:00:00'`, `TIME '10:30:00'`, `INTERVAL '7 days'`, the list `['a', 'b']` |
| Clock keywords | `CURRENT_DATE`, `CURRENT_TIMESTAMP`, `CURRENT_TIME` |
| After a call | `FILTER (WHERE …)` after an aggregation, `OVER (…)` for a [SQL window function](expressions.md#sql-window-functions-over) |
| Comments | `--` to the end of the line, `/* … */` |

[Filters](filters.md#comparison-operators) explains the comparisons, and [Expressions](expressions.md) explains
arithmetic and `CASE`.

<a id="text-beside-a-number"></a>In a comparison or in arithmetic, text beside a number is read as a number: `'12' > 5` compares numerically. A number
function or an aggregation over text still needs a `TRY_CAST`.

### Casts

`CAST(x AS type)` and `x::type` convert a value. `TRY_CAST(x AS type)` returns NULL where `CAST` would fail. Write the
type as in SQL.

| Target type | Result |
|-------------|--------|
| `INT`, `BIGINT` and other integer types | Halves round away from zero: `CAST(2.5 AS INT)` is `3`. |
| `DECIMAL(p, s)`, `NUMERIC(p, s)` | Rounded to `s` decimal places. `DECIMAL(p)` has `s` 0. |
| `DECIMAL`, `NUMERIC`, `x::numeric` | The fraction is kept. A `Decimal` stays as it is. Any other value keeps 9 decimal places: `CAST(12.5 AS DECIMAL)` is `12.5`. |
| `DOUBLE`, `REAL` and other floating-point types | A number. |
| `TEXT`, `VARCHAR(n)` and other character types | Text. `VARCHAR(n)` keeps the first `n` characters. |
| `BOOLEAN` | A number is true when it is not zero. |
| `DATE`, `TIMESTAMP`, `TIME` | A date, a timestamp, or a [time of day](#time-of-day). |
| `T[]` | A list of `T`, on databases that have lists. Not with `TRY_CAST`. |

`TRY_CAST` needs a recent server on some databases. See [Database support](../database-support.md).

A Postgres `money` column reads as a decimal number, so `sum`, `avg` and comparisons work on it.

### The portable function library

<a id="scalar-functions-and-dialect-semantics"></a>A portable function returns the same value on every database that
runs it. Names match in any case. The [support table](../database-support.md#portable-library-support) shows which
database runs which function.

#### NULLs and conditions

| Function | Returns |
|----------|---------|
| `coalesce(a, b, …)` | The first argument that is not NULL. |
| `ifnull(a, b)` | `a`, or `b` when `a` is NULL. |
| `nullif(a, b)` | NULL when `a` equals `b`, otherwise `a`. |
| `zeroifnull(x)` | `x`, or 0 when `x` is NULL. |
| `nullifzero(x)` | `x`, or NULL when `x` is 0. |
| `iif(condition, a, b)` | `a` when the condition is true, otherwise `b`. |
| `greatest(a, b, …)`, `least(a, b, …)` | The largest or smallest argument. NULL when any argument is NULL. |

#### Math

| Function | Returns |
|----------|---------|
| `abs(x)`, `sign(x)` | The absolute value, and -1, 0 or 1. |
| `round(x[, d])` | `x` rounded to `d` decimal places, default 0. Halves round away from zero. A negative `d` rounds left of the point. |
| `trunc(x[, d])` | `x` cut toward zero to `d` decimal places, default 0. |
| `floor(x)`, `ceil(x)`, `ceiling(x)` | `x` rounded down or up to a whole number. |
| `mod(a, b)` | The remainder, with the sign of `a`. The same as `a % b`. |
| `div(a, b)` | The quotient, cut toward zero. |
| `sqrt(x)`, `cbrt(x)` | The square root and the cube root. |
| `pow(x, n)`, `power(x, n)` | `x` to the power `n`. |
| `exp(x)` | `e` to the power `x`. |
| `ln(x)`, `log10(x)`, `log2(x)` | The natural, base-10 and base-2 logarithm. |
| `log(b, x)` | The logarithm of `x` to the base `b`. `log(x)` is base 10. |
| `pi()` | π. |
| `sin(x)`, `cos(x)`, `tan(x)`, `asin(x)`, `acos(x)`, `atan(x)`, `atan2(y, x)` | Trigonometry, in radians. |
| `radians(x)`, `degrees(x)` | Degrees to radians, and radians to degrees. |

#### Text

| Function | Returns |
|----------|---------|
| `lower(s)`, `upper(s)` | `s` in lower or upper case. |
| `trim(s)`, `ltrim(s)`, `rtrim(s)` | `s` without spaces at both ends, at the start, or at the end. |
| `length(s)` | The number of characters. |
| `concat(a, b, …)` | The arguments joined. NULL when any argument is NULL. |
| `concat_ws(sep, a, b, …)` | The arguments joined with `sep` between them. NULLs are skipped. |
| `substr(s, start[, n])`, `substring(s, start[, n])` | `n` characters from position `start`, counted from 1. Without `n`, the rest of `s`. |
| `left(s, n)`, `right(s, n)` | The first or last `n` characters. A negative `n` drops characters from the other end. |
| `instr(s, sub)`, `strpos(s, sub)` | The position of `sub` in `s`, counted from 1. 0 when it is absent. |
| `replace(s, from, to)` | `s` with every `from` replaced by `to`. |
| `starts_with(s, x)`, `ends_with(s, x)`, `contains(s, x)` | Whether `s` starts with, ends with or contains `x`. |
| `lpad(s, n[, fill])`, `rpad(s, n[, fill])` | `s` padded on the left or right to `n` characters, with spaces by default. A longer `s` is cut to `n`. |
| `reverse(s)`, `repeat(s, n)` | `s` reversed, and `s` repeated `n` times. |
| `split_part(s, sep, i)` | Piece `i` of `s`, split at `sep`. A negative `i` counts from the end. |
| `chr(n)`, `ascii(s)` | The character with code point `n`, and the code point of the first character of `s`. |
| `like(s, pattern)`, `ilike(s, pattern)` | The `LIKE` and `ILIKE` operators as functions. |

#### Regular expressions

| Function | Returns |
|----------|---------|
| `regexp_like(s, p[, 'i'])` | Whether `s` has a match of `p`. The same as `s ~ p`. |
| `regexp_extract(s, p[, group])` | The first match, or its numbered group. NULL when nothing matches. |
| `regexp_replace(s, p, replacement[, 'i'])` | `s` with every match replaced. `\1` to `\9` in the replacement insert a group. |
| `regexp_count(s, p[, 'i'])` | The number of matches. |

`'i'` and `~*` ignore case. `!~` and `!~*` are the negations. A pattern is a string literal or a `{variable}`.

A pattern can use literal characters, `.`, `[…]`, `*`, `+`, `?`, `{m,n}`, `^`, `$`, `|`, groups, and `\d`, `\w`,
`\s` with their negations. Lookaround, backreferences, lazy quantifiers and `\b` are not accepted.

#### JSON

| Form | Returns |
|------|---------|
| `json_value(x, '$.a[0].b')` | One value from JSON text or a JSON column, as text. NULL when the path is missing or holds an object, an array or a JSON null. |
| `json_value(x, '$.a' RETURNING type)` | The same, converted to `INT`, `DOUBLE`, `BOOLEAN`, `DATE`, `TIMESTAMP` or `TEXT`. |
| `x -> 'a' ->> 'b'`, `x ->> '$.a.b'` | The same, as text, with arrows. A chain ends with `->>`. |
| `json_extract(x, path)`, `json_extract_scalar(x, path)` | Other spellings of `json_value`. |
| `json_extract_path_text(x, 'a', 'b')`, `jsonb_extract_path_text` | The text at a path given as separate keys, not a `$` path. |

A path is `$` followed by `.key`, `."quoted key"` and `[n]` steps.

#### Lists

| Function | Returns |
|----------|---------|
| `contains(list, x)` | Whether `x` is an element. Also `x in list` and `x = ANY(list)`. |
| `contains_any(list, ['a', 'b'])` | Whether at least one of the values is an element. |
| `contains_all(list, ['a', 'b'])` | Whether every value is an element. |
| `length(list)` | The number of distinct elements. |

`x not in list` negates `contains`. `array_contains` is another spelling of `contains`, and `cardinality` and
`array_length` of `length`. [List fields](filters.md#list-fields) shows everything else a list can do.

#### Ossie spellings

[Ossie](https://github.com/apache/ossie) is an open standard for semantic models. Its names for these functions work
too, with the same result.

| Spelling | Means |
|----------|-------|
| `IF(c, a, b)`, `IFF(c, a, b)` | `iif(c, a, b)` |
| `NVL(a, b)` | `ifnull(a, b)` |
| `NVL2(x, a, b)` | `iif(x IS NOT NULL, a, b)` |
| `STARTSWITH(s, x)`, `ENDSWITH(s, x)` | `starts_with(s, x)`, `ends_with(s, x)` |
| `CHARINDEX(sub, s)` | `instr(s, sub)` |
| `TRUNCATE(x, d)` | `trunc(x, d)` |
| `TO_DATE(s)` | `CAST(s AS DATE)` |
| `TO_TIMESTAMP(s)` | `CAST(s AS TIMESTAMP_NTZ)`, a timestamp without a time zone |
| `DATEDIFF(unit, start, end)` | `date_diff(unit, start, end)` |
| `DATEADD(unit, n, ts)` | `date_add(ts, n, unit)` |
| `TIMESTAMP_NTZ '…'` | `TIMESTAMP '…'` |

`TO_DATE` and `TO_TIMESTAMP` read ISO text. They take a format only when the text is a string literal, and only an
ISO format: `'YYYY-MM-DD'`, or `'YYYY-MM-DD HH24:MI:SS'` for `TO_TIMESTAMP`.

### Date and time functions

| Function | Returns | What it does |
|----------|---------|--------------|
| `date_part(part, ts)` | INT, or a number for `epoch` | Reads one part of a date. |
| `date_diff(unit, start, end)` | INT | Counts the unit boundaries from `start` to `end`. Negative when `end` is earlier. |
| `date_add(ts, n, unit)` | DATE or TIMESTAMP | Moves `ts` by `n` units. A day past the end of a month becomes its last day. |
| `date_trunc(unit, ts)` | DATE or TIMESTAMP | The start of the period. `unit` can be any granularity, including [custom ones](time.md#custom-granularities). |
| `current_date()` | DATE | Today. |
| `now()` | TIMESTAMP | The current timestamp. |
| `current_time()` | Time | The current [time of day](#time-of-day). |

A part or a unit is a string, in any case. `date_diff` and `date_add` take `second`, `minute`, `hour`, `day`, `week`,
`week_sunday`, `month`, `quarter` and `year`.

The parts of `date_part`:

| Part | Value |
|------|-------|
| `year`, `quarter`, `month`, `day`, `hour`, `minute`, `second` | The calendar part. |
| `week` | The ISO week number. Pair it with `iso_year`, not `year`. |
| `iso_year` | The year the ISO week belongs to. |
| `day_of_week` | Monday = 1 … Sunday = 7. |
| `dow` | Sunday = 0 … Saturday = 6. |
| `day_of_year` | The day number in the year, from 1. |
| `millisecond` | 0 … 999. |
| `epoch` | Seconds since 1970-01-01, with the fraction. |

Other spellings:

| Spelling | Means |
|----------|-------|
| `extract(part from ts)` | `date_part(part, ts)`. |
| `date_part(MONTH, ts)` | The part can be a bare word. |
| `year(ts)`, `quarter(ts)`, `month(ts)`, `week(ts)`, `day(ts)`, `hour(ts)`, `minute(ts)`, `second(ts)`, `dow(ts)` | `date_part` of that part. |
| `isodow` | `day_of_week`, as a part or a function. |
| `doy`, `dayofyear` | `day_of_year`, as a part or a function. |
| `isoyear` | `iso_year`, as a part or a function. |
| `isoweek`, `iso_week`, `weekofyear` | `week`, as a part or a function. |
| `dayofmonth`, `day_of_month` | `day`, as a part or a function. |
| `dayofweek` | `day_of_week`, as a part only. |
| `ts + INTERVAL '7 days'`, `ts - interval(1, 'week')` | `date_add`. An interval has one unit. |

`weekday` is not a part, because databases number it differently.

A date argument must have a date type: a field typed as a date or a timestamp, a `DATE` or `TIMESTAMP` literal, or a
cast. A text field is not accepted. A string there must be an ISO date, `'2024-01-31'`, or timestamp,
`'2024-01-31 10:00'`.

Elsewhere, a string compared with a date is a [time point](time.md#time-points), such as `'last month'`.

#### The clock

Without a query `time_zone`, `now()`, `current_date()` and `current_time()` read the database's clock. With one, they
read SLayer's clock in that zone. Relative time points such as `'last month'` always read SLayer's clock.

A query that uses `now()` or `current_time()` is never [cached](query-cache.md). A query that uses `current_date()`
is cached only when it has a `time_zone`.

#### Time of day

A time of day is a clock time, with no date and no time zone. A `Time` field holds one, and so do
`TIME '10:30:00'`, `current_time()` and `CAST(x AS TIME)`.

- You can group by it, sort by it, and aggregate it with `count`, `min`, `max`, `first`, `last` and `collect`.
- It compares with another time of day, or with a string: `shifts.starts_at >= '09:00'`.
- `date_part` reads its `hour`, `minute` and `second`. As text it is `HH:MM:SS`, and JSON results hold `"10:30:00"`.
- It takes no arithmetic, no other date function, no granularity and no `date_range`.
- It does not compare with a date or a timestamp, and a query's `time_zone` does not change it.

[Database support](../database-support.md#time-of-day) has the notes for each database.

### String matching

`=`, `<`, `IN` and `LIKE` follow the database column's collation, so whether they ignore case depends on the
database. `ILIKE` and the regex `'i'` flag always ignore case. `starts_with`, `ends_with`, `contains`, `instr`,
`replace` and `split_part` always match exactly, case included.

On SQLite, `LIKE` in a query is case-sensitive. In dataset SQL it keeps SQLite's own case-insensitive `LIKE`.

In a `LIKE` or `ILIKE` pattern, `%` matches any text and `_` one character. A backslash before `%`, `_` or `\` makes
it literal.

## Worth knowing

- **One NULL makes `concat`, `||`, `greatest` and `least` NULL.** Postgres and DuckDB skip NULLs in `greatest` and
  `least`, SLayer does not. Wrap the argument in `coalesce`, or use `concat_ws`, which skips NULLs. To skip NULLs in
  `least`, write `least(coalesce(a, b, c), coalesce(b, c, a), coalesce(c, a, b))`.
- **A value a function cannot take gives NULL, not an error.** `ln` of 0, `sqrt` of a negative number, and `div` or
  `/` by 0 are NULL. Written as a literal, such as `ln(0)`, it is refused.
- **`date_diff` counts boundaries, not elapsed time.** From January 31 to February 1 is 1 month. `week` counts the
  Mondays crossed, and `week_sunday` the Sundays.
- <a id="null-inside-an-in-list"></a>**`NULL` is not allowed in an `in` list.** Test it on its own:
  `orders.status not in ('refunded', 'cancelled') and orders.status is not null`.
- <a id="a-name-that-comes-back"></a>**A name is followed as written, even when it comes back to a dataset.** Read
  from `orders`, `customers.orders.status` is the status of every order of the same customer. The response then
  carries a `returning_reference` warning naming `orders.status`, the order's own status.

## See also

- [Queries](queries.md) and [Datasets](datasets.md): where you write expressions.
- [Expressions](expressions.md): aggregations, transforms and arithmetic in metrics.
- [Filters](filters.md) and [Time](time.md): conditions and dates.
- [Database support](../database-support.md#portable-library-support): which database runs which function.
