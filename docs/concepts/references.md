# Reference semantics

SLayer reads expressions in two languages. Queries and saved metrics use the **DSL**: SQL-like syntax with a fixed
function library that returns the same values on every database. Some parts of a dataset definition hold **SQL**
in the database's own dialect instead, which can call any function the database has. This page says where each
language is written and how references are spelled, and it lists the DSL's syntax and functions.

```json
{
  "population": "orders",
  "dimensions": [{"field": "upper(orders.status)", "alias": "status"}],
  "metrics": ["sum(orders.order_total)"]
}
```

`orders.status` is a reference to a field. `upper` is a function from the library. `sum(orders.order_total)` is an
aggregation.

## Examples

Every example runs on the bundled demo (`slayer datasources create demo --ingest`).

### Follow a relationship

A reference starts with a dataset name. Each further segment follows a relationship, and the last segment is the
field.

```json
{
  "population": "orders",
  "dimensions": ["stores.regions.name"],
  "metrics": ["count(orders.*)"]
}
```

### Name the relationship when there are two

`loyalty_accounts` has two relationships to `customers`: `customer` and `referrer`. The path names the one to
follow.

```json
{
  "population": "loyalty_accounts",
  "dimensions": ["loyalty_accounts.referrer.name"],
  "metrics": ["count(loyalty_accounts.*)"]
}
```

### Call functions in a dimension and a filter

```json
{
  "population": "customers",
  "dimensions": [{"field": "split_part(customers.name, ' ', 1)", "alias": "first_name"}],
  "metrics": ["count(customers.*)"],
  "filters": ["lower(customers.name) like 'a%'", "length(customers.name) > 12"]
}
```

### Work with dates

`date_part` extracts a calendar part, `date_diff` counts units between two dates, and `date_add` moves a date.

```json
{
  "population": "orders",
  "dimensions": [{"field": "date_part('day_of_week', orders.ordered_at)", "alias": "weekday"}],
  "metrics": [
    {"metric": "avg(date_diff('day', stores.opened_at, orders.ordered_at))", "alias": "store_age_days"}
  ],
  "filters": ["orders.ordered_at >= date_add(current_date(), -30, 'day')"]
}
```

### Use the database's own SQL in a dataset

`dayname` is a DuckDB function that the library does not have, so it goes in a dialect entry. The field's `filter`
and the dataset's `filters` are SQL too. The metric's `expression` is DSL.

```yaml
name: completed_orders
sql_table: orders
data_source: jaffle_shop
fields:
  - {name: id, datatype: String, primary_key: true}
  - {name: order_total, datatype: Decimal}
  - name: weekday
    datatype: String
    expression:
      nonportable_dialects:
        - {dialect: DUCKDB, expression: "dayname(ordered_at)"}
  - {name: large_total, datatype: Decimal, expression: order_total, filter: "order_total > 20"}
filters:
  - "status = 'completed'"
metrics:
  - {name: avg_total, expression: "sum(order_total) / count(*)"}
```

Create it with `slayer datasets create completed_orders.yaml`. A query then reads it like any other dataset:

```json
{
  "population": "completed_orders",
  "dimensions": ["completed_orders.weekday"],
  "metrics": ["sum(completed_orders.large_total)", "completed_orders.avg_total"]
}
```

## Reference

### Where each language is written

<a id="the-two-mode-table"></a>An expression is DSL or SQL according to the place it is written in.

| Language | Where it is written | What it accepts |
|----------|---------------------|-----------------|
| DSL | A query's `dimensions`, `time_dimensions`, `metrics`, `filters`, `order` and `main_time_dimension`. A saved metric's `expression`. A field's `expression`, when it is a string or the `sql` key. | References, the operators and functions on this page, and [aggregations and transforms](expressions.md). A function outside the library is an error. |
| SQL | A field's dialect entry (`nonportable_dialects`). A field's `filter`. A dataset's `filters`. | Any row-level SQL expression of the database. SLayer's transforms and saved metrics are not available there. |

Both languages take `{variable}` placeholders; see [Variables](filters.md#variables) and
[Variables in dataset SQL](datasets.md#variables-in-dataset-sql). A field is row-level in both languages: it cannot
aggregate.

### Identifier resolution

<a id="dsl-mode-queries-datasetmetricexpression"></a>In a query, a reference names its dataset first.

| Reference | What it reads |
|-----------|---------------|
| `orders.status` | A field of a dataset. |
| `orders.total_revenue` | A saved metric of a dataset. |
| `orders.*` | The dataset's rows, in `count(orders.*)`. |
| `stores.regions.name` | A field reached through relationships. Each segment after the first is a relationship name, or the name of the dataset the relationship leads to. |
| `revenue` | A bare name is the alias of an entry in the same query, or a [model-scoped metric](semantic-models.md#model-scoped-metrics). |
| `per_store.revenue` | A column of an earlier stage of a [query list](saved-and-multistage-queries.md#query-lists). |
| `time_spine.timestamp` | The built-in [time spine](time.md#time-spine). |

Inside a dataset definition the dataset is implied:

| Where | A bare name reads | A path reads |
|-------|-------------------|--------------|
| A saved metric's `expression` | A field or metric of the dataset. | A field or metric of a related dataset (`customers.name`). |
| A field's `expression` and `filter`, a dataset's `filters` | A column of the source table. | A field: `orders.status` of the dataset itself, or `customers.name` of a related dataset. |

- **Names match in any case.** When two declared names differ only in case, spell the name exactly.
- **Double quotes make an identifier**, single quotes a string: `sum("order total")`, `'O''Brien'`.
- **Dots are the only path separator.** `__` is an ordinary part of a name. Names that start with `__slayer_` are
  reserved.
- **A relationship can be followed in [either direction](datasets.md#bidirectional-traversal).**
- **An aggregation reads the dataset it names**, whatever the population. See
  [Cross-dataset metrics](cross-dataset-queries.md#cross-dataset-metrics).
- **A result column is named after the reference as written,** with each name spelled as declared and each hop by
  its relationship name. `stores.regions.name` and `orders.stores.regions.name` are still two columns. `sum(orders.order_total)` returns as `orders.order_total_sum`. An
  `alias` replaces the name.

### Aggregation syntax

An aggregation is written as a function call. The same call works in every place that takes an aggregation.
[Expressions](expressions.md) lists the aggregations and explains their arguments.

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

Aggregation names match in any case. Other spellings work too: `countD` and `countDistinct` for `count_distinct`,
`approx_count_distinct` for `count_distinct_approx`, `approx_percentile` and `approx_quantile` for
`percentile_approx`. A dataset's own aggregation is called the same way.

Inside an aggregation or a transform, `name = value` is an argument when the call has a parameter of that name.
Otherwise it is a comparison: `sum(orders.status = 'completed')` counts the completed orders.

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
| Clauses after a call | `FILTER (WHERE …)` after an aggregation, `OVER (…)` for a [SQL window function](expressions.md#sql-window-functions-over) |
| Comments | `--` to the end of the line, `/* … */` |

[Filters](filters.md#comparison-operators) describes the comparison operators. [Expressions](expressions.md)
describes arithmetic and `CASE`.

<a id="text-beside-a-number"></a>In a comparison or in arithmetic, a text value beside a number is read as a
number: `'12' > 5` compares numerically. A number function or an aggregation over text still needs a `TRY_CAST`.

### Casts

`CAST(x AS type)` and `x::type` convert a value. `TRY_CAST(x AS type)` returns NULL where `CAST` would fail. The type
is written as in SQL, with its parameters.

| Target type | Result |
|-------------|--------|
| `INT`, `BIGINT` and other integer types | A fraction rounds half away from zero: `CAST(2.5 AS INT)` is `3`. |
| `DECIMAL(p, s)`, `NUMERIC(p, s)` | Rounded to `s` decimal places. Without parameters, `s` is 0. |
| `DOUBLE`, `REAL` and other floating-point types | A number. |
| `TEXT`, `VARCHAR(n)` and other character types | Text. `VARCHAR(n)` keeps the first `n` characters. |
| `BOOLEAN` | A number is true when it is not zero. |
| `DATE`, `TIMESTAMP`, `TIME` | A date, a timestamp, a [time of day](#time-of-day). |
| `T[]` | A list of `T`, on databases that have lists. Not with `TRY_CAST`. |

`TRY_CAST` needs a recent server on some databases; see [Database support](../database-support.md).

### The portable function library

<a id="scalar-functions-and-dialect-semantics"></a>Function names match in any case. A function returns the same
value on every database that runs it. The [support table](../database-support.md#portable-library-support) shows
which database runs which function.

**NULL handling and conditionals**

| Function | What it returns |
|----------|-----------------|
| `coalesce(a, b, …)` | The first argument that is not NULL. |
| `ifnull(a, b)` | `a`, or `b` when `a` is NULL. |
| `nullif(a, b)` | NULL when `a` equals `b`, otherwise `a`. |
| `zeroifnull(x)` | `x`, or 0 when `x` is NULL. |
| `nullifzero(x)` | `x`, or NULL when `x` is 0. |
| `iif(condition, a, b)` | `a` when the condition is true, otherwise `b`. |
| `greatest(a, b, …)`, `least(a, b, …)` | The largest and the smallest argument. NULL when any argument is NULL. |

**Math**

| Function | What it returns |
|----------|-----------------|
| `abs(x)`, `sign(x)` | Absolute value, and -1, 0 or 1. |
| `round(x[, d])` | `x` rounded to `d` decimal places, default 0. A tie rounds away from zero. A negative `d` rounds left of the point. |
| `trunc(x[, d])` | `x` cut toward zero to `d` decimal places, default 0. |
| `floor(x)`, `ceil(x)`, `ceiling(x)` | `x` rounded down or up to a whole number. `ceiling` is `ceil`. |
| `mod(a, b)` | Remainder, with the sign of `a`. The same as `a % b`. |
| `div(a, b)` | Quotient, cut toward zero. |
| `sqrt(x)`, `cbrt(x)` | Square root and cube root. |
| `pow(x, n)`, `power(x, n)` | `x` to the power `n`. |
| `exp(x)` | `e` to the power `x`. |
| `ln(x)`, `log10(x)`, `log2(x)` | Natural, base-10 and base-2 logarithm. |
| `log(b, x)` | Logarithm of `x` to the base `b`. `log(x)` is base 10. |
| `pi()` | π. |
| `sin(x)`, `cos(x)`, `tan(x)`, `asin(x)`, `acos(x)`, `atan(x)`, `atan2(y, x)` | Trigonometry, in radians. |
| `radians(x)`, `degrees(x)` | Degrees to radians, and radians to degrees. |

**Text**

| Function | What it returns |
|----------|-----------------|
| `lower(s)`, `upper(s)` | `s` in lower or upper case. |
| `trim(s)`, `ltrim(s)`, `rtrim(s)` | `s` without the spaces at both ends, at the start, or at the end. |
| `length(s)` | Number of characters. |
| `concat(a, b, …)` | The arguments joined. NULL when any argument is NULL. |
| `concat_ws(sep, a, b, …)` | The arguments joined with `sep` between them. NULL arguments are skipped. |
| `substr(s, start[, n])`, `substring(s, start[, n])` | `n` characters from position `start`, counted from 1. Without `n`, the rest of `s`. |
| `left(s, n)`, `right(s, n)` | The first or last `n` characters. A negative `n` drops characters from the other end. |
| `instr(s, sub)`, `strpos(s, sub)` | Position of `sub` in `s`, counted from 1. 0 when it is absent. |
| `replace(s, from, to)` | `s` with every `from` replaced by `to`. |
| `starts_with(s, x)`, `ends_with(s, x)`, `contains(s, x)` | Whether `s` starts with, ends with or contains `x`. |
| `lpad(s, n[, fill])`, `rpad(s, n[, fill])` | `s` padded on the left or right to `n` characters, with spaces by default. A longer `s` is cut to `n`. |
| `reverse(s)`, `repeat(s, n)` | `s` reversed, and `s` repeated `n` times. |
| `split_part(s, sep, i)` | Piece number `i` of `s` split at `sep`. A negative `i` counts from the end. |
| `chr(n)`, `ascii(s)` | The character with code point `n`, and the code point of the first character of `s`. |
| `like(s, pattern)`, `ilike(s, pattern)` | The `LIKE` and `ILIKE` operators as functions. |

#### Regular expressions

| Function | What it returns |
|----------|-----------------|
| `regexp_like(s, p[, 'i'])` | Whether `s` has a match of `p`. `s ~ p` is the same, `s ~* p` ignores case, and `!~` and `!~*` negate. |
| `regexp_extract(s, p[, group])` | The first match, or its numbered group. NULL when nothing matches. |
| `regexp_replace(s, p, replacement[, 'i'])` | `s` with every match replaced. `\1` to `\9` in the replacement insert a group. |
| `regexp_count(s, p[, 'i'])` | Number of matches. |

A pattern is a string literal or a `{variable}`. It can use literal characters, `.`, `[…]`, `*`, `+`, `?`, `{m,n}`,
`^`, `$`, `|`, groups, and `\d`, `\w`, `\s` with their negations. Lookaround, backreferences, lazy quantifiers and
`\b` are not accepted. Matching is case-sensitive without `'i'`.

#### JSON

| Form | What it returns |
|------|-----------------|
| `json_value(x, '$.a[0].b')` | One scalar from JSON text or a JSON column, as text. NULL when the path is missing or holds an object, an array or a JSON null. |
| `json_value(x, '$.a' RETURNING type)` | The same, converted to `INT`, `DOUBLE`, `BOOLEAN`, `DATE`, `TIMESTAMP` or `TEXT`. |
| `x -> 'a' ->> 'b'`, `x ->> '$.a.b'` | The same read as text, with arrows. A chain ends with `->>`. |
| `json_extract(x, path)`, `json_extract_scalar(x, path)` | Other spellings of `json_value`. |
| `json_extract_path_text(x, 'a', 'b')`, `jsonb_extract_path_text` | The text at a path given as separate keys, not a `$` path. |

A path is `$` followed by `.key`, `."quoted key"` and `[n]` steps.

#### Lists

| Function | What it returns |
|----------|-----------------|
| `contains(list, x)` | Whether `x` is an element. Also written `x in list` or `x = ANY(list)`; `x not in list` is the negation. |
| `contains_any(list, ['a', 'b'])` | Whether at least one value is an element. |
| `contains_all(list, ['a', 'b'])` | Whether every value is an element. |
| `length(list)` | Number of distinct elements. |

`array_contains` is a spelling of `contains`. `cardinality` and `array_length` are spellings of `length`. See
[List fields](filters.md#list-fields) for everything else a list can do.

#### Ossie spellings

Ossie's names for library functions work too, with the same result.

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

`TO_DATE` and `TO_TIMESTAMP` read ISO text. A format argument is accepted only when the text is a string literal, and only as an ISO format: `'YYYY-MM-DD'`, or for `TO_TIMESTAMP` also `'YYYY-MM-DD HH24:MI:SS'`.

### Date and time functions

| Function | Returns | What it does |
|----------|---------|--------------|
| `date_part(part, ts)` | INT (`epoch`: a number) | Extracts a calendar part. |
| `date_diff(unit, start, end)` | INT | Counts the unit boundaries from `start` to `end`. Negative when `end` is earlier. |
| `date_add(ts, n, unit)` | DATE or TIMESTAMP | Moves `ts` by `n` units. `n` can be negative. A day past the end of a month becomes its last day. |
| `date_trunc(unit, ts)` | DATE or TIMESTAMP | The start of the time bucket. `unit` is any granularity, [custom ones](time.md#custom-granularities) included. |
| `current_date()` | DATE | Today. |
| `now()` | TIMESTAMP | The current timestamp. |
| `current_time()` | Time | The current [time of day](#time-of-day). |

A part or unit is a string, in any case. Units of `date_diff` and `date_add`: `second`, `minute`, `hour`, `day`,
`week`, `week_sunday`, `month`, `quarter`, `year`. Parts of `date_part`:

| Part | Value |
|------|-------|
| `year`, `quarter`, `month`, `day`, `hour`, `minute`, `second` | The calendar part. |
| `week` | ISO week number. Pair it with `iso_year`, not `year`. |
| `iso_year` | The year the ISO week belongs to. |
| `day_of_week` | Monday = 1 … Sunday = 7. |
| `dow` | Sunday = 0 … Saturday = 6. |
| `day_of_year` | Day number in the year, from 1. |
| `millisecond` | 0 … 999. |
| `epoch` | Seconds since 1970-01-01, with the fraction. |

Other spellings of `date_part`:

- `extract(part from ts)`, and the part as a bare word: `date_part(MONTH, ts)`.
- A function for each part: `year(ts)`, `quarter(ts)`, `month(ts)`, `week(ts)`, `day(ts)`, `hour(ts)`, `minute(ts)`,
  `second(ts)`, `dow(ts)` (unless the dataset declares an aggregation named `dow`).
- These aliases, as a part and as a function: `isodow` for `day_of_week`, `doy` and `dayofyear` for `day_of_year`,
  `isoyear` for `iso_year`, `isoweek`, `iso_week` and `weekofyear` for `week`, `dayofmonth` and `day_of_month` for
  `day`.
- `dayofweek` means `day_of_week`, as a part only. `weekday` is not accepted as a part, because databases number
  it differently.

`ts + INTERVAL '7 days'` and `ts - interval(1, 'week')` are spellings of `date_add`. An interval has one unit.

A date argument must be typed as a date or a timestamp: for example a field with that `datatype`, a `DATE` or
`TIMESTAMP` literal, or a cast. A text field is not accepted. An ISO string there is a date (`'2024-01-31'`) or a
timestamp (`'2024-01-31 10:00'`). Elsewhere, a string compared with a date is a
[time point](time.md#time-points), such as `'last month'`.

#### Time of day

A time of day is a clock time with no date and no time zone. A field with the datatype `Time` holds one, and so do
`TIME '10:30:00'`, `current_time()` and `CAST(x AS TIME)`.

- It can be grouped, ordered and aggregated with `count`, `min`, `max`, `first`, `last` and `collect`.
- It compares with another time of day, or with a string: `shifts.starts_at >= '09:00'`.
- `date_part` reads its `hour`, `minute` and `second`. It casts to text as `HH:MM:SS`.
- It takes no arithmetic, no other date function, no granularity and no `date_range`. It does not compare with a
  date or a timestamp, and a query's `time_zone` does not convert it.

In JSON, a result holds it as `"10:30:00"`. [Database support](../database-support.md#time-of-day) has the notes
for each database.

### String matching

`=`, `<`, `IN` and `LIKE` follow the collation of the database column, so their case sensitivity depends on the
database. In a query, SQLite's `LIKE` is case-sensitive; in dataset SQL it keeps SQLite's own case-insensitive `LIKE`. `ILIKE` and the regex `'i'` flag ignore case. `starts_with`,
`ends_with`, `contains`, `instr`, `replace` and `split_part` always match exactly, case included.

In a `LIKE` or `ILIKE` pattern, `%` matches any text and `_` one character. A backslash before `%`, `_` or `\`
makes it literal.

## Worth knowing

- **NULL spreads through `concat`, `||`, `greatest` and `least`.** One NULL argument makes the result NULL. Wrap the
  argument in `coalesce`, or use `concat_ws`, which skips NULLs.
- **A field value outside a function's domain gives NULL, not an error**: `ln` of 0, `sqrt` of a negative number,
  `div` by 0. `/` by zero is NULL too. A function call with a literal outside its domain, such as `ln(0)`, is rejected.
- **`date_diff` counts boundaries, not elapsed time.** From January 31 to February 1 is 1 month. `week` counts the
  Mondays crossed, and `week_sunday` the Sundays.
- <a id="null-inside-an-in-list"></a>**`NULL` is not accepted in an `in` list.** Test it separately:
  `orders.status not in ('refunded', 'cancelled') and orders.status is not null`.
- **Without a query `time_zone`, `now()`, `current_date()` and `current_time()` read the database's clock;** with
  one, they read SLayer's clock in that zone. Relative time points such as `'last month'` always read SLayer's clock.
  A query that uses `now()` or `current_time()` is never [cached](query-cache.md), and neither is one that uses
  `current_date()` without a `time_zone`.
