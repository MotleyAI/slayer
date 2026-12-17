# Filters

A filter is a condition that limits what a query returns. `filters` takes one condition, or a list of conditions
that must all hold. A condition is a string, written like a SQL predicate over field and metric references.

```json
{
  "population": "orders",
  "metrics": ["count(orders.*)"],
  "filters": "orders.status = 'completed'"
}
```

A condition can test a field, a metric or a transform. SLayer decides from the condition whether it removes rows
before aggregation or result rows after it. Omitted, `null` and `[]` all mean no filter.

## Examples

Every example runs on the bundled demo (`slayer datasources create demo --ingest`).

### Combine conditions

The entries of the list are joined with `and`. Use `or` and `not` inside one entry.

```json
{
  "population": "orders",
  "dimensions": ["stores.name"],
  "metrics": ["count(orders.*)"],
  "filters": [
    "orders.status = 'refunded' or orders.status = 'cancelled'",
    "orders.order_total between 10 and 50"
  ]
}
```

### Filter by time

A string compared with a date or timestamp is a [time point](time.md#time-points): a date, a period
(`'2025-Q1'`) or a relative period (`'last month'`).

```json
{
  "population": "orders",
  "dimensions": ["orders.status"],
  "metrics": ["count(orders.*)"],
  "filters": ["orders.ordered_at in 'last 6 months'"]
}
```

### Filter on a related dataset

A reference into another dataset adds the joins. The field does not have to be in `dimensions`.

```json
{
  "population": "orders",
  "metrics": ["sum(orders.order_total)"],
  "filters": ["customers.loyalty_tier = 'gold'", "stores.regions.name = 'West'"]
}
```

### Filter on a metric

A condition on a metric removes result rows. It can use the metric's alias or its expression.

```json
{
  "population": "orders",
  "dimensions": ["customers.name"],
  "metrics": [{"metric": "sum(orders.order_total)", "alias": "revenue"}],
  "filters": ["revenue > 5000"]
}
```

### Filter on a transform

This returns the months in which revenue fell. The transform does not have to be in `metrics`.

```json
{
  "population": "orders",
  "metrics": [{"metric": "sum(orders.order_total)", "alias": "revenue"}],
  "time_dimensions": [
    {"field": "orders.ordered_at", "granularity": "month", "date_range": "last 6 months"}
  ],
  "filters": ["change(revenue) < 0"]
}
```

### Filter on a list field

`orders.item_skus` is a list of SKUs. `contains` keeps the orders whose list has the value.

```json
{
  "population": "orders",
  "dimensions": ["orders.status"],
  "metrics": ["count(orders.*)"],
  "filters": ["contains(orders.item_skus, 'JAF-001')"]
}
```

### Pass values as variables

A `{name}` placeholder takes its value from `variables`. You write the quotes around a string value.

```json
{
  "population": "orders",
  "metrics": ["count(orders.*)"],
  "filters": ["orders.status = '{status}'", "orders.order_total > {min_total}"],
  "variables": {"status": "completed", "min_total": 20}
}
```

## Reference

### Comparison operators

Keywords are not case-sensitive. Strings use single quotes.

| Operator | Example | What it does |
|----------|---------|--------------|
| `=`, `<>`, `!=` | `orders.status <> 'cancelled'` | Equal, not equal. |
| `>`, `>=`, `<`, `<=` | `orders.order_total >= 20` | Ordering. |
| `in`, `not in` | `orders.status in ('refunded', 'cancelled')` | Membership in a list of literal values. |
| `between`, `not between` | `orders.order_total between 10 and 20` | A range that includes both ends. |
| `like`, `not like` | `customers.name like 'A%'` | Pattern match: `%` is any text, `_` is one character. |
| `ilike`, `not ilike` | `customers.name ilike 'a%'` | `like` that ignores case. |
| `is null`, `is not null` | `customers.loyalty_tier is null` | Tests for NULL. |
| `is distinct from`, `is not distinct from` | `customers.loyalty_tier is distinct from 'gold'` | `<>` and `=` that treat NULL as a value. |
| `is true`, `is false`, `is not true`, `is not false` | `(orders.order_total > 20) is not true` | NULL is neither true nor false: `is not true` keeps false and NULL. |

A date-only string compared with a date or timestamp is its midnight. With `in` it is the whole day. See
[time points](time.md#time-points).

### Boolean logic

`and`, `or` and `not` combine conditions inside one string, with SQL precedence: `not`, then `and`, then `or`.
Parentheses override it. The entries of the `filters` list are joined with `and`.

### Field vs metric filters

SLayer splits a condition at its top-level `and`s and gives each part one of three kinds.

| Kind | The condition | What it does |
|------|---------------|--------------|
| Field filter | Has no aggregate: `orders.status = 'completed'`. | Removes rows before aggregation. |
| Metric filter | Is valid as a metric of the query: `sum(orders.order_total) > 5000`. | Removes result rows. The remaining values do not change. |
| Field filter over an aggregate | Compares a row value with an aggregate: `orders.order_total > avg(orders.order_total, partition_by=orders.store_id)` keeps the orders above their store's average. | Computes the aggregate for each [`partition_by=`](expressions.md#aggregate-at-a-coarser-grain-partition_by) group. Without `partition_by=`, it uses each combination of the query's dimensions. Then it removes rows like a field filter. |

A metric reads only the rows that the field filters keep, except across a time bound (see [Worth knowing](#worth-knowing)). The order of the filters does not matter.

### Filtering on computed metrics

A filter can name a metric by its alias (`revenue > 5000`) or by its expression
(`sum(orders.order_total) > 5000`), with the same result. A [transform](expressions.md#transform-functions) can
appear in a filter without an entry in `metrics`. Such a filter applies after every transform is computed. In a
query with a transform, a filter on a plain aggregate applies there too.

### Scalar functions in filters

A condition can call any function of the
[portable function library](references.md#the-portable-function-library). Function names are not case-sensitive.

| Family | Examples |
|--------|----------|
| Strings | `lower`, `trim`, `left`, `replace`, `substr`, `instr`, `split_part`, `concat_ws` |
| Math | `round`, `div`, `atan2` |
| NULL handling and comparison | `coalesce`, `greatest`, `least` |
| Regular expressions | `regexp_like(orders.status, '^c')`, `orders.status ~ '^c'` |
| JSON | `json_value(x, '$.plan')`, `x ->> 'plan'` |
| Lists | `contains`, `contains_any`, `contains_all`, `length`. See [List fields](#list-fields). |
| Dates | The [date and time functions](references.md#date-and-time-functions). |

`a || b` concatenates strings. A query does not accept a function outside the library. Put it in the dataset's
own SQL: a field's expression for that database, a field's `filter` or the dataset's `filters`. See
[Datasets](datasets.md).

### Filters and auto-joins

A filter can reference a field of any related dataset, one relationship away
(`customers.loyalty_tier = 'gold'`) or several (`stores.regions.name = 'West'`). SLayer adds the joins. It also
adds them for a local field whose expression reads a related dataset, and for a dataset's own `filters` and a
field's `filter`.

The filtered dataset can have many rows for each row of the population. A filter on `orders` in a query on
`customers` keeps a customer when at least one of that customer's orders matches. Each customer counts once, and
the response carries a `semi_join_pushed` warning.

### List fields

A list field has the datatype `Array` (see [Datasets](datasets.md)). Below, `list` stands for a list field such
as the demo's `orders.item_skus`. The functions and `.value` skip NULL elements.

| Form | What it does |
|------|--------------|
| `contains(list, x)` | True when `x` is an element. Also written `x in list` or `x = ANY(list)`. `x not in list` is the negation. |
| `contains_any(list, ['a', 'b'])` | True when at least one value is an element. |
| `contains_all(list, ['a', 'b'])` | True when every value is an element. |
| `length(list)` | The number of distinct elements. |
| `list.value` | The elements, one row for each, reached like a related dataset: filter on it, group by it or aggregate it. |
| `count(list.*)` | Counts elements. |
| `list = ['a', 'b']` | Compares whole lists. Also `<>`, `is distinct from`, `is not distinct from` and `list in (['a'], ['b'])`. |
| `list is null`, `list is not null` | Tests for a NULL list, which is not an empty list. |
| `count(list)`, `count_distinct(list)` | Counts the non-NULL lists, or the distinct ones. |
| `collect(x)` | An aggregation: the distinct non-NULL values of `x` as a sorted list, or `[]` when there are none. |
| `ARRAY_AGG(x)` | SQL's list aggregation: repeats and NULLs kept, NULL for no rows. Takes `DISTINCT`, `ORDER BY` keys with `ASC` / `DESC` and `NULLS FIRST` / `NULLS LAST`, and `FILTER (WHERE …)`. |

A list can also be a dimension or a `partition_by=` key. Grouping by a list, or counting it distinctly, returns a
`whole_list` warning. `.value` also works on a list of a related dataset, on a derived list field and on a list
column of a query stage. `count(orders.*)` grouped by `orders.item_skus.value` counts an order under each of its
SKUs.

Lists do not run on every database. See [Database support](../database-support.md) and the
[list functions](references.md#lists).

### Window functions in filters

A filter can hold a [SQL window function](expressions.md#sql-window-functions-over).

- Over rows: `ROW_NUMBER() OVER (PARTITION BY orders.store_id ORDER BY orders.ordered_at) = 1`. The window reads
  the rows that the other field filters keep, and the filter applies after it, like SQL's `QUALIFY`.
- Over an aggregate: `RANK() OVER (ORDER BY sum(orders.order_total) DESC) <= 2`. It filters result rows, like a
  filter on a transform.

### Variables

A `{name}` placeholder takes its value from the query's `variables` object. A name has letters, digits and
underscores, and starts with a letter or an underscore.

| Placeholder | Value | Example |
|-------------|-------|---------|
| Inside quotes | String. A quote in the value is escaped. | `orders.status = '{status}'` |
| Without quotes | Number or boolean, or a string that reads as a number. | `orders.order_total > {min_total}` |
| The whole list of `in` | A non-empty list, or one value. String elements are quoted for you. | `orders.status in ({statuses})` |
| An argument of a list function | List. | `contains_all(orders.item_skus, {wanted})` |

Placeholders work in `filters`, in metric, dimension, time dimension and `order` expressions, and in
`date_range` bounds (`["{start}", "{end}"]`). For a dataset's own SQL, see
[Variables in dataset SQL](datasets.md#variables-in-dataset-sql).

A variable supplies a value, never a name: a placeholder cannot stand for a field, a function or a granularity.
A placeholder with no value is an error. A metric or dimension without an alias is named from the text before
substitution: `sum(orders.order_total) * {k} / 100` is `orders.order_total_sum_k_100`.

Inside a string, `{{` and `}}` write literal braces, and braces that hold only digits, commas and spaces are literal
too, as in the regular expression `'[0-9]{3}'`.

#### Variables passed as a runtime kwarg

Variables can also be passed at run time, next to the query. On the CLI:

```bash
slayer query @query.json --variables status=refunded --variables min_total=5
slayer query @query.json --variables-json '{"status": "refunded", "min_total": 5}'
```

`--variables KEY=VALUE` passes the value as text. `--variables-json` takes a JSON object, which is the way to
pass a list. Use one flag or the other. The MCP `query` tool, the REST `POST /query` body and the Python client
take the same `variables` argument. A run-time variable that no placeholder uses is ignored.

When several sources set a variable, the first in this list wins:

1. The run-time `variables` argument.
2. `variables` of the query or stage that holds the placeholder.
3. `variables` of the query whose `population` is a query-backed dataset, for placeholders inside that dataset.
4. The `query_variables` defaults of the dataset.

## Worth knowing

- **A field filter changes what metrics and transforms read. A metric filter does not.** To drop rows by a field
  and still let a running total or `rank` see them, filter in a later
  [stage](saved-and-multistage-queries.md).
- **A time bound is the exception.** A range filter on the query's time dimension limits the rows returned, but
  `change`, `time_shift` and trailing windows still read earlier periods. See
  [Time](time.md#time-bounds-do-not-clip-the-window).
- **`not` on a to-many dataset does not mean "has none".** In a query on `customers`,
  `not tweets.content like '%jaffle%'` keeps a customer with a tweet that does not match, and drops a customer
  with no tweets. Add `or tweets.id is null` to keep those.
- **Every `.value` condition on one list tests the same element.** `list.value = 'a' and list.value = 'b'` is
  never true. Use `contains_all` to require several values, and `not contains(...)` for absence.
- **A whole list is read as the set of its distinct elements.** `['a', 'b', 'a']` equals `['b', 'a']`, and its
  `length` is 2. A query that lists raw rows shows each list as stored.
