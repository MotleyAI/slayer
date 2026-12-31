# Filters

A filter is a condition, such as `orders.status = 'completed'`. It can filter out either the input rows (field filter)
or the result rows (metric filter).

Your agent puts filters in a query's `filters`. The columns in the result are not affected. A filter
that is added to a [dataset](datasets.md#dataset-filters) is forced on every query.

!!! example "What it looks like"

    ```json
    {
      "dimensions": ["stores.name"],
      "metrics": ["count(orders.*)"],
      "filters": "orders.status = 'completed'"
    }
    ```

    | stores.name | orders._count |
    |-------------|---------------|
    | Brooklyn | 119582 |
    | Chicago | 12058 |
    | Philadelphia | 106319 |
    | San Francisco | 9757 |

    Without the filter, Brooklyn has 132830 orders.

## The parts of a filter

- **A condition** compares a field or a metric with a value: `orders.order_total > 20`.
- **`and`, `or` and `not`** combine conditions.
- **A field filter** tests each row. The metrics count only the rows it keeps.
- **A metric filter** tests each result row, such as `revenue > 5000`. The numbers in the rows it keeps stay the same.
- **Variables** fill `{placeholders}` with values you pass when the query runs.

## Examples

Every example runs on the bundled demo (`slayer datasources create demo --ingest`).

### Combine conditions

All entries in the list must hold. Use `or` and `not` inside one entry.

```json
{
  "dimensions": ["stores.name"],
  "metrics": ["count(orders.*)"],
  "filters": [
    "orders.status = 'refunded' or orders.status = 'cancelled'",
    "orders.order_total between 10 and 50"
  ]
}
```

### Filter by time

Compare a date with a period, such as `'last 6 months'` or `'2025-Q1'`. [Time](time.md#time-points) lists the forms.

```json
{
  "dimensions": ["orders.status"],
  "metrics": ["count(orders.*)"],
  "filters": ["orders.ordered_at in 'last 6 months'"]
}
```

### Filter on a related dataset

Use a field of any related dataset. SLayer adds the joins.

```json
{
  "metrics": ["sum(orders.order_total)"],
  "filters": ["customers.loyalty_tier = 'gold'", "stores.regions.name = 'West'"]
}
```

### Filter on a metric

A condition on a metric drops result rows. Use the metric's alias or its expression.

```json
{
  "dimensions": ["customers.name"],
  "metrics": [{"metric": "sum(orders.order_total)", "alias": "revenue"}],
  "filters": ["revenue > 5000"]
}
```

### Keep the months when revenue fell

`change` compares each month with the one before. It does not need to be in `metrics`.

```json
{
  "metrics": [{"metric": "sum(orders.order_total)", "alias": "revenue"}],
  "time_dimensions": [
    {"field": "orders.ordered_at", "granularity": "month", "date_range": "last 6 months"}
  ],
  "filters": ["change(revenue) < 0"]
}
```

### Filter on a list field

`orders.item_skus` lists the products in each order. `contains` keeps the orders that include one.

```json
{
  "dimensions": ["orders.status"],
  "metrics": ["count(orders.*)"],
  "filters": ["contains(orders.item_skus, 'JAF-001')"]
}
```

### Pass values as variables

A `{name}` takes its value from `variables`. Write the quotes around a string yourself.

```json
{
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
| `>`, `>=`, `<`, `<=` | `orders.order_total >= 20` | Greater or less than. |
| `in`, `not in` | `orders.status in ('refunded', 'cancelled')` | Is one of the listed values. |
| `between`, `not between` | `orders.order_total between 10 and 20` | Is in the range, both ends included. |
| `like`, `not like` | `customers.name like 'A%'` | Matches a pattern: `%` is any text, `_` is one character. |
| `ilike`, `not ilike` | `customers.name ilike 'a%'` | `like`, ignoring case. |
| `is null`, `is not null` | `customers.loyalty_tier is null` | Tests for NULL. |
| `is distinct from`, `is not distinct from` | `customers.loyalty_tier is distinct from 'gold'` | `<>` and `=` that treat NULL as a value. |
| `is true`, `is false`, `is not true`, `is not false` | `(orders.order_total > 20) is not true` | Tests a condition. `is not true` keeps false and NULL. |

Compared with a date, `'2025-01-15'` means that day's midnight. With `in`, it means the whole day. See
[Time](time.md#time-points).

### Boolean logic

`and`, `or` and `not` combine conditions inside one string. `not` binds first, then `and`, then `or`. Parentheses
change the order.

The entries of the `filters` list are joined with `and`.

### Field vs metric filters

Each condition is one of three kinds. SLayer applies each kind at its own step, so the order of the filters does not
matter. In one string, each part joined by `and` outside parentheses can be a different kind.

| Kind | Example | What it does |
|------|---------|--------------|
| Field filter | `orders.status = 'completed'` | Drops rows before the metrics count them. |
| Metric filter | `sum(orders.order_total) > 5000` | Drops result rows. The numbers in the rows it keeps stay the same. |
| Row against an aggregate | `orders.order_total > avg(orders.order_total, partition_by=orders.store_id)` | Drops rows, like a field filter. This one keeps each store's orders above that store's average. |

The aggregate in the third kind is taken over each [`partition_by=`](expressions.md#aggregate-at-a-coarser-grain-partition_by)
group. Without `partition_by=`, it is taken over each combination of the query's dimensions.

### Filtering on computed metrics

A metric filter names a metric by its alias or by its expression. It can also use a
[transform](expressions.md#transform-functions) the query does not return. Metric filters apply after the transforms,
so dropping one month does not change the next month's `change`.

### Scalar functions in filters

A condition can call any function in the
[portable function library](references.md#the-portable-function-library). Names are not case-sensitive.

| Family | Examples |
|--------|----------|
| Strings | `lower`, `trim`, `left`, `replace`, `substr`, `instr`, `split_part`, `concat_ws` |
| Math | `round`, `div`, `atan2` |
| NULLs and comparison | `coalesce`, `greatest`, `least` |
| Regular expressions | `regexp_like(orders.status, '^c')`, `orders.status ~ '^c'` |
| JSON | `json_value(x, '$.plan')`, `x ->> 'plan'` |
| Lists | `contains`, `contains_any`, `contains_all`, `length`. See [List fields](#list-fields). |
| Dates | The [date and time functions](references.md#date-and-time-functions). |

`a || b` joins two strings. A query cannot call a function outside the library. Put it in the dataset's SQL
instead: a field's expression for your database, a field's `filter` or the dataset's `filters`.

### Filters and auto-joins

A filter can use a field of any related dataset, one step away, as in `customers.loyalty_tier = 'gold'`, or several,
as in `stores.regions.name = 'West'`. SLayer adds the joins. The field does not need to be in `dimensions`.

The related dataset can have many rows for each row you count. A customer is kept when at least one of their orders
matches, and still counts once. The response then has a `semi_join_pushed` warning.

### List fields

A list field has the type `Array`, such as the demo's `orders.item_skus`. Below, `list` stands for one. The
functions and `.value` skip NULL elements.

| Form | What it does |
|------|--------------|
| `contains(list, x)` | True when `x` is in the list. Also written `x in list` or `x = ANY(list)`. |
| `x not in list` | True when `x` is not in the list. |
| `contains_any(list, ['a', 'b'])` | True when any of the values is in the list. |
| `contains_all(list, ['a', 'b'])` | True when all the values are in the list. |
| `length(list)` | The number of distinct elements. |
| `list.value` | One row per element. Filter on it, group by it or aggregate it. |
| `count(list.*)` | Counts elements. |
| `list = ['a', 'b']` | Compares whole lists. `<>`, `in`, `is distinct from` and `is not distinct from` work too. |
| `list is null`, `list is not null` | Tests for a NULL list. An empty list is not NULL. |
| `count(list)`, `count_distinct(list)` | Counts the lists that are not NULL, or the distinct ones. |
| `collect(x)` | Aggregates `x` into a sorted list of its distinct values, without NULLs. |
| `ARRAY_AGG(x)` | SQL's list aggregation, which keeps repeats and NULLs. Takes `DISTINCT`, `ORDER BY` and `FILTER (WHERE …)`. |

`collect` builds a list. This query lists the product names of each type:

```json
{
  "dimensions": ["products.type"],
  "metrics": [{"metric": "collect(products.name)", "alias": "product_names"}]
}
```

| products.type | product_names |
|---------------|---------------|
| beverage | `["adele-ade", "chai and mighty", "for richer or pourover ", "tangaroo", "vanilla ice"]` |
| jaffle | `["doctor stew", "flame impala", "mel-bun", "nutellaphone who dis?", "the krautback"]` |

A list can also be a dimension. Grouping by a whole list returns a `whole_list` warning. Grouping by
`orders.item_skus.value` counts each order once under each of its products.

Lists do not work on every database. See [Database support](../database-support.md) and the
[list functions](references.md#lists).

### Window functions in filters

A filter can use a [SQL window function](expressions.md#sql-window-functions-over).

- **Over rows**: `ROW_NUMBER() OVER (PARTITION BY orders.store_id ORDER BY orders.ordered_at) = 1` keeps each
  store's first order. The window sees only the rows the other field filters keep.
- **Over a metric**: `RANK() OVER (ORDER BY sum(orders.order_total) DESC) <= 2` keeps the top two result rows.

### Variables

A `{name}` in a filter takes its value from the query's `variables`. A variable is always a value, never a field
name or SQL.

| Placeholder | Example | Takes |
|-------------|---------|-------|
| In quotes | `orders.status = '{status}'` | A string. Quotes inside it are escaped. A boolean reads `true` or `false`. |
| Without quotes | `orders.order_total > {min_total}` | A number or a boolean. |
| The list of `in` | `orders.status in ({statuses})` | A list. SLayer quotes each string. |
| An argument of a list function | `contains_all(orders.item_skus, {wanted})` | A list. |

Placeholders also work in metrics, dimensions, `order`, a join's `on` and `date_range`, such as
`["{start}", "{end}"]`. Write `{{` and `}}` for literal braces. Braces around numbers, as in the pattern
`'[0-9]{3}'`, are left as they are.

A dataset's own SQL takes variables too. See [Variables in dataset SQL](datasets.md#variables-in-dataset-sql).

#### Variables at run time

<a id="variables-passed-as-a-runtime-kwarg"></a>You can also pass variables next to the query, when you run it. On the
CLI:

```bash
slayer query @query.json --variables status=refunded --variables min_total=5
slayer query @query.json --variables-json '{"statuses": ["refunded", "cancelled"]}'
```

`--variables` passes text. `--variables-json` passes JSON, which is how you pass a list. Use one flag or the other.

The MCP `query` tool, the REST `POST /query` body and the Python client take a `variables` argument too. A value
passed at run time wins over the query's `variables`. Those win over the dataset's `query_variables`.

## Worth knowing

- **A field filter changes what the metrics read. A metric filter does not.** To drop rows but let a running total
  still see them, filter in a later [stage](saved-and-multistage-queries.md).
- **A time bound does not clip `change`, `time_shift` or trailing windows.** They still read earlier periods. See
  [Time](time.md#time-bounds-do-not-clip-the-window).
- **`not` on a to-many dataset does not mean "has none".** In a query on `customers`,
  `not tweets.content like '%jaffle%'` drops customers with no tweets. Add `or tweets.id is null` to keep them.
- **On a list, every `.value` condition tests the same element, and a whole list is the set of its distinct
  elements.** `list.value = 'a' and list.value = 'b'` is never true, so use `contains_all`. `['a', 'b', 'a']` equals
  `['b', 'a']`.
- **A filter on a value the field never held warns.** If a field's sampled values are complete and lack the value,
  the result carries an `absent_value` warning, often with a "did you mean". The query still runs, because the
  samples may be out of date.

## See also

- [Queries](queries.md): where `filters` sits in a query.
- [Expressions](expressions.md): metrics and transforms you can filter on.
- [Time](time.md): dates, periods and time bounds.
- [Cross-dataset queries](cross-dataset-queries.md): how SLayer joins related datasets.
- [List fields notebook](https://github.com/MotleyAI/slayer/blob/main/docs/examples/16_list_fields/list_fields_nb.ipynb): list filters and `collect`, run from Python.
