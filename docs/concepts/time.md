# Time

You write dates in SLayer as plain strings, such as `"2025-03"`, `"2025-Q1"` or `"last 6 months"`. SLayer turns them
into the right SQL for your database. You use them to group rows by period and to pick the dates you want.

Your agent groups by time with a [time dimension](queries.md#time-dimensions): a date field and a period, such as
`month`. It picks dates with a `date_range` or a filter. It gets one row per period.

!!! example "What it looks like"

    ```json
    {
      "metrics": ["sum(orders.order_total)"],
      "time_dimensions": [
        {"field": "orders.ordered_at", "granularity": "month", "date_range": "last 3 months"}
      ]
    }
    ```

    It returns rows like these. Your months and numbers depend on the day you built the demo.

    | orders.ordered_at | orders.order_total_sum |
    |-------------------|------------------------|
    | 2026-09-01 | 237808.85 |
    | 2026-10-01 | 204491.65 |
    | 2026-11-01 | 207829.19 |

    Each row shows the first day of its month. `last 3 months` leaves out the current month.

## The parts

- **Granularities** are the periods you group by: `day`, `week`, `month`, `quarter`, `year` and more.
- **Time points** are dates written as strings: a moment, a period such as `'2025-Q1'`, or `'last month'`.
- **`date_range`** picks the periods a time dimension returns.
- **Filters** compare a date field with a time point: `orders.ordered_at in 'last month'`.
- **`date_trunc`** cuts a date to its period anywhere in a query.
- **The time spine** returns every period, including periods with no rows.
- **Time zones** read timestamps on a zone's clock.

Date functions such as `date_diff` and `now()` are in
[SQL and query expressions](references.md#date-and-time-functions).

## Examples

Every example runs on the bundled demo (`slayer datasources create demo --ingest`).

### Filter by a period

`in` keeps the rows inside the period. The other comparisons also work with a period.

```json
{
  "dimensions": ["orders.status"],
  "metrics": ["count(orders.*)"],
  "filters": ["orders.ordered_at in 'last month'"]
}
```

### Give a range two ends

A pair runs from the start of the first period to the end of the second. Either end can be `null`.

```json
{
  "metrics": ["count(orders.*)"],
  "time_dimensions": [
    {"field": "orders.ordered_at", "granularity": "quarter", "date_range": ["last year", "last month"]}
  ]
}
```

### Leave out the current period

A range that ends with `this month` includes the current month, which is not over yet. `whole_periods_only` leaves
it out.

```json
{
  "metrics": ["count(orders.*)"],
  "time_dimensions": [
    {"field": "orders.ordered_at", "granularity": "month", "date_range": ["last 6 months", "this month"]}
  ],
  "whole_periods_only": true
}
```

### Return every period, including empty ones

Group by `time_spine.timestamp` instead of a dataset's own date. Each dataset is counted by its own date: orders by
`ordered_at`, tweets by `tweeted_at`.

```json
{
  "metrics": ["count(orders.*)", "count(tweets.*)"],
  "time_dimensions": [
    {"field": "time_spine.timestamp", "granularity": "month", "date_range": "last 3 months"}
  ]
}
```

Your months and numbers depend on the day you built the demo.

| time_spine.timestamp | orders._count | tweets._count |
|----------------------|---------------|---------------|
| 2026-09-01T00:00:00 | 21455 | 7357 |
| 2026-10-01T00:00:00 | 18399 | 4952 |
| 2026-11-01T00:00:00 | 19515 | 4514 |

### Count the months with orders

`date_trunc` cuts a date to its period. Here it counts how many months of last year each store had orders.

```json
{
  "dimensions": ["stores.name"],
  "metrics": ["count_distinct(date_trunc('month', orders.ordered_at))"],
  "filters": ["orders.ordered_at in 'last year'"]
}
```

### Query in a time zone

`time_zone` reads timestamps and "now" on that zone's clock. The demo's dates have no zone, so here only
`last 7 days` follows New York.

```json
{
  "time_zone": "America/New_York",
  "metrics": ["count(orders.*)"],
  "time_dimensions": [
    {"field": "orders.ordered_at", "granularity": "day", "date_range": "last 7 days"}
  ]
}
```

## Add your own granularity

A datasource can define its own periods, such as a fiscal year that starts on 1 April. Add a `granularities` list to
the [datasource](../configuration/datasources.md)'s YAML file.

!!! note "Illustrative schema"
    The demo datasource has no custom granularities. The query runs once you add this one to it.

```yaml
granularities:
  - name: fiscal_year
    base: month
    multiple: 12
    origin: "2024-04-01"
```

<!-- doc-check: needs-setup -->
```json
{
  "metrics": ["sum(orders.order_total)"],
  "time_dimensions": [{"field": "orders.ordered_at", "granularity": "fiscal_year"}]
}
```

Each row is then one fiscal year, starting on 1 April.

## Reference

### Time points

A time point is a moment or a period. A period runs from its start up to the start of the next one.

| Form | Example | Means |
|------|---------|-------|
| Instant | `'2025-03-01 10:00:00'`, `'2025-03-01T10:00'` | That moment. Seconds and up to six fraction digits are optional. No zone offset. |
| Date | `'2025-03-15'` | The whole day after `in`, `not in` and in `date_range`. Midnight in any other comparison. |
| Month | `'2025-03'` | 1 March to 31 March. |
| Quarter | `'2025-Q1'` | 1 January to 31 March. |
| ISO week | `'2025-W05'` | Monday 27 January to Sunday 2 February. |
| Year | `'2025'` | 1 January to 31 December. |
| Relative | `'last month'` | A period counted from now. See [Relative tokens](#relative-tokens). |

A string is a time point only when you compare it with a date or timestamp, or use it in a `date_range`. A `Date`
field does not take a point finer than a day, such as `'last 6 hours'`. A `Time` field is a
[time of day](references.md#time-of-day): it takes no granularity and no `date_range`.

### Relative tokens

Upper and lower case are the same.

| Token | With now = Tuesday 2026-09-29 |
|-------|-------------------------------|
| `today`, `yesterday`, `tomorrow` | `yesterday` = 2026-09-28 |
| `this <unit>`, `last <unit>`, `next <unit>` | `last month` = 2026-08-01 to 2026-08-31 |
| `last N <units>`, `next N <units>` | `last 7 days` = 2026-09-22 to 2026-09-28 |
| `N <units> ago`, `N <units> from now` | `3 months ago` = 2026-06-01 to 2026-06-30 |
| `week to date`, `month to date`, `quarter to date`, `year to date` | `year to date` = 2026-01-01 to 2026-09-29 |

A `<unit>` is any [granularity](#granularities), built-in or custom. After a number, the plural `s` is optional:
`last 3 month` works, `last months` does not.

"Now" is the clock of the machine that runs SLayer. Every relative token in one query uses the same now. To pin it, set the environment variable
`SLAYER_NOW` to a date (`2025-07-15`) or a date and time without a zone (`2025-07-15T12:00:00`).

### Comparisons with a period

A comparison with a period `P` reads the period as a whole.

| Filter | Keeps rows |
|--------|------------|
| `x >= P` | From the start of `P`. |
| `x > P` | After the end of `P`. |
| `x < P` | Before the start of `P`. |
| `x <= P` | Up to the end of `P`. |
| `x = P`, `x in 'P'` | Inside `P`. |
| `x != P`, `x not in 'P'` | Outside `P`. |
| `x between P1 and P2` | From the start of `P1` to the end of `P2`. |

### Granularities

| Granularity | A period is |
|-------------|-------------|
| `second`, `minute`, `hour`, `day` | One second, minute, hour or day. |
| `week` | A week that starts on Monday. |
| `week_sunday` | A week that starts on Sunday. |
| `month`, `quarter`, `year` | A calendar month, quarter or year. |
| A custom name | A period the datasource defines. See [Custom granularities](#custom-granularities). |

A row's date is the start of its period.

### `date_range`

A key of a [time dimension](queries.md#time-dimensions). It picks the periods the query returns.

| Form | Example | Covers |
|------|---------|--------|
| One time point | `"last 3 months"`, `"2025-Q1"` | That period. |
| A pair | `["2025-01-15", "2025-03"]` | 15 January to 31 March. |
| An open pair | `["2025-01-01", null]`, `[null, "2025-03"]` | No limit on the `null` side. |

A date is its whole day here, so `["2025-01-01", "2025-12-31"]` includes 31 December. An end can also be a
[`{variable}`](filters.md#variables).

### Time buckets

`date_trunc('<unit>', x)` is the period that the date or timestamp `x` falls in. `<unit>` is any
[granularity](#granularities), in upper or lower case.

| Where | What it does |
|-------|--------------|
| `dimensions` | Groups by the period, like a time dimension at that granularity. |
| `time_dimensions`, `filters` | Works like any other date expression. |
| A metric | Aggregates the periods: `count_distinct(date_trunc('month', orders.ordered_at))`. |
| `order` | Sorts by a period the query also returns. |

The period of a date at `day` or coarser is a date. Any other period is a timestamp.

`month(x)` and the other [extraction functions](references.md#date-and-time-functions) return a number, not a
period: `month(orders.ordered_at)` is 1 to 12.

### `whole_periods_only`

A query key, `true` or `false`. Default `false`.

With `true`, every returned period is complete. The range's start moves back to the start of its period. Its end
moves back to the end of the last complete period, and never past now.

A monthly query with `"date_range": ["2025-01-15", "2025-03-10"]` returns all of January and February. An end that
already closes a period stays where it is.

### Time spine

`time_spine` is a built-in dataset with one field, `timestamp`. Every datasource has one. You do not need a table
for it.

- Each dataset joins the spine through one date field: its `default_time_dimension`, or else its only date or
  timestamp field with the [time role](datasets.md#the-time-role). `slayer inspect <datasource>.time_spine --type
  dataset` lists them.
- A dataset read through a [composite dataset](composite-datasets.md#place-each-member-on-the-time-spine) joins the
  spine on the date field the composite binds for it, when the composite has one. The same dataset read directly
  keeps its own date.
- The spine needs a start: a `date_range`, or a filter such as `time_spine.timestamp >= 'last year'`. Without an
  end, it stops at the current period.
- A period with no rows returns 0 for `count` and `count_distinct`, and NULL for other aggregations. Wrap a metric in
  `coalesce(..., 0)` to return 0.
- With other dimensions and no `population`, a group appears only when it has data in the range. Name a
  [`population`](queries.md#population) to return every group in every period.
- You cannot aggregate over `time_spine` itself or list its rows.
- A spine bucket inside an inner aggregation is a [filled inner level](expressions.md#finer-and-filled-inner-levels).
  By region, with the filters `time_spine.timestamp >= '2025-01-01'` and `time_spine.timestamp < '2025-02-01'`,
  `avg(coalesce(sum(orders.amount, partition_by=plus(date_trunc('day', time_spine.timestamp))), 0))` averages over
  all 31 days. It needs no spine time dimension, only the start.

### Custom granularities

A [datasource](../configuration/datasources.md)'s `granularities` list defines your own periods.

| Key | Type | What it does |
|-----|------|--------------|
| `name` | string | The name. It cannot be a reserved name such as `month` or `sum`. |
| `base` | string | A built-in granularity. |
| `multiple` | int | The period's length in `base` units. Default `1`. |
| `origin` | date or date-time | The start of one period. Default: a Monday for `week`, a Sunday for `week_sunday`, 1 January otherwise. |
| `renamed_from` | string | The former name. SLayer writes it when a name it renamed became reserved. |

Periods repeat every `multiple` × `base`, before and after `origin`. A custom granularity works wherever a built-in
one does: in a time dimension, `date_trunc`, a relative token such as `'last 2 fiscal_years'`, a field's
`granularity` and the units of [transforms](expressions.md#transform-functions).

### Time zones

A query's `time_zone` is an IANA name, such as `"America/New_York"`. The query then groups, filters and returns
timestamps on that zone's clock. Relative tokens, `whole_periods_only`, `now()` and `current_date()` use the zone's
current time too. So do the clock calls in a dataset's fields, aggregations and relationship conditions. A dataset's
filters keep the database's clock, so a dataset's rows never depend on the zone.

| `time_zone` on | What it does |
|----------------|--------------|
| A query | The zone to read timestamps in. The response's `time_zone` reports it. In a [query list](saved-and-multistage-queries.md#query-lists), a stage without one uses the final query's. |
| A [datasource](../configuration/datasources.md) | The zone its `DateTime` columns are stored in. |
| A [dataset field](datasets.md) | The zone this `DateTime` column is stored in. It overrides the datasource's. `civil` marks a local time that is never converted. |

| Field type | With a query `time_zone` |
|------------|--------------------------|
| `DateTimeTz` | Converted. It needs no stored zone. |
| `DateTime` | Converted from its stored zone. Without one, it is read as stored and the response warns `time_zone_undeclared`. |
| `Date`, and `DateTime` marked `civil` | Not converted. |

A query without `time_zone` converts nothing. Every [Tier 1 database](../database-support.md) converts, and so does
Athena. Databricks refuses a query that needs a conversion.

## Worth knowing

- <a id="time-bounds-do-not-clip-the-window"></a>**A time bound picks the periods returned, not the rows a transform
  reads.** `change`, `time_shift` and trailing windows still read rows from before the range. To cut those rows, put
  the bound in an earlier stage of a [query list](saved-and-multistage-queries.md#query-lists).
- **A date in a comparison is midnight.** On a timestamp, `x <= '2025-12-31'` stops at the start of 31 December.
  Write `x < '2026-01-01'` or `x in '2025-12-31'` instead.
- **`last 7 days` does not include today.** No `last N` or `next N` token includes the current period.
- **A range that starts or ends inside a period returns that period in part.** Set `whole_periods_only` to avoid it.
- **Relative tokens use SLayer's clock.** Without a `time_zone`, `now()` and `current_date()` use the database's
  clock.

## See also

- [Queries](queries.md#time-dimensions): the time dimension keys.
- [Filters](filters.md): every filter operator.
- [Expressions](expressions.md#transform-functions): `change`, `time_shift` and other functions over time.
- [Datasources](../configuration/datasources.md): where custom granularities and stored time zones go.
