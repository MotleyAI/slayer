# Time

SLayer reads time in three places. A time dimension groups rows into buckets of a granularity, such as `month`.
A `date_range` limits which buckets come back. A string compared with a date or timestamp is a time point: an
instant, or a period such as `'2025-Q1'` or `'last month'`.

```json
{
  "population": "orders",
  "metrics": ["sum(orders.order_total)"],
  "time_dimensions": [
    {"field": "orders.ordered_at", "granularity": "month", "date_range": "last 6 months"}
  ]
}
```

This returns one row for each of the six months before the current one.

Date functions (`date_part`, `date_diff`, `date_add`, `now()`, `current_date()`) are in
[References](references.md#date-and-time-functions).

## Examples

Every example runs on the bundled demo (`slayer datasources create demo --ingest`).

### Filter by a period

`in` keeps the rows inside the period. The other comparisons also take a period; see
[Comparisons with a period](#comparisons-with-a-period).

```json
{
  "population": "orders",
  "dimensions": ["orders.status"],
  "metrics": ["count(orders.*)"],
  "filters": ["orders.ordered_at in 'last month'"]
}
```

### Give a range two ends

A `[from, to]` range runs from the start of `from` to the end of `to`. Either end can be `null`.

```json
{
  "population": "orders",
  "metrics": ["count(orders.*)"],
  "time_dimensions": [
    {"field": "orders.ordered_at", "granularity": "quarter", "date_range": ["last year", "last month"]}
  ]
}
```

### Leave out the current period

`whole_periods_only` returns complete buckets only, so the current month is left out.

```json
{
  "population": "orders",
  "metrics": ["count(orders.*)"],
  "time_dimensions": [
    {"field": "orders.ordered_at", "granularity": "month", "date_range": ["last year", null]}
  ],
  "whole_periods_only": true
}
```

### Return every bucket, including empty ones

A time dimension on `time_spine.timestamp` returns every bucket in the range, with or without rows. Each dataset is
counted by its own date field: orders by `ordered_at`, tweets by `tweeted_at`.

```json
{
  "metrics": ["count(orders.*)", "count(tweets.*)"],
  "time_dimensions": [
    {"field": "time_spine.timestamp", "granularity": "month", "date_range": "last 3 months"}
  ]
}
```

### Group by a fiscal year

A datasource can define its own granularities. This one is a year that starts on 1 April. Add it to the datasource
definition; a time dimension then takes `"granularity": "fiscal_year"`. The demo defines no custom granularities.

```yaml
granularities:
  - name: fiscal_year
    base: month
    multiple: 12
    origin: "2024-04-01"
```

### Query in a time zone

`time_zone` reads timestamps and "now" as that zone's wall clock. The demo's `ordered_at` is a date, which has no
zone, so here only `last 7 days` follows New York.

```json
{
  "population": "orders",
  "time_zone": "America/New_York",
  "metrics": ["count(orders.*)"],
  "time_dimensions": [
    {"field": "orders.ordered_at", "granularity": "day", "date_range": "last 7 days"}
  ]
}
```

## Reference

### Time points

A time point is an instant or a period. A period runs from its start up to the start of the next one.

| Form | Example | Meaning |
|------|---------|---------|
| Instant | `'2025-03-01 10:00:00'`, `'2025-03-01T10:00'` | That moment. Seconds and up to six fraction digits are optional. No zone offset. |
| Date | `'2025-03-15'` | After `in` / `not in` and in `date_range`: the whole day. In any other comparison: midnight at the start of the day. |
| Month | `'2025-03'` | 1 March to 31 March. |
| Quarter | `'2025-Q1'` | 1 January to 31 March. |
| ISO week | `'2025-W05'` | Monday 27 January to Sunday 2 February. |
| Year | `'2025'` | 1 January to 31 December. |
| Relative token | `'last month'` | A period counted from now. See [Relative tokens](#relative-tokens). |

A string is a time point only when it is compared with a date or timestamp value, or used in a `date_range`.
A date field does not take a time point finer than a day, such as `'last 6 hours'`.
A `Time` field is a [time of day](references.md#time-of-day), with no granularity and no `date_range`.

### Relative tokens

Upper and lower case are the same.

| Token | With now = Tuesday 2026-09-29 |
|-------|-------------------------------|
| `today`, `yesterday`, `tomorrow` | `yesterday` = 2026-09-28 |
| `this <unit>`, `last <unit>`, `next <unit>` | `last month` = 2026-08-01 to 2026-08-31 |
| `last N <units>`, `next N <units>` | `last 7 days` = 2026-09-22 to 2026-09-28 |
| `N <units> ago`, `N <units> from now` | `3 months ago` = 2026-06-01 to 2026-06-30 |
| `week to date`, `month to date`, `quarter to date`, `year to date` | `year to date` = 2026-01-01 to 2026-09-29 |

`<unit>` is any [granularity](#granularities), built-in or custom. After a number, the plural `s` is optional.
`N <units> ago` is the single unit N steps back.

"Now" is the SLayer host's local time, read once for each query. The environment variable `SLAYER_NOW` pins it to
a date (`2025-07-15`) or a date-time without a zone (`2025-07-15T12:00:00`).

### Comparisons with a period

A comparison with a period `P` reads the period as a whole.

| Filter | Keeps rows |
|--------|------------|
| `x >= P` / `x > P` | From the start of `P` / after the end of `P`. |
| `x < P` / `x <= P` | Before the start of `P` / up to the end of `P`. |
| `x = P`, `x in 'P'` | Inside `P`. |
| `x != P`, `x not in 'P'` | Outside `P`. |
| `x between P1 and P2` | From the start of `P1` to the end of `P2`. |

### Granularities

| Granularity | A bucket is |
|-------------|-------------|
| `second`, `minute`, `hour`, `day` | One second, minute, hour or day. |
| `week` | A week that starts on Monday (ISO). |
| `week_sunday` | A week that starts on Sunday. |
| `month`, `quarter`, `year` | A calendar month, quarter or year. |
| a custom name | A bucket the datasource defines. See [Custom granularities](#custom-granularities). |

A bucket's value is its start.

### `date_range`

A key of a [time dimension](queries.md#time-dimensions). It limits the buckets the query returns.

| Form | Example | Covers |
|------|---------|--------|
| One time point | `"last 3 months"`, `"2025-Q1"` | That period. |
| `[from, to]` | `["2025-01-15", "2025-03"]` | From the start of `from` to the end of `to`: 15 January to 31 March. |
| Open range | `["2025-01-01", null]`, `[null, "2025-03"]` | No limit on the `null` side. |

A date is its whole day here, so `["2025-01-01", "2025-12-31"]` includes all of 31 December. A bound can also be a
[`{variable}`](filters.md#variables).

### Time buckets

`date_trunc('<unit>', expr)` is the bucket of a date or timestamp expression. `<unit>` is any
[granularity](#granularities), in upper or lower case. It works in `dimensions`, `time_dimensions`, `filters`,
`order` and inside metrics: `count_distinct(date_trunc('month', orders.ordered_at))` counts the months that have
orders. In `dimensions`, it is the same as a time dimension at that granularity. In `order`, it sorts by a bucket
the query also returns.

A bucket of a date at `day` or coarser is a date. Any other bucket is a timestamp.

`month(x)` and the other [extraction functions](references.md#date-and-time-functions) return a number, not a
bucket: `month(orders.ordered_at)` is 1 to 12.

### `whole_periods_only`

A query key. Boolean, default `false`.

With `true`, the start of a time dimension's range moves back to the start of its bucket. The end moves back to the
end of the last complete bucket, and never past now. Every returned bucket is then complete, and the current bucket is left out. A monthly query with
`"date_range": ["2025-01-15", "2025-03-10"]` returns January and February, both in full.

### Time spine

`time_spine` is a built-in dataset with one field, `timestamp`. Every datasource has one. It is not stored.

- A dataset joins the spine through one date or timestamp field: its `default_time_dimension`, or else its only
  date or timestamp field. `slayer inspect <datasource>.time_spine --type dataset` lists these fields.
- The spine needs a start: a `date_range`, or a filter such as `time_spine.timestamp >= 'last year'`. Without an end,
  it stops at the current bucket.
- A bucket without rows returns 0 for `count` and `count_distinct`, and NULL for other aggregations. Use `coalesce(..., 0)` to return 0.
- With other dimensions and no `population`, a group appears only when it has data in the range. Name a
  [`population`](queries.md#population) to return every group in every bucket.
- You cannot aggregate over `time_spine` itself or list its rows.

### Custom granularities

A [datasource](../configuration/datasources.md)'s `granularities` list defines named buckets.

| Key | Type | What it does |
|-----|------|--------------|
| `name` | string | The granularity's name. It cannot be a built-in name such as `month` or `sum`. |
| `base` | string | A built-in granularity. |
| `multiple` | int | The bucket's length in `base` units. Default `1`. |
| `origin` | date or date-time | The start of one bucket. Default: a Monday for `week`, a Sunday for `week_sunday`, 1 January otherwise. |
| `renamed_from` | string | The former name. SLayer writes it when it renames a granularity whose name became reserved. |

Buckets repeat every `multiple` × `base`, before and after `origin`. A custom granularity works wherever a built-in one does: a time dimension's `granularity`, `date_trunc`,
relative tokens (`'last 2 fiscal_years'`), a dataset field's `granularity` and the units of
[transforms](expressions.md#transform-functions). Its name matches in upper or lower case.

### Time zones

A query's `time_zone` is an IANA name such as `"America/New_York"`. The query then buckets, filters and returns
timestamps as that zone's wall clock. Relative tokens, `whole_periods_only`, `now()` and `current_date()` use the
zone's current time.

| `time_zone` on | What it does |
|----------------|--------------|
| a query | The zone to read timestamps in. The response's `time_zone` reports it. In a [query list](saved-and-multistage-queries.md#query-lists), a stage without one uses the final query's. |
| a [datasource](../configuration/datasources.md) | The zone its `DateTime` columns are stored in. |
| a [dataset field](datasets.md) | The zone this `DateTime` column is stored in. Overrides the datasource's. `civil` marks a local time that is never converted. |

| Field type | Under a query `time_zone` |
|------------|---------------------------|
| `DateTimeTz` | Converted. The value is an instant and needs no stored zone. |
| `DateTime` | Converted from its stored zone. Without one it is read as stored, and the response carries a `time_zone_undeclared` warning. |
| `Date`, and `DateTime` with `civil` | Not converted. |

A query without `time_zone` converts nothing, whatever zones its datasets declare. A
[Tier 2 database](../database-support.md) other than MotherDuck refuses a query that needs a conversion.

## Worth knowing

- <a id="time-bounds-do-not-clip-the-window"></a>**A time bound limits the buckets returned, not the rows a
  transform reads.** `change`, `time_shift` and trailing windows still read rows from before the range. This holds
  for a `date_range` and for a `>=`, `<` or `in` filter on the time dimension's field. To cut the rows themselves,
  apply the bound in an earlier stage of a [query list](saved-and-multistage-queries.md#query-lists).
- **A date in a comparison is midnight.** On a timestamp field, `x <= '2025-12-31'` stops at the start of
  31 December. Write `x < '2026-01-01'` instead.
- **`last 7 days` does not include today.** The same holds for every `last N` and `next N` token.
- **A range that starts or ends inside a bucket returns that bucket in part.** Set `whole_periods_only` to avoid
  it.
- **Relative tokens use the SLayer host's clock.** Without a `time_zone`, `now()` and `current_date()` use the
  database's clock.
