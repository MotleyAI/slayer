# queries/time-points Specification

## Purpose
Defines time points — instants, period literals and relative tokens — and how a string literal compared with a temporal expression, or used as a date range bound, is interpreted, typed, lowered and snapped, identically in every query position and on every dialect.

## Requirements

### Requirement: A time literal is an instant or a period

A string literal compared with a temporal operand, or used as a `date_range` element, SHALL be read as a time point. An **instant** is an ISO date-time with a time part (`YYYY-MM-DD HH:MM[:SS[.fraction]]`, at most six fractional digits, `T` accepted as the separator; a zone offset is not accepted), or an ISO date `YYYY-MM-DD` compared with a temporal operand by `=`, `!=`, `<`, `<=`, `>`, `>=`, `BETWEEN` or `NOT BETWEEN`, which is the instant at its midnight. A **period** is a half-open interval `[start, next_start)` written as a period literal — `YYYY` (year), `YYYY-Qn` (quarter, n in 1..4), `YYYY-MM` (month), `YYYY-Www` (ISO-8601 week, Monday-anchored, regardless of any time dimension's granularity), and `YYYY-MM-DD` (day) only as a `date_range` element or as the right-hand side of a single-string `in` / `not in` — or as a relative token. The same reading SHALL apply to a value bound into the comparison through a variable. A string compared with a temporal operand that is none of these, or a period literal naming a non-existent period (month 13, `2025-02-29`, week 53 of a year with 52 ISO weeks), SHALL fail with a typed error listing the accepted forms.

#### Scenario: Period literals expand to half-open ranges

- **WHEN** a filter compares a TIMESTAMP column with `'2025'`, `'2025-Q1'`, `'2025-03'` and `'2025-W05'` using `=`, and another is `ts in '2025-03-15'`
- **THEN** the rows matched are exactly those in `[2025-01-01, 2026-01-01)`, `[2025-01-01, 2025-04-01)`, `[2025-03-01, 2025-04-01)`, `[2025-01-27, 2025-02-03)` and `[2025-03-15, 2025-03-16)` respectively, by executed values on SQLite and DuckDB

#### Scenario: ISO week 53 and leap day

- **WHEN** a filter uses `= '2020-W53'` or `in '2024-02-29'`
- **THEN** they resolve to `[2020-12-28, 2021-01-04)` and `[2024-02-29, 2024-03-01)`

#### Scenario: Non-existent periods are rejected

- **WHEN** a filter compares a temporal column with `'2021-W53'`, `'2025-02-29'`, `'2025-13'` or `'2025-Q5'`
- **THEN** the query fails with the typed time-literal error listing the accepted forms

#### Scenario: Unparseable string against a temporal operand is rejected

- **WHEN** a filter compares a TIMESTAMP column with `'last fortnight'` or `'2025/01/01'`
- **THEN** the query fails with the typed time-literal error listing the accepted forms, and no SQL is executed

#### Scenario: An instant keeps a plain comparison

- **WHEN** a filter is `ts <= '2024-12-31 12:00:00'`, `ts = '2024-06-01T10:00:00'` or `ts <= '2024-12-31'`
- **THEN** it matches exactly the rows the plain comparison against that instant matches, the date-only form against `2024-12-31 00:00:00`

#### Scenario: Zone offsets are rejected

- **WHEN** a TIMESTAMP column is compared with `'2025-01-01 10:00:00Z'` or `'2025-01-01 10:00:00+02:00'`
- **THEN** the query fails with the typed time-literal error

#### Scenario: Date-only literal inside a measure

- **WHEN** a measure is `count(*) FILTER (WHERE created_at <= '2024-04-10')`, and another is `sum(CASE WHEN created_at > '2024-04-10' THEN 1 ELSE 0 END)`, over orders at `2024-03-05 08:00` and `2024-04-10 09:30`, both as query measures and as saved model measures
- **THEN** they yield 1 and 1, on SQLite and DuckDB

#### Scenario: Date-only literal against a DATE column

- **WHEN** a filter is `order_date <= '2024-04-10'` on a DATE column
- **THEN** it matches the rows dated on or before 2024-04-10, as before

#### Scenario: Date-only value bound through a variable

- **WHEN** a filter is `created_at <= '{cutoff}'` and the variable `cutoff` is `'2024-04-10'`, whether as a saved default or a value passed at execution
- **THEN** it matches the rows at or before `2024-04-10 00:00:00`

### Requirement: Relative tokens resolve against one clock reading

A relative token SHALL be matched case-insensitively with whitespace collapsed, and SHALL denote a period computed from "now", read once per query execution from the engine's clock (the SLayer host's local wall-clock time unless pinned by `SLAYER_NOW` — see "SLAYER_NOW pins the default clock"; arithmetic is naive wall-clock). Under a stage's effective time zone (`queries/time-zones`), "now" SHALL be that one reading taken in the zone's wall clock. The grammar is closed: `today`, `yesterday`, `tomorrow`; `this <unit>`, `last <unit>`, `next <unit>` (the current, previous and next unit); `last N <units>` and `next N <units>` (the N whole units immediately before or after the current unit, excluding the current unit); `N <units> ago` and `N <units> from now` (the single unit N steps before or after the current one); `week to date`, `month to date`, `quarter to date`, `year to date` (`[start of the current unit, start of tomorrow)`). `<unit>` is any time granularity (`second`, `minute`, `hour`, `day`, `week`, `week_sunday`, `month`, `quarter`, `year`) or a custom granularity defined on the query's datasource (`queries/custom-granularities`), with an optional plural `s`; `week` is Monday-anchored and `week_sunday` Sunday-anchored. A custom unit's current unit is the custom bucket containing now, its steps are the adjacent custom buckets, and it is a sub-day unit when its base is `hour`, `minute` or `second`; a custom unit resolves against the datasource the query runs against, and a name that datasource does not define is not a unit. N is a positive integer. The clock SHALL be the engine's own; without a time zone, SQL-side `now()` / `current_date()` (`queries/date-functions`) read the database clock, and under one they read the same reading in the zone.

#### Scenario: Calendar tokens

- **WHEN** the clock reads `2026-09-29 12:00:00` (a Tuesday) and filters use `today`, `yesterday`, `this month`, `last month`, `this quarter`, `last year`, `this week`, `this week_sunday`
- **THEN** they resolve to `[2026-09-29, 2026-09-30)`, `[2026-09-28, 2026-09-29)`, `[2026-09-01, 2026-10-01)`, `[2026-08-01, 2026-09-01)`, `[2026-07-01, 2026-10-01)`, `[2025-01-01, 2026-01-01)`, `[2026-09-28, 2026-10-05)` and `[2026-09-27, 2026-10-04)` respectively

#### Scenario: last N excludes the current unit

- **WHEN** the clock reads `2026-09-29 12:00:00` and filters use `last 7 days`, `last 3 months`, `next 2 days` and `last 6 hours`
- **THEN** they resolve to `[2026-09-22, 2026-09-29)`, `[2026-06-01, 2026-09-01)`, `[2026-09-30, 2026-10-02)` and `[2026-09-29 06:00:00, 2026-09-29 12:00:00)`

#### Scenario: Single-unit offsets and to-date tokens

- **WHEN** the clock reads `2026-09-29 12:00:00` and filters use `3 months ago`, `2 days from now`, `year to date` and `week to date`
- **THEN** they resolve to `[2026-06-01, 2026-07-01)`, `[2026-10-01, 2026-10-02)`, `[2026-01-01, 2026-09-30)` and `[2026-09-28, 2026-09-30)`

#### Scenario: Rollover and sub-second clock readings

- **WHEN** the clock reads `2027-01-01 00:00:00.500` and filters use `last month`, `last quarter`, `yesterday` and `last 1 second`
- **THEN** they resolve to `[2026-12-01, 2027-01-01)`, `[2026-10-01, 2027-01-01)`, `[2026-12-31, 2027-01-01)` and `[2026-12-31 23:59:59, 2027-01-01 00:00:00)`

#### Scenario: Case and whitespace are normalised

- **WHEN** a filter uses `'Last   Month'`
- **THEN** it resolves exactly as `'last month'`

#### Scenario: The clock is read once per execution

- **WHEN** a multi-stage query whose stages and a spliced query-backed model all use relative tokens is executed with a clock that returns a later value on each call
- **THEN** the clock is called exactly once and every stage resolves against that one reading

#### Scenario: A new day yields new SQL

- **WHEN** the same query using `last 7 days` is prepared with clocks reading two different days
- **THEN** the generated SQL differs, so a cached result for one day is never served for the other

#### Scenario: Relative tokens keep the result cache

- **WHEN** `ordered_at >= 'last 7 days'` is executed twice with caching on and a clock reading the same day
- **THEN** the second run is served from the cache

#### Scenario: Custom-granularity units

- **WHEN** the clock reads `2026-09-29 12:00:00`, the datasource defines `fiscal_year = {base: year, origin: 2000-04-01}` and `quarter_hour = {base: minute, multiple: 15}`, and filters on a TIMESTAMP column use `this fiscal_year`, `last fiscal_year`, `last 2 fiscal_years`, `1 fiscal_year ago` and `last 2 quarter_hours`
- **THEN** they resolve to `[2026-04-01, 2027-04-01)`, `[2025-04-01, 2026-04-01)`, `[2024-04-01, 2026-04-01)`, `[2025-04-01, 2026-04-01)` and `[2026-09-29 11:30:00, 2026-09-29 12:00:00)`, by executed values on SQLite and DuckDB

#### Scenario: Custom unit outside its datasource

- **WHEN** a query against a datasource that defines no granularities filters `ordered_at >= 'last fiscal_year'`
- **THEN** the query fails with the typed time-literal error listing the accepted forms

#### Scenario: Sub-day custom unit against a DATE column

- **WHEN** a filter compares a DATE column with `'last 2 quarter_hours'`
- **THEN** the query fails with the typed error stating that the column has day resolution

#### Scenario: Tokens read the clock in the query zone

- **WHEN** the clock reads the instant `2025-01-01 03:30:00Z` and a query with `time_zone: America/New_York` filters `ordered_at = 'today'`
- **THEN** `today` resolves to `[2024-12-31, 2025-01-01)` in New York wall clock

### Requirement: Temporal operands and time-literal typing

A temporal operand SHALL be an operand that `queries/date-functions` ("Date operands must be temporal") types DATE or TIMESTAMP — including `min`, `max`, `first` or `last` with `partition_by=` or a window, a bucket `date_trunc(unit, x)` in any position (typed per `queries/date-functions` › A bucket has one logical type on every dialect), and with an ISO string literal that is a value argument of a conditional in the operand typed as a date value when the whole operand then types temporal. Time-point semantics SHALL apply only to comparisons with a temporal operand. A relative token, or a single-string `in` / `not in`, against an operand that is not temporal SHALL fail with the date-operand type error date functions raise, naming the operand and the remedy (declare the column's type), except against an extraction, which fails per `queries/date-functions` › Extraction compared with a date-shaped literal is refused. A plain date or date-time string compared with a non-temporal operand SHALL keep its existing plain-literal meaning. A sub-day point (an instant with a non-midnight time part, or a relative token at `hour`, `minute` or `second`) against a DATE operand SHALL fail with a typed error.

#### Scenario: Temporal aggregate in a measure filter

- **WHEN** a query grouped by customer has the filter `max(ordered_at) >= 'last month'`
- **THEN** only customers whose latest order falls on or after the start of last month are returned, by executed values on SQLite and DuckDB

#### Scenario: Joined, derived and stage columns are temporal

- **WHEN** filters compare `customers.created_at` (joined), a derived TIMESTAMP column, and a stage column recorded as TIMESTAMP with `'2025-Q1'` using `=`
- **THEN** each restricts to `[2025-01-01, 2025-04-01)` identically to the same filter on a base column

#### Scenario: Relative token against an untyped column

- **WHEN** a filter compares a column with no recorded type with `'last month'`
- **THEN** the query fails with the typed error naming the column and the remedy

#### Scenario: Date string against a text column keeps its meaning

- **WHEN** a filter is `code = '2025'` on a TEXT column
- **THEN** it matches rows whose value is the string `2025`, as before

#### Scenario: Sub-day point against a DATE column

- **WHEN** a filter compares a DATE column with `'last 6 hours'` or `'2025-01-01 10:00:00'`
- **THEN** the query fails with the typed error stating that the column has day resolution

#### Scenario: Date-function, interval and conditional operands

- **WHEN** the clock reads `2026-09-29 12:00:00` and filters are `date_add(ordered_at, 1, 'day') >= 'last month'`, `ordered_at - interval(1, 'day') < '2025-Q1'` and `coalesce(shipped_at, ordered_at) in '2025-Q1'`
- **THEN** they match exactly the rows with `ordered_at >= 2026-07-31`, `ordered_at < 2025-01-02`, and `coalesce(shipped_at, ordered_at)` in `[2025-01-01, 2025-04-01)` respectively, by executed values on SQLite and DuckDB

#### Scenario: ISO literal inside a conditional operand

- **WHEN** a filter is `coalesce(shipped_at, '2099-12-31') >= 'last month'`
- **THEN** unshipped orders match

#### Scenario: Bad date-function operand is named

- **WHEN** a filter is `date_add(status, 1, 'day') >= 'last month'` on a TEXT `status`
- **THEN** the query fails with the date-operand type error naming `status`

#### Scenario: Bucket nested in an aggregate against a time point

- **WHEN** the clock reads `2026-09-29 12:00:00` and a query grouped by customer has the filter `max(date_trunc('month', ordered_at)) >= 'last month'`
- **THEN** only customers with an order on or after 2026-08-01 are returned, by executed values on SQLite and DuckDB

#### Scenario: Sub-day point against a day bucket of a DATE

- **WHEN** a filter compares `date_add(date_trunc('month', order_date), 1, 'day')` over a DATE column with `'2025-01-01 10:00:00'`
- **THEN** the query fails with the typed error stating that the operand has day resolution

### Requirement: Comparisons against a period use period semantics

A comparison between a temporal operand `x` and a period `P` SHALL mean: `x >= P` ⇔ `x >= start(P)`; `x > P` ⇔ `x >= next_start(P)`; `x < P` ⇔ `x < start(P)`; `x <= P` ⇔ `x < next_start(P)`; `x = P` ⇔ `start(P) <= x < next_start(P)`; `x != P` ⇔ `x < start(P) or x >= next_start(P)`. `x BETWEEN a AND b` SHALL mean `x >= a and x <= b` and `x NOT BETWEEN a AND b` its negation, each bound read by its own kind. A literal on the left of the operator SHALL mean the mirrored comparison. A date-only literal in these comparisons is an instant, not a period. The same filter SHALL return the same rows on every dialect.

#### Scenario: Date-only bounds cover whole days

- **WHEN** a TIMESTAMP column holds rows at `2024-01-01 00:00`, `2024-01-01 10:00`, `2024-12-31 00:00` and `2024-12-31 10:00`, and filters are `ts <= '2024-12-31'`, `ts > '2024-01-01'`, `ts = '2024-01-01'`, `ts != '2024-01-01'` and `ts BETWEEN '2024-01-01' AND '2024-12-31'`
- **THEN** they match the first three rows, the last three rows, the `2024-01-01 00:00` row, the last three rows, and the first three rows respectively — the plain comparisons against midnight — identically on SQLite and DuckDB

#### Scenario: Literal on the left mirrors the comparison

- **WHEN** a filter is `'2025-Q1' <= ts`
- **THEN** it matches exactly the rows `ts >= '2025-Q1'` matches

#### Scenario: Relative bound in a comparison

- **WHEN** the clock reads `2026-09-29 12:00:00` and a filter is `ts >= 'last month'`
- **THEN** it matches exactly the rows with `ts >= 2026-08-01`

#### Scenario: Whole day through single-string in

- **WHEN** the same rows are filtered by `ts in '2024-12-31'` and `ts not in '2024-12-31'`
- **THEN** they match the two Dec-31 rows and the two Jan-1 rows respectively

### Requirement: Single-string in tests period membership

`x in '<time point>'` SHALL mean `x = P` and `x not in '<time point>'` SHALL mean `x != P`. An `in` / `not in` whose right-hand side is a tuple or list SHALL keep its value-list meaning, even when its single element is a period literal.

#### Scenario: Period membership

- **WHEN** filters are `ordered_at in '2025-Q1'` and `ordered_at not in 'this month'`
- **THEN** they match the rows inside, respectively outside, the period

#### Scenario: Tuple keeps list meaning

- **WHEN** a filter on a TEXT column is `code in ('2025-Q1',)`
- **THEN** it matches rows whose value equals the string `2025-Q1`

### Requirement: Sub-day bounds are independent of SQLite timestamp spelling

On SQLite, comparisons between a temporal operand and a time point SHALL return the same rows whether values are stored as date-only ISO text or as ISO timestamps with a space or `T` separator; sub-day comparisons resolve to milliseconds.

#### Scenario: T-separated storage

- **WHEN** a SQLite table stores `2025-03-01T09:30:00` and `2025-03-01T10:30:00`, and the filter is `ts < '2025-03-01 10:00:00'`
- **THEN** exactly the `09:30` row is matched, the same as with space-separated storage

#### Scenario: Date-only text in a TIMESTAMP column

- **WHEN** a SQLite TIMESTAMP column stores `2025-03-01` and `2025-03-01 00:00:00`, and the filters are `ts = '2025-03-01'` and `ts >= '2025-03-01 00:00:00'`
- **THEN** both rows match each filter

### Requirement: A granularity call is an expression in every position

A bucket `date_trunc(unit, expr)` — `unit` a granularity per `queries/date-functions` › date_trunc is the granularity call, and `expr` any expression typed DATE or TIMESTAMP (a bare or dotted column reference being the one-leaf case) — SHALL denote `expr` truncated to that granularity, with the same per-dialect bucketing as a time dimension. The bucket SHALL take its operand's phase, like every other scalar function: a row value over a row-level `expr`, an attached value over one reading explicitly grained aggregates, a measure value over an aggregate. It SHALL be legal wherever its operand is legal and wherever a date-part extraction of that operand (`year(expr)`) is: filters, aggregation sources and parameters, measures, order keys, computed-dimension sub-expressions and arithmetic. A whole `dimensions` or `time_dimensions` entry of that shape SHALL keep its time-dimension rewrite, and an order key of that shape SHALL keep its projected-time-dimension rule (`queries/time-dimensions` › Functional granularity order key). A comparison between `date_trunc(unit, expr)` and a time point SHALL return exactly the rows (or, for a measure-valued `expr`, the cells) of the equivalent bound on `expr`. A `date_trunc` call of any other shape (no or extra arguments, a non-literal unit, `*`, keyword arguments) SHALL fail with the typed error naming the required `date_trunc(unit, expr)` shape and the valid granularities; an argument that does not type DATE or TIMESTAMP SHALL fail with the date-operand type error naming the operand. What `expr` reads SHALL never make a well-shaped call a shape error.

#### Scenario: Granularity call in a filter

- **WHEN** a filter is `date_trunc('month', created_at) >= '2024-03-15'`
- **THEN** it matches exactly the rows with `created_at >= 2024-04-01`, by executed values on SQLite and DuckDB

#### Scenario: Granularity calls compared with each other

- **WHEN** a filter is `date_trunc('month', shipped_at) = date_trunc('month', ordered_at)`
- **THEN** it matches the rows shipped in the month they were ordered

#### Scenario: Granularity call inside a measure and a computed dimension

- **WHEN** a query has the measure `count_distinct(date_trunc('month', created_at))` and the computed dimension `{"field": "date_trunc('year', created_at)", "alias": "y"}`
- **THEN** the measure counts distinct months and the dimension groups by year bucket, by executed values on SQLite and DuckDB

#### Scenario: Granularity call over an expression

- **WHEN** a filter is `date_trunc('month', coalesce(shipped_at, created_at)) >= '2024-03-15'` and a computed dimension is `{"field": "date_trunc('year', CAST(created_txt AS DATE))", "alias": "y"}`
- **THEN** the filter matches exactly the rows whose coalesced timestamp is at or after 2024-04-01 and the dimension groups by the year of the cast value, by executed values on SQLite and DuckDB

#### Scenario: Wrong-shape granularity call in a filter

- **WHEN** a filter contains `date_trunc('month')`, `date_trunc('month', a, b)`, `date_trunc(unit_col, created_at)` or `date_trunc('month', *)`
- **THEN** the query fails with the typed error naming the `date_trunc(unit, expr)` shape and the valid granularities

#### Scenario: Non-temporal granularity argument

- **WHEN** a filter contains `date_trunc('month', upper(x)) >= '2024-01-01'`
- **THEN** the query fails with the date-operand type error naming `upper(x)`

#### Scenario: Granularity call against an instant

- **WHEN** filters are `date_trunc('month', created_at) = '2025-03-15 10:00:00'` and `date_trunc('month', created_at) = '2025-03-01 00:00:00'`
- **THEN** the first matches no rows and the second matches the March rows

#### Scenario: Bucket of an aggregate as a measure, a measure filter and an order key

- **WHEN** a query on `orders` has `dimensions=["orders.region"]` and, in separate queries, the measure `date_trunc('month', max(orders.ordered_at))`, the measure `sum(orders.amount)` with the filter `date_trunc('month', max(orders.ordered_at)) >= '2024-03-01'`, and the order key `date_trunc('month', max(orders.ordered_at))` descending
- **THEN** the measure is each region's latest order month (North February, South and the NULL region March), the filter keeps exactly the South and NULL-region cells, and the order key sorts those before North, by executed values on SQLite and DuckDB

#### Scenario: Bucket of a grained aggregate inside an aggregation source

- **WHEN** a query on `orders` has the measure `count_distinct(date_trunc('month', min(orders.ordered_at, partition_by=orders.customer_id)))`
- **THEN** it counts the distinct cohort months, by hand-computed executed values

### Requirement: Time bounds from any spelling are frame bounds

A time bound on a time dimension's column SHALL narrow the visible buckets without clipping the rows a trailing window or `time_shift` reads, whether written as a `date_range`, a range comparison (`<`, `<=`, `>`, `>=`, `BETWEEN`) against a time point — an instant, date-only included, or a period — a period `=` / single-string `in`, or a comparison of `date_trunc(unit, col)` with a time point. A comparison against an instant with `=`, a date-only `=` included, and any `!=` / `not in` against a period, SHALL remain an ordinary row filter.

#### Scenario: Relative bound does not clip a trailing window

- **WHEN** a monthly query with `sum(revenue, window='90d')` has the filter `created_at in 'last 3 months'`
- **THEN** the earliest visible month's value includes rows from before its start, and equals the value produced with `date_range: "last 3 months"` and with explicit `>=` / `<` bounds

#### Scenario: Period bound does not clip time_shift

- **WHEN** a monthly query with `time_shift(sum(revenue), -1)` has the filter `date_trunc('month', created_at) >= '2025-01'`
- **THEN** the January row's shifted value is December's total

#### Scenario: Period equality is a frame bound, instant equality is not

- **WHEN** a windowed query filters `created_at in '2024-06-01'`, and others filter `created_at = '2024-06-01 00:00:00'` and `created_at = '2024-06-01'`
- **THEN** the first reaches back before June 1 for its window like a range bound, and the other two restrict the window's input rows to that instant

#### Scenario: Date-only range bound is a frame bound

- **WHEN** a monthly query with `sum(revenue, window='90d')` has the filter `created_at >= '2025-01-01'`
- **THEN** the January value includes rows from before January 1, exactly as with `created_at >= '2025-01-01 00:00:00'`

### Requirement: whole_periods_only snaps frame bounds to earlier bucket boundaries

With `whole_periods_only`, for each column carrying time dimensions (model or stage), every frame bound on that column SHALL snap to the latest bucket boundary at or before it, where the effective upper bound is the earlier of the stated exclusive upper bound and now (now when no upper bound is stated). The boundary SHALL be the earliest among the floors at each granularity of that column's time dimensions, built-in or custom (`queries/custom-granularities`). Bounds under `or` / `not`, and bounds on other columns, SHALL be untouched. When two time dimensions on one column have granularities of which neither nests into the other (`week` with `month`; nesting per `queries/custom-granularities`), a structured warning SHALL name the pair. A query with `whole_periods_only` and no time dimension but a dimension that is an extraction of a temporal value SHALL fail with a typed error naming the `date_trunc('<part>', <expr>)` remedy built from that extraction.

#### Scenario: Snapping at month granularity

- **WHEN** the clock reads `2026-09-29 12:00:00`, `whole_periods_only` is set, and a monthly time dimension has `date_range` `["2025-01-15", "2025-03-10"]`, `["2025-01-01", "2025-03-31"]`, `"this year"`, or no range
- **THEN** the returned months are Jan–Feb 2025, Jan–Mar 2025, Jan–Aug 2026, and every month before September 2026 respectively, each computed over its whole month

#### Scenario: Current incomplete bucket excluded at sub-day granularity

- **WHEN** the clock reads `2026-09-29 12:30:00` and an hourly query with `whole_periods_only` has rows at `2026-09-28 15:00`, `2026-09-29 11:10` and `2026-09-29 12:10`
- **THEN** the `15:00` and `11:00` buckets are returned and the `12:00` bucket is not

#### Scenario: Snapped filter bounds

- **WHEN** a monthly query with `whole_periods_only` has the filter `created_at >= '2025-01-15' AND status = 'paid'`
- **THEN** the lower bound snaps to `2025-01-01` and the `status` condition is unchanged

#### Scenario: Two granularities on one column

- **WHEN** a query with `whole_periods_only` has day and month time dimensions on `created_at` and the lower bound `2025-01-15`
- **THEN** the lower bound snaps to `2025-01-01` for both, in either declaration order

#### Scenario: Non-nesting granularities warn

- **WHEN** a query with `whole_periods_only` has week and month time dimensions on one column
- **THEN** it executes and returns a structured warning naming the two granularities

#### Scenario: Lower bound in the future

- **WHEN** a query with `whole_periods_only` has a lower bound after now
- **THEN** the result is empty

#### Scenario: whole_periods_only with a trailing window

- **WHEN** a monthly query with `sum(revenue, window='90d')` and `whole_periods_only` has `date_range: "last 3 months"`
- **THEN** it returns the three complete months, and the earliest month's window reaches before its start

#### Scenario: Snapping to custom boundaries

- **WHEN** the clock reads `2026-09-29 12:00:00`, `whole_periods_only` is set, and a `fiscal_year` (April origin) time dimension on `order_date` over rows 2024-03-15 (10), 2024-04-02 (20), 2025-03-31 (30), 2025-04-01 (40) has `date_range: ["2024-05-01", "2025-12-31"]`
- **THEN** the bounds snap to 2024-04-01 and 2025-04-01 and the only row is 2024-04-01: 50

#### Scenario: Month with a mid-month custom granularity warns

- **WHEN** a query with `whole_periods_only` has `month` and `billing_month` (`{base: month, origin: 2000-01-15}`) time dimensions on one column
- **THEN** it executes and returns a structured warning naming the two granularities

#### Scenario: Extraction-only dimensions name the bucket remedy

- **WHEN** a query with `whole_periods_only` has the dimension `month(created_at)` and no time dimension
- **THEN** it fails with the typed error suggesting `date_trunc('month', created_at)`

### Requirement: Time bounds render on every Tier-1 dialect

The SQL emitted for time-point comparisons, `date_range` bounds and `date_trunc` buckets in expressions SHALL render on every Tier-1 dialect (SQLite, DuckDB, Postgres, MySQL, MariaDB, ClickHouse, BigQuery, Snowflake, T-SQL, Trino, Presto, Spark, Redshift) as valid SQL that compares against the resolved bounds.

#### Scenario: Emission per dialect

- **WHEN** a query with `date_range: "2025-Q1"`, the filter `ts > 'last 6 hours'` and the filter `date_trunc('month', ts) = date_trunc('month', shipped_at)` is rendered for each Tier-1 dialect
- **THEN** each rendering is valid for that dialect and compares against `2025-01-01`, `2025-04-01` and the resolved sub-day bound

### Requirement: SLAYER_NOW pins the default clock

An engine built without an explicit clock SHALL read the environment variable `SLAYER_NOW` once, when it is built, and use it as its clock: a naive ISO-8601 datetime pins "now" to that wall-clock reading, a date-only value pins midnight of that day, and an unset, empty or whitespace-only value leaves the host's local wall clock in place. An explicit clock SHALL take precedence over `SLAYER_NOW`. A timezone-aware value or an unparseable value SHALL be rejected when the engine is built, with an error naming `SLAYER_NOW` and the offending value. This holds for every surface that builds an engine — MCP server, REST server, CLI commands, Flight SQL and Postgres facades, Python client. The `slayer` CLI SHALL validate `SLAYER_NOW` before running any command, and the MCP and REST server factories SHALL validate it before ingesting, so an invalid value causes no side effects. The pin covers every use of "now": relative tokens, and the `whole_periods_only` and time-spine default upper bounds.

#### Scenario: A pinned datetime drives relative tokens

- **WHEN** `SLAYER_NOW=2025-07-15T12:00:00`, an engine is built without a clock, and a query filters `ordered_at = 'last 3 months'` over rows dated 2025-03-31, 2025-04-01, 2025-06-30 and 2025-07-01
- **THEN** exactly the 2025-04-01 and 2025-06-30 rows are returned, by executed values on SQLite

#### Scenario: A date-only value pins midnight

- **WHEN** `SLAYER_NOW=2025-07-15` and filters use `today` and `last 6 hours` on a TIMESTAMP column
- **THEN** they resolve to `[2025-07-15, 2025-07-16)` and `[2025-07-14 18:00:00, 2025-07-15 00:00:00)`

#### Scenario: An unset or blank value keeps the host clock

- **WHEN** `SLAYER_NOW` is unset, empty, or whitespace-only and an engine is built without a clock
- **THEN** "now" is the host's local wall-clock time at execution

#### Scenario: An explicit clock wins

- **WHEN** `SLAYER_NOW` is `2025-07-15T12:00:00` or an invalid value, and an engine is built with an explicit clock reading `2026-09-29 12:00:00`
- **THEN** the engine builds without error and relative tokens resolve against `2026-09-29 12:00:00`

#### Scenario: A timezone-aware value is rejected

- **WHEN** `SLAYER_NOW` is `2025-07-15T12:00:00Z` or `2025-07-15T12:00:00+02:00` and an engine is built without a clock
- **THEN** building fails with an error naming `SLAYER_NOW`, the value, and that a naive wall-clock datetime is required

#### Scenario: An unparseable value is rejected

- **WHEN** `SLAYER_NOW` is `yesterday-ish` and an engine is built without a clock
- **THEN** building fails with an error naming `SLAYER_NOW` and the value

#### Scenario: The variable is read when the engine is built

- **WHEN** an engine is built under `SLAYER_NOW=2025-07-15T12:00:00`, the variable is then changed to `2026-01-10T09:00:00`, and the engine executes a relative-token query; then a second engine is built
- **THEN** the first engine resolves against `2025-07-15 12:00:00` and the second against `2026-01-10 09:00:00`

#### Scenario: The MCP query tool honours the pin

- **WHEN** `SLAYER_NOW=2025-07-15T12:00:00`, an MCP server is created over a storage, and `query` is called with a `'last 3 months'` filter
- **THEN** the rows of `[2025-04-01, 2025-07-01)` are returned

#### Scenario: The REST server and its embedded MCP server honour the pin

- **WHEN** `SLAYER_NOW=2025-07-15T12:00:00` and the REST app is created
- **THEN** `POST /query` with a `'last 3 months'` filter returns the rows of `[2025-04-01, 2025-07-01)`, and the MCP server mounted at `/mcp` resolves against the same pin

#### Scenario: Server factories fail before side effects

- **WHEN** `SLAYER_NOW` is invalid and the MCP server or the REST app is created with startup ingestion requested
- **THEN** creation fails with the `SLAYER_NOW` error, ingestion has not run and the store is unchanged

#### Scenario: The CLI fails before running a command

- **WHEN** `SLAYER_NOW` is invalid and `slayer mcp --demo` or `slayer serve --demo` is run
- **THEN** the process exits non-zero with the error naming `SLAYER_NOW`, and no demo database, datasource or model has been created

#### Scenario: Default upper bounds use the pin

- **WHEN** `SLAYER_NOW=2025-07-15T12:30:00` and a monthly query with `whole_periods_only` and no `date_range` runs over rows from 2025-05 to 2025-07
- **THEN** the July 2025 partial month is excluded, exactly as with an explicit clock reading `2025-07-15 12:30:00`

### Requirement: A date-only comparison that changed meaning is announced

A query, and a save of a model or query, in which a date-only literal is compared with a TIMESTAMP operand by `<=`, `>`, `=`, `!=`, `BETWEEN` or `NOT BETWEEN` SHALL carry one informational structured warning per spelling per query or save — also when the date-only value arrives through a variable, which the warning then names. The warning SHALL state that the literal is the instant at midnight and name the whole-day spelling of its comparison: `x <= 'D'` → `x < '<D+1>'`, `x > 'D'` → `x >= '<D+1>'`, `x = 'D'` → `x in 'D'`, `x != 'D'` → `x not in 'D'`, a literal on the left mirrored, and on the last representable day `9999-12-31` the `<D+1>` bounds `x <= 'D 23:59:59.999999'` and `x > 'D 23:59:59.999999'`. It SHALL NOT be a `FutureWarning`. A comparison by `>=` or `<`, against a DATE operand, against a non-temporal operand, or with an instant carrying a time part SHALL NOT emit it.

#### Scenario: Inclusive upper bound is announced

- **WHEN** a query on a TIMESTAMP `created_at` has the filter `created_at <= '2024-12-31'`
- **THEN** the response carries exactly one structured warning naming `created_at in '2024-12-31'` and `created_at < '2025-01-01'`, and no `FutureWarning` is emitted

#### Scenario: Unaffected comparisons are silent

- **WHEN** queries filter `created_at >= '2024-01-01'`, `created_at < '2025-01-01'`, `order_date <= '2024-12-31'` on a DATE column, `code = '2024-12-31'` on a TEXT column, and `created_at <= '2024-12-31 00:00:00'`
- **THEN** none of them carries the warning

#### Scenario: Variable-bound value names the variable

- **WHEN** a query filters `created_at <= '{cutoff}'` with `cutoff` = `'2024-12-31'`
- **THEN** the response carries the warning naming the variable `cutoff`

#### Scenario: A saved measure is announced at save

- **WHEN** a model is saved with the measure `count(*) FILTER (WHERE created_at = '2024-04-10')`
- **THEN** the save result carries the warning once

### Requirement: Presto reads instants at millisecond precision
Presto holds a timestamp at millisecond precision. On Presto, a time point, a `TIMESTAMP` literal, or a cast to a timestamp of a string literal, whose fraction has a non-zero digit past the millisecond SHALL be refused at plan time with a typed error naming the value and Presto, rather than reach the server, which would truncate it. An instant SLayer writes itself — the query's "now" and the bounds it derives from it — SHALL be written at millisecond precision there. The seconds since the epoch of a timestamp SHALL keep its milliseconds.

#### Scenario: A sub-millisecond time point is refused on Presto
- **WHEN** a query on Presto filters `created_at >= '2024-01-15 10:00:00.000500'`, or has the dimension `TIMESTAMP '2024-01-15 10:00:00.123456'`
- **THEN** it fails at plan time with a typed error naming the value and Presto, on execution and dry run alike

#### Scenario: A millisecond time point runs on Presto
- **WHEN** a query on Presto filters `created_at >= '2024-01-15 10:00:00.250'` over rows created at 10:00:00.000 and 10:00:00.500
- **THEN** it keeps the 10:00:00.500 row only

#### Scenario: A relative filter runs on Presto
- **WHEN** a query on Presto filters `created_at` to the last 7 days
- **THEN** it runs, the bounds it renders hold at most three fractional digits, and it keeps the rows the same filter keeps on Trino

#### Scenario: The epoch keeps milliseconds on Presto
- **WHEN** `date_part('epoch', ts)` runs on Presto for a row whose `ts` is 2024-01-01 00:00:00.123
- **THEN** it yields 1704067200.123
