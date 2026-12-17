## ADDED Requirements

### Requirement: Ordered transforms take an explicit order and series

`cumsum`, `lag`, `lead`, `time_shift`, `change`, `change_pct` and `consecutive_periods` SHALL accept `order_by=` — one order item or a bracketed list, each item `value [ASC|DESC] [NULLS FIRST|LAST]` as in a window's `ORDER BY` — and `partition_by=` — one key or a bracketed list, `[]` meaning no key. Each order key and each partition key SHALL be aggregate-valued or determined by the transform's operand grain (`queries/semantics` Axiom 5); any other key SHALL fail with the typed error a measure-level window raises for it (`queries/window-functions` › A window with an aggregate-valued operand is a transform over its cells), naming the key and the remedy of adding it as a dimension.

The transform's **order** SHALL be the written order keys, else the query's active time bucket ascending; the operand grain's members that are neither order keys nor partition keys SHALL follow as implicit keys, each ascending with NULL largest, in the order of their canonical names, so the order is total and never depends on how the query lists its dimensions. A written key SHALL take precedence over every implicit one. A **series** SHALL be the operand's cells agreeing on the `partition_by=` keys when `partition_by=` is written — one series for `[]` — else on the operand grain's members that are not order keys. A transform that writes `order_by=` with no key that is an operand grain member, and no `partition_by=`, SHALL fail at plan time with a typed error naming the transform and the `partition_by=` remedy, never return each cell's own value. The rank family SHALL keep refusing `order_by=`, and an aggregation SHALL keep refusing it.

Scenarios below use "the size seed": dataset `sales(store, size, amount)` with store A size 1 amount 10 and size 3 amount 30, and store B size 1 amount 5, size 2 amount 15 and size 3 amount 25; and "the Pareto seed": dataset `orders(customer_id, amount)` with one order each for customers 1 (350), 2 (70), 3 (30) and 4 (70).

#### Scenario: A running total along a dimension, one series per other dimension
- **WHEN** a query on the size seed with no time dimension groups by `sales.store` and `sales.size` and selects `cumsum(sum(sales.amount), order_by=sales.size)`
- **THEN** store A reads 10 and 40 and store B reads 5, 20 and 45, by executed values on SQLite and DuckDB

#### Scenario: The Pareto running total over a measure-based order
- **WHEN** a query on the Pareto seed groups by `orders.customer_id` and selects `cumsum(sum(orders.amount), order_by=sum(orders.amount) DESC, partition_by=[])`
- **THEN** customers 1, 2, 4 and 3 read 350, 420, 490 and 520 — the tied customers 2 and 4 ordered by the implicit key `orders.customer_id` ascending — equal to `SUM(SUM(orders.amount)) OVER (ORDER BY SUM(orders.amount) DESC, orders.customer_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)`

#### Scenario: A written tie-break takes precedence
- **WHEN** the same query selects `cumsum(sum(orders.amount), order_by=[sum(orders.amount) DESC, orders.customer_id DESC], partition_by=[])`
- **THEN** customers 1, 4, 2 and 3 read 350, 420, 490 and 520

#### Scenario: An empty partition runs over the whole result
- **WHEN** a query on the size seed groups by `sales.store` and `sales.size` and selects `cumsum(sum(sales.amount), order_by=sales.size, partition_by=[])`, and another selects `cumsum(sum(sales.amount), order_by=[sales.size, sales.store], partition_by=[])`
- **THEN** both read (1, A) 10, (1, B) 15, (2, B) 30, (3, A) 60 and (3, B) 85

#### Scenario: Implicit keys do not depend on the dimension listing
- **WHEN** a query on the size seed selects `cumsum(sum(sales.amount), order_by=count(sales.*), partition_by=[])`, once grouped by `sales.store` then `sales.size` and once by `sales.size` then `sales.store`
- **THEN** both read (1, A) 10, (1, B) 15, (2, B) 30, (3, A) 60 and (3, B) 85 — every cell ties on the written key, so the order is `sales.size` then `sales.store`

#### Scenario: A written partition coarser than a dimension
- **WHEN** a query on the size seed groups by `sales.store` and `sales.size` and selects `cumsum(sum(sales.amount), order_by=sum(sales.amount) DESC, partition_by=sales.store)`
- **THEN** store A reads size 3 30 and size 1 40, and store B reads size 3 25, size 2 40 and size 1 45

#### Scenario: A one-cell series is refused
- **WHEN** a query on the Pareto seed groups by `orders.customer_id` and selects `cumsum(sum(orders.amount), order_by=sum(orders.amount) DESC)`
- **THEN** planning fails with a typed error naming `cumsum` and the `partition_by=` remedy, before any SQL is generated

#### Scenario: A key the operand grain does not determine is refused
- **WHEN** a query on the size seed groups by `sales.store` alone and selects `cumsum(sum(sales.amount), order_by=sales.size)`
- **THEN** planning fails with a typed error naming `sales.size` and the remedy of adding it as a dimension

#### Scenario: Omitted and empty partitions differ
- **WHEN** a query on the size seed groups by `sales.store` and `sales.size` and selects `lag(sum(sales.amount), order_by=sales.size)` and `lag(sum(sales.amount), order_by=sales.size, partition_by=[])` together
- **THEN** the first reads A NULL and 10, B NULL, 5 and 15, and the second reads (1, A) NULL, (1, B) 10, (2, B) 5, (3, A) 15 and (3, B) 30 — two distinct columns

#### Scenario: The rank family and aggregations refuse order_by
- **WHEN** a query selects `rank(sum(sales.amount), direction='desc', order_by=sales.size)`, and another `sum(sales.amount, order_by=sales.size)`
- **THEN** each fails with the unsupported-keyword error naming `order_by`

### Requirement: A calendar order keeps the time-axis behaviour

An order SHALL be **calendar** when its only written or defaulted key is one time bucket of the operand grain and every series holds at most one cell per bucket — the partition keys together with the bucket contain every operand grain member. Under a calendar order every requirement of this capability stated for the time axis SHALL hold unchanged: calendar steps and gaps, the moved frame of `time_shift`, its unit argument, custom granularities, the NULL bucket adjacent to no bucket, and the dense series over the spine. `order_by=` naming the query's active time bucket ascending SHALL return exactly the values of the same transform with no `order_by=`. A descending time key SHALL keep calendar steps in the reverse direction: the previous cell is the next calendar bucket. With several time dimensions, `order_by=` naming one SHALL select it as the axis of that transform, with the values `main_time_dimension` set to it gives.

`time_shift`, `change`, `change_pct` and `consecutive_periods` whose order is one time bucket but whose series can hold several cells per bucket SHALL fail at plan time with a typed error naming the transform and both remedies: coarsen the inner aggregate's `partition_by=` so each bucket holds one cell, or add a second order key to state a cell order. `cumsum`, `lag` and `lead` in that case SHALL run over the series' cells in the transform's order.

Scenarios use the `monthly` rows of › Composite-input time_shift (North Jan 10 / Feb 20 / Mar 30, South Jan 5 / Feb 15, West Feb NULL) and the customer 1 month series of › consecutive_periods counts calendar periods.

#### Scenario: Naming the time dimension changes nothing
- **WHEN** the `monthly` query by `region` and month selects `change(sum(amount), order_by=ordered_at)`, `time_shift(sum(amount), -1, 'month', order_by=ordered_at)` and `cumsum(sum(amount), order_by=ordered_at)`, and the customer 1 query selects `consecutive_periods(sum(amount) > 100, order_by=order_date)`
- **THEN** each reads, row by row, the values of the same transform without `order_by=` — the streaks 1, 2, 3, 1, 2, 3, 4, 1, 2 with their gaps included

#### Scenario: A descending time key reverses the calendar steps
- **WHEN** the `monthly` query selects `cumsum(sum(amount), order_by=ordered_at DESC)` and `change(sum(amount), order_by=ordered_at DESC)`
- **THEN** the running total reads North Mar 30, Feb 50, Jan 60 and South Feb 15, Jan 20, and the change reads North Jan -10, Feb -10, Mar NULL and South Jan -10, Feb NULL — South has no March bucket, a gap

#### Scenario: order_by selects among several time dimensions
- **WHEN** a query declares month time dimensions on `created_at` and `shipped_at`, no `main_time_dimension`, and selects `change(sum(rev), order_by=shipped_at)`
- **THEN** it executes with the values of the same query with `main_time_dimension` set to `shipped_at` and no `order_by=`, and the same query selecting `change(sum(rev))` still fails with the `main_time_dimension` remedy

#### Scenario: Several cells per bucket refuse the calendar-stepped transforms
- **WHEN** the `monthly` query by `region` and month selects, in turn, `change(sum(amount), partition_by=[])`, `change_pct(sum(amount), partition_by=[])`, `time_shift(sum(amount), -1, partition_by=[])` and `consecutive_periods(sum(amount) > 0, partition_by=[])`
- **THEN** each fails at plan time with a typed error naming the transform, the inner `partition_by=` remedy and the second-order-key remedy

#### Scenario: Several cells per bucket run for the cell-stepped transforms
- **WHEN** the `monthly` query selects `cumsum(sum(amount), partition_by=[])` and `lag(sum(amount), partition_by=[])`
- **THEN** in the order Jan North, Jan South, Feb North, Feb South, Feb West, Mar North the running total reads 10, 15, 35, 50, 50, 80 and `lag` reads NULL, 10, 5, 20, 15, NULL

#### Scenario: The second-order-key remedy executes over cells
- **WHEN** the `monthly` query selects `change(sum(amount), order_by=[ordered_at, region], partition_by=[])`
- **THEN** in the same cell order it reads NULL, -5, 15, -5, NULL, NULL — each cell against the previous cell, a NULL operand giving NULL

### Requirement: A general order steps over cells

Under any order that is not calendar, an ordered transform SHALL be the measure-level window over its order and series (`queries/window-functions` › A window with an aggregate-valued operand is a transform over its cells), and a step SHALL be one cell of the series in the transform's order: `cumsum(x)` the sum of `x` over the cells up to and including the current one; `lag(x, n)` and `lead(x, n)` the value `n` cells back and ahead; `time_shift(x, n)` the value `n` cells away, back for negative `n`; `change(x)` and `change_pct(x)` computed against the previous cell, with the existing NULL rules at a missing or zero previous value; `consecutive_periods(p)` the length of the run of consecutive cells ending at the current one in which `p` holds, 0 where `p` is false or NULL. A value absent from a series SHALL never be a gap. A unit argument of `time_shift` under such an order SHALL fail with a typed error naming it. A NULL order key SHALL sort as the largest value unless the item states `NULLS FIRST` or `NULLS LAST` (`queries/window-functions` › NULL sorts as the largest value in a window's ordering). A filter on an order key SHALL be an ordinary field filter: there is no moved frame, and the first cell the filter keeps has no previous cell. The transform SHALL evaluate over its operand's domain (› Transforms evaluate over their operand's domain), and a query with no time dimension SHALL execute it.

#### Scenario: Offsets and changes step over the occurring values
- **WHEN** a query on the size seed with no time dimension groups by `sales.store` and `sales.size` and selects `lag(sum(sales.amount), order_by=sales.size)`, `lead(sum(sales.amount), order_by=sales.size)`, `change(sum(sales.amount), order_by=sales.size)` and `change_pct(sum(sales.amount), order_by=sales.size)`
- **THEN** store A reads `lag` NULL, 10; `lead` 30, NULL; `change` NULL, 20; `change_pct` NULL, 2.0 — size 3 follows size 1, the absent size 2 no gap — and store B reads `lag` NULL, 5, 15; `lead` 15, 25, NULL; `change` NULL, 10, 10; `change_pct` NULL, 2.0, ≈ 0.667, by executed values on SQLite and DuckDB

#### Scenario: time_shift is a cell shift
- **WHEN** the same query selects `time_shift(sum(sales.amount), -1, order_by=sales.size)` and `time_shift(sum(sales.amount), 1, order_by=sales.size)`
- **THEN** they read the `lag` and `lead` values of the previous scenario

#### Scenario: A unit argument is refused on a general order
- **WHEN** the same query selects `time_shift(sum(sales.amount), -1, 'month', order_by=sales.size)`
- **THEN** planning fails with a typed error naming the unit argument

#### Scenario: A streak counts consecutive cells
- **WHEN** the same query selects `consecutive_periods(sum(sales.amount) > 8, order_by=sales.size)`
- **THEN** store A reads 1, 2 and store B reads 0, 1, 2

#### Scenario: A descending order
- **WHEN** the same query selects `cumsum(sum(sales.amount), order_by=sales.size DESC)`
- **THEN** store A reads size 3 30 and size 1 40, and store B reads size 3 25, size 2 40 and size 1 45

#### Scenario: NULL keys sort largest unless placed
- **WHEN** the size seed also holds a store A row of NULL size and amount 7, and the query selects `cumsum(sum(sales.amount), order_by=sales.size)` and `cumsum(sum(sales.amount), order_by=sales.size NULLS FIRST)`
- **THEN** store A reads size 1 10, size 3 40 and NULL 47 for the first, and NULL 7, size 1 17 and size 3 47 for the second, on SQLite and DuckDB alike

#### Scenario: A filter on the order key has no moved frame
- **WHEN** the size-seed query adds the filter `sales.size > 1` and selects `cumsum(sum(sales.amount), order_by=sales.size)` and `lag(sum(sales.amount), order_by=sales.size)`
- **THEN** store A reads size 3 30 and NULL, and store B reads size 2 15 and NULL, size 3 40 and 15

#### Scenario: A measure filter does not change a surviving cell
- **WHEN** the Pareto query of › Ordered transforms take an explicit order and series adds the filter `sum(orders.amount) < 100`
- **THEN** customers 2, 4 and 3 remain and read 420, 490 and 520

#### Scenario: An extraction dimension written as an order key
- **WHEN** a query on `orders` has `dimensions=["month(created_at)"]`, no time dimension, and selects `cumsum(sum(amount), order_by=month(created_at))`
- **THEN** it executes, accumulating `sum(amount)` in month-number order, by executed values

### Requirement: An explicit order is accepted in every transform position

An ordered transform that writes `order_by=` or `partition_by=` SHALL be accepted wherever a transform is — metric, filter, order key, aggregation source, aggregation parameter, the operand of another transform, dimension position under the explicit-grain rule, and the expression of a dataset-scoped or model-scoped metric — and SHALL read the same value in each. A stored metric whose expression writes them SHALL be saved and evaluated, and its canonical text SHALL keep each order item's direction and NULL placement.

#### Scenario: Filter and order positions
- **WHEN** the Pareto query selects `sum(orders.amount)` and filters `cumsum(sum(orders.amount), order_by=sum(orders.amount) DESC, partition_by=[]) <= 420`, and another orders by that expression descending
- **THEN** the filter keeps exactly customers 1 and 2, and the order lists customers 3, 4, 2, 1

#### Scenario: Aggregation source
- **WHEN** a query on the size seed groups by `sales.store` and selects `max(cumsum(sum(sales.amount, partition_by=[sales.store, sales.size]), order_by=sales.size))`
- **THEN** store A reads 40 and store B 45

#### Scenario: A nested ordered transform
- **WHEN** a query on the size seed groups by `sales.store` and `sales.size` and selects `lag(cumsum(sum(sales.amount), order_by=sales.size), order_by=sales.size)`
- **THEN** store A reads NULL, 10 and store B reads NULL, 5, 20

#### Scenario: A mixed-grain operand
- **WHEN** the same query selects `cumsum(sum(sales.amount) / sum(sales.amount, partition_by=sales.store), order_by=sales.size)`
- **THEN** store A reads 0.25, 1.0 and store B reads ≈ 0.111, ≈ 0.444, 1.0

#### Scenario: A stored metric with an explicit order
- **WHEN** dataset `sales` declares the metric `running_by_size` with expression `cumsum(sum(amount), order_by=size DESC NULLS LAST)`, saved through the engine and through the storage backend, and a query groups by `sales.store` and `sales.size` and selects `sales.running_by_size`
- **THEN** both saves succeed, the stored text keeps `DESC NULLS LAST`, and store A reads size 3 30 and size 1 40

### Requirement: A general order runs on every database

An ordered transform under a general order SHALL return the values this capability defines on every Tier-1 database, and its generated SQL SHALL be pinned.

#### Scenario: Generated SQL is pinned across dialects
- **WHEN** the size-seed and Pareto queries above are rendered for the golden dialect set (postgres, sqlite, duckdb, tsql, bigquery), each of the seven transforms once under a general order
- **THEN** the generated SQL matches recorded golden baselines

#### Scenario: The cell streak on the Tier-1 databases
- **WHEN** the scenario "A streak counts consecutive cells" and the scenario "The Pareto running total over a measure-based order" run on PostgreSQL, MySQL, ClickHouse and SQL Server
- **THEN** each returns the values those scenarios give

## MODIFIED Requirements

### Requirement: Time axis on stage datasets

A downstream stage's own time dimension SHALL be the time axis for every time-ordered transform in that stage (`time_shift`, `change`, `change_pct`, `cumsum`, `lag`, `lead`, `consecutive_periods`), for its windowed aggregates and for the default ranking key of a `first` / `last` over an aggregate in that stage, with values identical to the same shapes evaluated over a model-backed dataset holding the same rows. With two stage time dimensions and no `main_time_dimension`, a time-ordered transform that writes no `order_by=` SHALL fail with the existing unambiguous-time-dimension remedy; `main_time_dimension` SHALL select the axis, and `order_by=` naming one of them SHALL select it for that transform. A stage has no model-level default time dimension, so no default is applied.

#### Scenario: time_shift over a stage time dimension

- **WHEN** an outer stage declares a time dimension on `created_at` at `month` over an inner monthly stage and selects `time_shift(sum(rev), -1, 'month')`
- **THEN** each row carries the previous month's inner sum, NULL for the first month, by executed values on SQLite and DuckDB

#### Scenario: change and cumsum over a stage time dimension

- **WHEN** the same outer stage selects `change(sum(rev))` and `cumsum(sum(rev))`
- **THEN** each row carries the month-over-month delta (NULL first) and the running total, by executed values

#### Scenario: last over a stage time dimension

- **WHEN** the same outer stage selects `last(sum(rev))`
- **THEN** every row carries the value of the latest month — the second-order `last`
  ranked by the stage's month bucket — by executed values

#### Scenario: Windowed aggregate over a stage time dimension

- **WHEN** the outer stage selects `sum(rev, window='60d')` over the stage time dimension
- **THEN** each row carries the trailing-window sum keyed on the stage bucket, by executed values

#### Scenario: time_shift over a multi-hop flat time dimension

- **WHEN** an inner stage projects `customers.regions.last_activity_at` at `month` with `count(*)` named `n`, and the outer stage declares a time dimension on `customers__regions__last_activity_at` at `month` with `time_shift(sum(n), -1, 'month')`
- **THEN** the shifted relation references the inner stage's flat alias and the query executes with correct values

#### Scenario: Two stage time dimensions need main_time_dimension

- **WHEN** the outer stage declares time dimensions on two distinct temporal columns, `created_at` and `shipped_at`, each at `month`, and selects `change(sum(rev))` without `main_time_dimension`
- **THEN** planning fails with the existing error naming the `main_time_dimension` remedy, and setting `main_time_dimension` to `created_at` makes the query execute with that column's bucket as the axis

### Requirement: consecutive_periods counts calendar periods

Under a calendar order (› A calendar order keeps the time-axis behaviour), `consecutive_periods(p)` SHALL count consecutive calendar buckets of the
query's active time bucket in which `p` holds. A bucket with no row in its
series is a gap and SHALL break the run exactly as a false or NULL predicate
does; the next bucket where `p` holds after a gap SHALL return 1. Runs SHALL be
counted per combination of the query's non-time dimensions. The series SHALL be
its operand's domain (`queries/transforms` › Transforms evaluate over their
operand's domain): the query's date range bounds it (no bucket before the
range contributes), a row-level filter that removes every row of a bucket makes
that bucket a gap, and a measure-typed filter SHALL NOT change any surviving
row's streak. A NULL time bucket SHALL be adjacent to no bucket: it returns 1
where `p` holds and 0 otherwise, and it never extends or starts another
bucket's run. Row-based `lag` / `lead` SHALL keep stepping over their
operand's present cells when nested with `consecutive_periods` in either direction.

Scenarios below use `orders` with one order per month for customer 1 in
2024-01/02/03/12 and 2025-01/02/03/05/06 with amounts 150, 500, 120, 220, 140,
200, 140, 225, 210 (April–November 2024 and April 2025 empty), and for
customer 2 in 2024-02/03/04/06/07/08 with amounts 300, 50, 300, 80, 300, 300
(May 2024 empty). "Month series of customer 1" means the query filters
`customer_id = 1` (or its data stands alone).

#### Scenario: Gaps in the middle of a series break the run

- **WHEN** a query over customer 1's month series requests
  `consecutive_periods(sum(amount) > 100)`
- **THEN** the values are 1, 2, 3, 1, 2, 3, 4, 1, 2 in month order — 2024-12
  and 2025-05 start new runs after the empty months — by executed values on
  SQLite and DuckDB

#### Scenario: Per-group series with different starts and ends

- **WHEN** a query grouped by `customer_id` and month requests
  `consecutive_periods(sum(amount) > 100)`
- **THEN** customer 1 reads 1, 2, 3, 1, 2, 3, 4, 1, 2 and customer 2 reads
  Feb 1, Mar 0, Apr 1, Jun 0, Jul 1, Aug 2 — customer 2's later start and
  earlier end never affect customer 1, and the false June after the empty May
  returns 0 — by executed values on SQLite and DuckDB

#### Scenario: Date range bounds the series

- **WHEN** the customer 1 query restricts the month time dimension with
  `"date_range": ["2025-02-01", "2025-06-30"]`
- **THEN** the values are Feb 1, Mar 2, May 1, Jun 2 — the true January
  outside the range does not extend the February run

#### Scenario: Row filter that empties a bucket makes a gap

- **WHEN** the customer 1 query adds the row filter `amount != 500`
- **THEN** February 2024 has no row and the values are 2024-01 1, 2024-03 1,
  2024-12 1, 2025-01 2, 2025-02 3, 2025-03 4, 2025-05 1, 2025-06 2

#### Scenario: Measure filter never changes a surviving streak

- **WHEN** the customer 1 query adds the measure-typed filter
  `sum(amount) > 200`
- **THEN** the surviving rows keep their unfiltered streaks: 2024-02 2,
  2024-12 1, 2025-05 1, 2025-06 2

#### Scenario: Predicate over a nested calendar transform

- **WHEN** the customer 1 query requests
  `consecutive_periods(change(sum(amount)) > 0)`
- **THEN** the values are 0, 1, 0, 0, 0, 1, 0, 0, 0 — `change` is NULL after
  each gap, so the gap-adjacent months are false

#### Scenario: Calendar transform over the streak

- **WHEN** the customer 1 query requests
  `change(consecutive_periods(sum(amount) > 100))`
- **THEN** the values are NULL, 1, 1, NULL, 1, 1, 1, NULL, 1 — NULL at the
  first month and after each gap

#### Scenario: Row-based lag over the streak

- **WHEN** the customer 1 query requests
  `lag(consecutive_periods(sum(amount) > 100))`
- **THEN** the values are NULL, 1, 2, 3, 1, 2, 3, 4, 1 — `lag` reads the
  previous present row's streak across each gap

#### Scenario: Streak over a row-based lag

- **WHEN** the customer 1 query requests
  `consecutive_periods(lag(sum(amount)) > 100)`
- **THEN** the values are 0, 1, 2, 1, 2, 3, 4, 1, 2 — the lagged predicate is
  row-based, the run it drives is calendar-based

#### Scenario: Downstream stage time dimension

- **WHEN** an inner stage aggregates customer 1's orders to month totals and an
  outer stage declares a month time dimension over the inner stage's month
  column and requests `consecutive_periods(sum(<total>) > 100)`
- **THEN** the values are 1, 2, 3, 1, 2, 3, 4, 1, 2 — identical to the
  model-backed query

#### Scenario: Every granularity uses its own calendar step

- **WHEN** the active time bucket is `second`, `minute`, `hour`, `day`,
  `week`, `week_sunday`, `month`, `quarter` or `year` and the series holds
  buckets 1, 2, 4 and 5 of that granularity (bucket 3 empty), each with a true
  predicate
- **THEN** the values are 1, 2, 1, 2 by executed values on SQLite and DuckDB

#### Scenario: NULL time bucket is adjacent to nothing

- **WHEN** customer 1's month series also holds an order with a NULL
  `order_date` and amount 300
- **THEN** the NULL bucket's streak is 1 and every dated month keeps the values
  1, 2, 3, 1, 2, 3, 4, 1, 2

#### Scenario: Server dialects execute the calendar streak

- **WHEN** the gapped-series query runs on PostgreSQL, MySQL, ClickHouse and
  SQL Server over a DATE-typed and a TIMESTAMP-typed time column, at `month`,
  `quarter` and `week_sunday`
- **THEN** each returns the same streaks as SQLite and DuckDB

#### Scenario: Generated SQL is pinned across dialects

- **WHEN** a gap-aware `consecutive_periods` query is rendered for the golden
  dialect set (postgres, sqlite, duckdb, tsql, bigquery)
- **THEN** the generated SQL matches recorded golden baselines, and every
  boolean-shaped predicate still appears only in condition positions

### Requirement: consecutive_periods rejects the period keyword

`consecutive_periods` SHALL reject a `period=` keyword argument with the
unsupported-keyword `ValueError` every other transform raises for a keyword it
does not accept; the counted step is always a step of the transform's own order.

#### Scenario: period keyword rejected

- **WHEN** a query requests `consecutive_periods(sum(amount) > 100, period='year')`
- **THEN** the query fails with a `ValueError` naming the unsupported `period`
  keyword, instead of silently ignoring it

### Requirement: A time-ordered transform over extraction dimensions names the date_trunc remedy

When a time-ordered transform (`time_shift`, `change`, `change_pct`, `cumsum`,
`lag`, `lead`, `consecutive_periods`), a `first` / `last` over an aggregate
defaulting its ranking key to the active time bucket, or a windowed aggregate fails with the existing typed no-time-dimension error because
the query projects no time dimension, and a dimension of the query is a
date-part extraction whose part is a built-in granularity (`year(x)`,
`quarter(x)`, `month(x)`, `week(x)`, `day(x)`, `hour(x)`, `minute(x)`,
`second(x)`, or `date_part('<part>', x)` with such a part, any case) of a DATE-
or TIMESTAMP-typed value, the error SHALL additionally name the remedy
`date_trunc('<part>', <expr>)` built from that extraction's part and argument,
one per such dimension. The failure SHALL otherwise be unchanged — same error
type, raised before any SQL is generated — and a query with no such dimension
SHALL name no `date_trunc` remedy. For a transform the error SHALL also name the remedy of writing `order_by=`, whether or not the query has such a dimension. An extraction dimension SHALL never serve as a
transform's or window's default time axis; written in `order_by=` it is an order key like any other (› Ordered transforms take an explicit order and series).

#### Scenario: Running total over a month-of-year dimension

- **WHEN** a query on `orders` has `dimensions=["month(created_at)"]`, no time
  dimension, and selects `cumsum(sum(amount))`
- **THEN** planning fails with the typed no-time-dimension error whose message
  names `date_trunc('month', created_at)`, and no SQL is generated

#### Scenario: Shift family and windowed aggregate name the remedy

- **WHEN** a query has `dimensions=["year(created_at)"]`, no time dimension, and
  selects `change(sum(amount))`, `last(sum(amount))`, or `sum(amount, window='3m')`
- **THEN** each fails with the typed no-time-dimension error naming
  `date_trunc('year', created_at)`

#### Scenario: The remedy executes

- **WHEN** the running-total query instead has
  `dimensions=["date_trunc('month', created_at)"]`
- **THEN** it executes, accumulating `sum(amount)` along the month buckets, by
  executed values

#### Scenario: No extraction keeps the existing message

- **WHEN** a query has `dimensions=["status"]`, no time dimension, and selects
  `cumsum(sum(amount))`
- **THEN** it fails with the existing no-time-dimension error, whose message
  names no `date_trunc` remedy and names `order_by=`
