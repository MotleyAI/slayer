## MODIFIED Requirements

### Requirement: Functional granularity form in dimensions

A string entry in `SlayerQuery.dimensions` that is a single call `date_trunc('<unit>', expr)` — where `<unit>` is a string literal case-insensitively matching a built-in granularity (`second`, `minute`, `hour`, `day`, `week`, `week_sunday`, `month`, `quarter`, `year`) or a custom granularity defined on the query's datasource (`queries/custom-granularities`), and `expr` is any expression legal as a time dimension's field (› Time dimensions accept row-level expressions; a bare or dotted column reference being the one-leaf case) — SHALL be exactly equivalent to an explicit `TimeDimension(field=expr, granularity=<unit>)`: rewritten entries leave `dimensions` and append to `time_dimensions` in order of appearance, after any explicit entries, and every downstream observable (generated SQL, result rows, result keys, projection order, grain, transform axes, `whole_periods_only`, `main_time_dimension` matching, canonical serialization) SHALL be identical to the explicitly written form. A built-in unit SHALL be rewritten at query construction; a unit that is not built-in SHALL be resolved at binding against the datasource's granularities and, when it names one, SHALL behave identically to the explicit form. A `dimensions` entry that is a date-part call (`year`, `quarter`, `month`, `week`, `day`, `hour`, `minute`, `second`, any case) SHALL NOT be rewritten: it is an ordinary expression dimension holding the integer extraction (`queries/date-functions`), with no warning.

#### Scenario: month(created_at) groups by month

- WHEN a query has `dimensions=["date_trunc('month', created_at)"]` and a count measure
- THEN it produces the same SQL and results as the query with `time_dimensions=[{"field": "created_at", "granularity": "month"}]`, with result key `<dataset>.created_at`

#### Scenario: Functional form over an expression

- WHEN a query has `dimensions=["date_trunc('month', coalesce(shipped_at, created_at))"]` and a count measure
- THEN it produces the same SQL and results as the query with `time_dimensions=[{"field": "coalesce(shipped_at, created_at)", "granularity": "month"}]`

#### Scenario: Functional form over a grained aggregate

- WHEN a query on `orders` has `dimensions=["date_trunc('month', min(orders.ordered_at, partition_by=orders.customer_id))"]` and the measure `sum(orders.amount)`
- THEN it produces the same SQL and results as the query with `time_dimensions=[{"field": "min(orders.ordered_at, partition_by=orders.customer_id)", "granularity": "month"}]`: one row per cohort month, by hand-computed executed values on SQLite and DuckDB

#### Scenario: every granularity value works

- WHEN a dimension entry uses any of the nine built-in granularity values as the `date_trunc` unit
- THEN the entry is rewritten to a time dimension with that granularity

#### Scenario: datasource granularity callee

- WHEN a query against a datasource defining `fiscal_year` has `dimensions=["date_trunc('fiscal_year', created_at)"]` and a count measure
- THEN it produces the same SQL and results as the query with `time_dimensions=[{"field": "created_at", "granularity": "fiscal_year"}]`

#### Scenario: case-insensitive callee and dotted join path

- WHEN a query has `dimensions=["DATE_TRUNC('MONTH', customers.created_at)"]`
- THEN it is equivalent to a time dimension on `customers.created_at` at `month` granularity

#### Scenario: rewritten entries append after explicit time dimensions

- WHEN a query has both explicit `time_dimensions` and functional entries in `dimensions`
- THEN the canonical query lists the explicit time dimensions first, then the rewritten ones in their order of appearance in `dimensions`

#### Scenario: canonical serialization

- WHEN a query with a functional dimension entry is serialized
- THEN the dump shows the entry as a `TimeDimension` under `time_dimensions`, not under `dimensions`

#### Scenario: legacy-version query input

- WHEN a query document at an older schema version contains the functional dimension entry `month(created_at)`
- THEN schema migrations run first, upgrading it to `date_trunc('month', created_at)`, and the entry is still rewritten to the month time dimension on `created_at`

#### Scenario: Extraction call is an ordinary dimension

- WHEN a query has `dimensions=["month(created_at)"]` and a count measure
- THEN the entry stays under `dimensions` as an INT expression dimension holding the month of year (1–12), rows of every year's same month share one group, no time dimension is added, and no warning is raised

### Requirement: Granularity error surface in dimensions

A `date_trunc` dimension entry whose shape is not exactly a string-literal unit followed by one argument (no or extra arguments, a non-literal unit, `*`, or keyword arguments) SHALL fail at construction with a typed error naming the required `date_trunc('<unit>', expr)` shape and the valid granularities; what the argument reads (row-level fields, aggregates, transforms) SHALL never make a well-shaped entry a shape error. A well-shaped entry whose argument does not type DATE or TIMESTAMP SHALL fail per › Time dimensions accept row-level expressions. A dimension entry `g(expr)` whose callee `g` is `week_sunday` or a custom granularity of the query's datasource, and which resolves to no aggregation, SHALL fail before any SQL is generated with a typed error whose remedy is `date_trunc('<g>', <expr>)`; when the model defines a custom aggregation named `g`, the call SHALL resolve as that aggregation. A dimension entry of shape `name(col)` — a single bare or dotted column argument — whose callee is not a granularity, not an allowlisted scalar function, not a transform, and not a builtin aggregation SHALL fail at binding with a typed error naming the `date_trunc('<unit>', expr)` bucket form, the valid built-in and datasource granularities, and stating that a custom aggregation used as a dimension must carry `partition_by=`. All other dimension expressions SHALL keep their existing behaviour and error paths, including date-part extractions, scalar-function and `partition_by=` aggregate computed dimensions remaining legal and bare builtin aggregates keeping their binding-time `partition_by=` error.

#### Scenario: wrong-shape granularity call

- WHEN a query has a dimension entry `date_trunc('month')`, `date_trunc('month', a, b)`, `date_trunc('month', *)` or `date_trunc(unit_col, created_at)`
- THEN construction fails with an error naming the required `date_trunc('<unit>', expr)` shape and the valid granularities

#### Scenario: non-temporal argument fails as a time dimension

- WHEN a query has a dimension entry `date_trunc('month', upper(x))`
- THEN planning fails with the temporal-column typed error naming the type TEXT, not a shape error

#### Scenario: unknown single-column call names granularities

- WHEN a query has a dimension entry `mnth(created_at)`
- THEN planning fails with an error naming the `date_trunc('<unit>', expr)` form, the nine built-in granularities, any datasource granularities, and the `partition_by=` requirement for custom aggregations in dimensions

#### Scenario: legal computed dimensions unaffected

- WHEN a query has a dimension entry `upper(region)` or an aggregate expression carrying `partition_by=`
- THEN it binds and executes exactly as before this change

#### Scenario: bare builtin aggregate keeps its error

- WHEN a query has a dimension entry `sum(price)`
- THEN it fails at binding with the existing error stating aggregates in dimension expressions must declare `partition_by=`

#### Scenario: Granularity-named call has no call form

- WHEN a query against a datasource defining `fiscal_year` (and no aggregation of that name) has a dimension entry `week_sunday(created_at)` or `fiscal_year(created_at)`
- THEN planning fails with the typed error naming `date_trunc('week_sunday', created_at)`, respectively `date_trunc('fiscal_year', created_at)`, and no SQL is generated

#### Scenario: Ungrained aggregate in a granularity call is a typing error, not a shape error

- WHEN a query has a dimension entry `date_trunc('month', min(orders.ordered_at))`
- THEN planning fails with the computed-dimension typed error stating that an aggregate in a dimension must declare `partition_by=`, and no shape error is raised

### Requirement: Functional granularity order key

An order entry `date_trunc('<unit>', expr)` SHALL sort by the bucketed value of the query's time dimension on `expr` at granularity `<unit>` when that time dimension is projected, `expr` matching the time dimension's source by its bound identity. When no such time dimension is projected and `expr` reads an aggregate or a transform, the entry SHALL be an ordinary expression order key over the bucket, typed like any other order key (`queries/semantics` › Positions). When `expr` is row-level and either no time dimension on it is projected or the projected one has a different granularity, the query SHALL fail with an error naming the remedy. An order entry that is a date-part call such as `month(expr)` SHALL be an ordinary expression order key over the extraction. A `date_trunc` call used inside a filter or another expression takes its operand's phase (see `queries/time-points`).

#### Scenario: order by projected bucket

- WHEN a query projects `date_trunc('month', created_at)` (functional or explicit) and orders by `"date_trunc('month', created_at)"`
- THEN rows sort by the month bucket, identically to ordering by the time dimension's column name

#### Scenario: order by a projected expression bucket

- WHEN a query projects `date_trunc('month', coalesce(shipped_at, created_at))` and orders by `"date_trunc('month', coalesce(shipped_at, created_at))"` descending
- THEN rows sort by that month bucket descending

#### Scenario: order without matching time dimension

- WHEN a query orders by `"date_trunc('month', created_at)"` but projects no time dimension on `created_at`, or projects it at a different granularity
- THEN the query fails with an error naming the missing or mismatched time dimension and the remedy

#### Scenario: granularity call in a filter is recognised

- WHEN a query filter contains `date_trunc('month', created_at) >= '2024-01-01'`
- THEN the query executes and restricts rows to `created_at >= 2024-01-01`

#### Scenario: Extraction order key is an ordinary expression

- WHEN a query has `dimensions=["month(created_at)"]` and orders by `"month(created_at)"`
- THEN rows sort by the month of year (1–12), with no time-dimension matching and no error

#### Scenario: order by a projected bucket of a grained aggregate

- WHEN a query on `orders` projects the cohort time dimension `min(orders.ordered_at, partition_by=orders.customer_id)` at `month` and orders by `"date_trunc('month', min(orders.ordered_at, partition_by=orders.customer_id))"` descending
- THEN rows sort by the cohort month descending, by executed values

#### Scenario: order by the bucket of an aggregate with no time dimension

- WHEN a query on `orders` has `dimensions=["orders.region"]`, the measure `sum(orders.amount)`, and orders by `"date_trunc('month', max(orders.ordered_at))"` descending
- THEN rows sort by each region's latest order month descending (South and the NULL region in March before North in February), by executed values on SQLite and DuckDB

### Requirement: Time dimensions accept row-level expressions

A time dimension's `field` SHALL be a Mode-B expression legal in dimension position — a row-level expression (a bare or dotted column reference being the one-leaf case), or an expression reading attached values: aggregates that declare their grain explicitly with `partition_by=` (or are typed by an aggregate operand, `queries/semantics` › Grain and cells) and transforms over such aggregates — bucketed at the requested granularity exactly as a column is. A row-level expression SHALL be homed per `queries/semantics` › Home dataset (Axiom 2.2): its leaves MAY be host-model columns, columns reached over provably to-one hops, or columns of the current stage's schema; an expression whose leaves no candidate home determines SHALL fail with the input-safety error of `queries/semantics` › Row-level expressions are homed or refused, naming two such leaves and their hops; an expression homed on a dataset the population does not determine resolves per the `to_many_handling` mode, as a column of that dataset does. An attached value SHALL be read as a field of its home's rows (Axiom 2.3), one value per row, and bucketed per row. The expression SHALL type DATE or TIMESTAMP; any other type, or a type that cannot be determined, SHALL fail before any SQL is generated with the existing temporal-column typed error naming the time dimension and the observed type, and, for an undetermined type, the remedy of wrapping the expression in `CAST(… AS TIMESTAMP)` or `CAST(… AS DATE)`. A time dimension SHALL be typed by the rules of a computed dimension (`queries/computed-dimensions`): an aggregate with no explicit grain, and not typed by an aggregate operand, SHALL fail with the computed-dimension typed error requiring `partition_by=`; a transform SHALL wrap explicitly grained aggregates; an aggregate under `distinct_dimension_values=False` SHALL fail with the computed-dimension raw-rows error; each error SHALL name the time dimension. The population inference of `queries/population` SHALL read an expression time dimension's leaves as it reads a column's, and an aggregate in it SHALL supply no rows, as in a computed dimension.

#### Scenario: Coalesced timestamp groups by month
- **WHEN** a query on `orders` has `time_dimensions` = `[{"field": "coalesce(shipped_at, created_at)", "granularity": "month"}]` and a count measure
- **THEN** each row is one month of the per-row coalesced timestamp with the count of orders in it, by hand-computed executed values on SQLite and DuckDB

#### Scenario: Cast text to a date
- **WHEN** a query buckets `CAST(created_txt AS DATE)` at `month`, `created_txt` a TEXT column holding ISO dates
- **THEN** it groups by the month of the cast value, by executed values on SQLite and DuckDB

#### Scenario: Cross-model expression over a to-one hop
- **WHEN** a query rooted at `orders` buckets `coalesce(customers.signup_ts, created_at)` at `month`, `orders → customers` provably to-one
- **THEN** it executes over the `orders` rows, each order reading its own customer's value, by executed values

#### Scenario: Expression leaf across a fanning hop fails closed
- **WHEN** a query rooted at `customers` buckets `coalesce(orders.shipped_at, returns.returned_at)` at `month`, `customers → orders` and `customers → returns` one-to-many
- **THEN** planning fails with the input-safety error naming `orders.shipped_at`, `returns.returned_at` and both hops, never a multiplied row set

#### Scenario: A parent and a child leaf are homed on the child
- **WHEN** a query rooted at `customers` buckets `coalesce(orders.shipped_at, signup_ts)` at `month` and counts customers, `customers → orders` one-to-many
- **THEN** it executes homed on `orders`: each customer is counted once in every month of one of its orders' coalesced values, with the `associated` warning, exactly as for a column of `orders` holding those values

#### Scenario: Non-temporal expression rejected
- **WHEN** a query buckets `upper(status)` at `month`
- **THEN** planning fails with the temporal-column typed error naming the time dimension and the type TEXT, and no SQL is generated

#### Scenario: Undetermined type fails closed with the cast remedy
- **WHEN** a query buckets an expression whose type cannot be determined at `month`
- **THEN** planning fails with the temporal-column typed error naming the remedy of an explicit `CAST`

#### Scenario: Aggregate inside a time dimension rejected
- **WHEN** a query buckets the ungrained aggregate `max(created_at)` at `month`
- **THEN** planning fails with the computed-dimension typed error naming the time dimension and stating that the aggregate must declare `partition_by=`, and no SQL is generated

#### Scenario: Grained aggregate inside a time dimension buckets per row
- **WHEN** a query on `orders` buckets `max(created_at, partition_by=status)` at `month` with a count measure
- **THEN** each order is counted in the month of its status's latest `created_at`, by hand-computed executed values on SQLite and DuckDB

#### Scenario: Aggregate time dimension under raw rows rejected
- **WHEN** a query with `distinct_dimension_values=False` buckets `min(orders.ordered_at, partition_by=orders.customer_id)` at `month`
- **THEN** planning fails with the computed-dimension raw-rows typed error naming the time dimension

#### Scenario: Stage-scope expression
- **WHEN** an outer stage buckets `coalesce(shipped_at, created_at)` over an inner stage that projects both columns as plain dimensions
- **THEN** it groups by the month of the coalesced stage value, by executed values

## ADDED Requirements

### Requirement: A time bucket of an attached value behaves as a column's in every time position

A time dimension whose field reads attached values (› Time dimensions accept row-level expressions) SHALL behave in every time position exactly as a time dimension on a column holding the field's per-row values: it is a grain member and a time axis like any other; its `date_range` and frame bounds restrict the home rows whose value falls in the range and `whole_periods_only` snaps them; time-ordered transforms (`cumsum`, `lag`, `lead`, `time_shift`, `change`, `change_pct`, `consecutive_periods`) and `window=` aggregations use it as their axis; a ranked aggregation's default ranking key reads its per-row value, judged by `queries/semantics` › Home dataset (Axiom 2.4) like any ranking key; the same bucket text in a filter, an order key or a measure is the projected bucket; and a downstream stage sees it as a temporal column carrying the bucket granularity, re-bucketable under the existing nesting rule. A bucket's recorded granularity and time zone SHALL be part of its operand's type: a value-picking aggregation (`min`, `max`, `first`, `last`) keeps its input's, any other aggregate is unbucketed, and the re-bucketing and zone checks SHALL read that type, never the aggregate's interior. A time-ordered transform inside the time dimension whose axis would be that time dimension itself SHALL fail with the time-axis typed error of `queries/semantics` › Transforms are typed (11.3).

#### Scenario: Cohort month
- **WHEN** a query on `orders` has `time_dimensions=[{"field": "min(orders.ordered_at, partition_by=orders.customer_id)", "granularity": "month", "alias": "cohort"}]` and the measure `sum(orders.amount)`
- **THEN** each row is one cohort month — the month of each customer's first order — with the amount of every order of the customers in it, by hand-computed executed values on SQLite and DuckDB

#### Scenario: Cohort month as a computed dimension
- **WHEN** the cohort query instead has `dimensions=[{"field": "date_trunc('month', min(orders.ordered_at, partition_by=orders.customer_id))", "alias": "cohort"}]`
- **THEN** it returns the same rows, by hand-computed executed values on SQLite and DuckDB

#### Scenario: Bucket of an attached value inside an expression dimension
- **WHEN** a computed dimension is `coalesce(date_trunc('month', min(orders.ordered_at, partition_by=orders.customer_id)), orders.ordered_at)`
- **THEN** it groups by the cohort month, by executed values

#### Scenario: Time-ordered transforms over the cohort axis
- **WHEN** the cohort query also selects `cumsum(sum(orders.amount))`, `change(sum(orders.amount))` and `time_shift(sum(orders.amount), -1)`
- **THEN** each steps along the cohort months, by hand-computed executed values

#### Scenario: Rolling window over the cohort axis
- **WHEN** the cohort query selects `sum(orders.amount, window='3m')`
- **THEN** each cohort month sums the orders whose cohort falls in that month or the two before it, by hand-computed executed values

#### Scenario: Date range and whole periods on the cohort
- **WHEN** the cohort time dimension carries `date_range` `["2024-01-01", "2024-01-31"]`, and separately `["2024-01-05", "2024-02-20"]` with `whole_periods_only`
- **THEN** only orders whose cohort timestamp falls in the (snapped) range are counted, by hand-computed executed values

#### Scenario: Cohort by order month
- **WHEN** a query has the cohort time dimension and the time dimension `orders.ordered_at` at `month`
- **THEN** each row is one (cohort month, order month) cell with its orders' amount, by hand-computed executed values; with `main_time_dimension` set to the cohort, `cumsum(sum(orders.amount))` steps along the cohort within each order month

#### Scenario: The cohort bucket reused in other positions
- **WHEN** the cohort query also filters on `date_trunc('month', min(orders.ordered_at, partition_by=orders.customer_id)) >= '2024-02-01'` and orders by the same bucket
- **THEN** the filter and the order key read the projected cohort bucket, by executed values

#### Scenario: Cohort beside the time spine
- **WHEN** a spine query buckets `time_spine.timestamp` at `month` over a bounded range and has the computed dimension `date_trunc('month', min(orders.ordered_at, partition_by=orders.customer_id))`
- **THEN** each (cohort month, spine month) cell carries its orders' amount and every other cell the empty value, by executed values

#### Scenario: Downstream stage re-buckets the cohort
- **WHEN** an inner stage projects the cohort time dimension at `month` with a revenue sum, and an outer stage buckets that column at `year`, respectively at `day`
- **THEN** the `year` query sums the monthly revenue per year, and the `day` query fails with the typed re-bucketing error naming `month` and `day`

#### Scenario: A value-picking aggregate keeps its input's bucket
- **WHEN** an inner stage buckets `orders.ordered_at` at `month` with `orders.customer_id` as a dimension, and an outer stage buckets `min(s1.ordered_at, partition_by=s1.customer_id)` at `year`, respectively at `day`
- **THEN** the `year` query executes, and the `day` query fails with the typed re-bucketing error naming `month` and `day`

#### Scenario: Cohort under a query time zone
- **WHEN** a query with a query time zone buckets the cohort at `month`
- **THEN** each customer's cohort is the month of its first order's wall-clock time in the query zone, by hand-computed executed values

#### Scenario: Ranking by an explicit key per cohort
- **WHEN** the cohort query selects `last(orders.amount, orders.ordered_at)`
- **THEN** each cohort month returns the amount of its latest order, by hand-computed executed values

#### Scenario: Default ranking key the ranked home does not determine
- **WHEN** the cohort query selects `last(customers.spend)` with no ranking argument, the cohort value's grain member `orders.customer_id` being one the `customers` home does not determine
- **THEN** the cohort value is no default-key candidate and the key resolves to the `customers` home's own default time dimension, exactly as for a row-level time dimension the home does not determine

#### Scenario: Time-ordered transform as its own axis
- **WHEN** the only time dimension is `time_shift(min(orders.ordered_at, partition_by=orders.customer_id), 1)` at `month`
- **THEN** planning fails with the time-axis typed error, and no SQL is generated
