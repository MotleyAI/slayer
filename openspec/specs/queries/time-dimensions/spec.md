# queries/time-dimensions Specification

## Purpose
The `TimeDimension` input contract: which keys may name the time column, and how the
object is serialized and advertised, independent of any one query surface.

## Requirements

### Requirement: column is an accepted alias of dimension

A time dimension SHALL accept its dimension under either the key `field` or the key
`column`, with identical coercion: a string holding a Mode-B row-level expression (a bare
or dotted column reference being the one-leaf case), or the legacy column-reference object
`{"name": …, "dataset": …}`, which SHALL be read as the dotted text `dataset.name`. Serialization
SHALL always emit `field` as a string, and the JSON schema SHALL advertise `field` as
a string property.

#### Scenario: column key validates and dumps as dimension

- **WHEN** a query is constructed with
  `time_dimensions` = `[{"column": "created_at", "granularity": "month"}]`
- **THEN** the time dimension's dimension is `created_at`, and dumping the query emits
  `{"field": "created_at", "granularity": "month"}` with no `column` key

#### Scenario: dimension key still validates

- **WHEN** a query is constructed with
  `time_dimensions` = `[{"field": "created_at", "granularity": "month"}]`
- **THEN** it validates exactly as before, and constructing the object with the
  `field` keyword still works

#### Scenario: Legacy object form is read as text

- **WHEN** a query is constructed with
  `time_dimensions` = `[{"field": {"name": "created_at", "dataset": "customers"}, "granularity": "month"}]`
- **THEN** it equals the query with `"field": "customers.created_at"`, and dumps
  `field` as the string `customers.created_at`

#### Scenario: Schema advertises dimension

- **WHEN** the query's JSON schema is generated
- **THEN** the time-dimension object's property is `field`, typed as a string, and no
  `column` property is listed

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

### Requirement: Functional granularity form in time_dimensions entries

A string entry in `SlayerQuery.time_dimensions` SHALL be a `date_trunc('<unit>', expr)` call of the same shape, and SHALL coerce to the equivalent `TimeDimension`, whose granularity is resolved at binding when it is not built-in. Any other string entry — a bare column, a date-part extraction such as `month(created_at)`, or a call named after a granularity such as `week_sunday(created_at)` or `fiscal_year(created_at)` — SHALL be rejected at construction with a typed error naming the `date_trunc('<unit>', expr)` form and the valid built-in granularities; when the entry is a one-argument call, the error SHALL give the remedy `date_trunc('<callee>', <argument>)` (e.g. `date_trunc('month', created_at)`, `date_trunc('fiscal_year', created_at)`). A well-shaped entry whose unit names no built-in or datasource granularity SHALL fail at binding with the unknown-granularity error listing the built-in and the datasource's granularities; no default granularity is invented. The string form SHALL be accepted wherever queries enter the system (REST API, MCP `query` tool, stored queries).

#### Scenario: functional string entry coerces

- WHEN a query has `time_dimensions=["date_trunc('month', created_at)"]`
- THEN it is equivalent to `time_dimensions=[{"field": "created_at", "granularity": "month"}]`

#### Scenario: functional string entry over an expression coerces

- WHEN a query has `time_dimensions=["date_trunc('month', CAST(created_txt AS DATE))"]`
- THEN it is equivalent to `time_dimensions=[{"field": "CAST(created_txt AS DATE)", "granularity": "month"}]`

#### Scenario: bare column string rejected with remedy

- WHEN a query has `time_dimensions=["created_at"]`
- THEN construction fails with an error naming the `date_trunc('<unit>', expr)` form and the valid granularities

#### Scenario: unknown callee fails at binding

- WHEN a query has `time_dimensions=["date_trunc('mnth', created_at)"]` against a datasource defining `fiscal_year`
- THEN planning fails with the unknown-granularity error listing the nine built-in granularities and `fiscal_year`

#### Scenario: string entries accepted at the API surfaces

- WHEN a query with a string `time_dimensions` entry arrives via the REST API or the MCP `query` tool
- THEN it is accepted and behaves identically to the core form

#### Scenario: Extraction string entry rejected with the exact remedy

- WHEN a query has `time_dimensions=["month(created_at)"]` or `time_dimensions=["week_sunday(created_at)"]`
- THEN construction fails with the typed error naming `date_trunc('month', created_at)`, respectively `date_trunc('week_sunday', created_at)`

#### Scenario: Custom-granularity call string rejected

- WHEN a query against a datasource defining `fiscal_year` has `time_dimensions=["fiscal_year(created_at)"]`
- THEN construction fails with the typed error naming the `date_trunc('<unit>', expr)` form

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

### Requirement: Result keys disambiguate same-column time dimensions

When two or more projected unnamed time dimensions share the same bound source — a column or an expression — at different granularities, each of their result keys SHALL be the usual key with the granularity appended (`orders.created_at.month`, `orders.created_at.year`). An unnamed time dimension whose source no other projected time dimension shares SHALL keep its granularity-free key, and a named one SHALL never carry the suffix (› Time dimension names). Exact-duplicate time dimensions (the same dimension, granularity, date range, name and label) SHALL be deduplicated at construction; time dimensions sharing dimension and granularity but differing in date range, name or label SHALL be rejected at construction. At construction two dimensions are the same when their parsed expressions are equal once read in the qualified syntax (`created_at` converts to `orders.created_at` in a query naming population `orders`, `queries/references`), never on their text, so text inside a string literal or quoted identifier is compared exactly and never read as a qualifier. Time dimensions whose dimensions are spelled differently but resolve to the same bucket (the same bound time-truncation identity), disagreeing in date range, name or label, SHALL be rejected at binding — backstopping the construction-time check for spellings that only prove equivalent once resolved. Such spellings that share their name (an unnamed one's derived from its template) and agree in date range and label SHALL be deduplicated at binding into one projected time dimension, as exact duplicates are at construction.

#### Scenario: two granularities of one column

- WHEN a query projects `date_trunc('month', created_at)` and `date_trunc('year', created_at)`
- THEN the result has two columns keyed `<dataset>.created_at.month` and `<dataset>.created_at.year` with correctly bucketed values

#### Scenario: two granularities of one expression

- WHEN a query projects `date_trunc('month', coalesce(shipped_at, created_at))` and `date_trunc('year', coalesce(shipped_at, created_at))`
- THEN the result has two columns keyed `<dataset>.coalesce_shipped_at_created_at.month` and `<dataset>.coalesce_shipped_at_created_at.year`

#### Scenario: single time dimension keeps its key

- WHEN a query projects a single time dimension on `created_at`
- THEN its result key stays `<dataset>.created_at` with no granularity suffix

#### Scenario: exact duplicates dedupe

- WHEN a query lists `date_trunc('month', created_at)` twice (in either form)
- THEN the query behaves as if it were listed once

#### Scenario: a root-qualified duplicate dedupes

- WHEN a query rooted at `orders` lists `date_trunc('month', created_at)` and `date_trunc('month', orders.created_at)`
- THEN the query behaves as if `date_trunc('month', created_at)` were listed once

#### Scenario: literals are never conflated

- WHEN a query lists the month time dimensions `iif(note = 'orders.a', created_at, shipped_at)` and `iif(note = 'a', created_at, shipped_at)` with different date ranges
- THEN construction accepts both as distinct time dimensions

#### Scenario: same column and granularity with differing metadata rejected

- WHEN a query lists two time dimensions on the same dimension and granularity that differ in date range or label
- THEN construction fails with an error naming the collision

#### Scenario: equivalent spellings with differing metadata rejected at binding

- WHEN two projected time dimensions name one source via different spellings (e.g. `coalesce(shipped_at, created_at)` and `COALESCE(shipped_at,created_at)`) that resolve to the same bucket but differ in date range or label
- THEN the query fails with an error naming the conflict

#### Scenario: equivalent spellings with agreeing metadata dedupe at binding

- WHEN two projected time dimensions name one source via different spellings (e.g. `coalesce(shipped_at, created_at)` and `COALESCE(shipped_at,created_at)`) at one granularity, agreeing in date range, name and label
- THEN the query behaves as if it were listed once, by executed values on SQLite and DuckDB

### Requirement: main_time_dimension over same-column buckets fails closed

`main_time_dimension` SHALL select a projected time dimension by its name (› Time dimension names), or, for a column time dimension, by the column's full or leaf name. When several projected time dimensions share a source at different granularities, a reference that matches them all cannot pick a bucket and SHALL be rejected as ambiguous, naming the per-granularity candidates (`date_trunc('month', created_at)`, `date_trunc('year', created_at)`). A `main_time_dimension` that resolves to exactly one projected time dimension (a lone time dimension, a distinct source, a full-name match, or a name match) SHALL continue to select it.

#### Scenario: ambiguous bare-column main_time_dimension rejected

- WHEN a query projects `date_trunc('month', created_at)` and `date_trunc('year', created_at)`, sets `main_time_dimension="created_at"`, and carries a time-ordered transform
- THEN the query fails with an ambiguity error naming `date_trunc('month', created_at)` and `date_trunc('year', created_at)`

#### Scenario: main_time_dimension on a distinct column still resolves

- WHEN a query projects time dimensions on two different columns and `main_time_dimension` names one of them
- THEN that time dimension is selected as the transform axis

#### Scenario: main_time_dimension names an expression time dimension

- WHEN a query projects `date_trunc('month', created_at)` and the time dimension `coalesce(shipped_at, created_at)` at `month` named `effective_at`, sets `main_time_dimension="effective_at"`, and selects `cumsum(count(*))`
- THEN the running count accumulates along the `effective_at` months, by executed values

### Requirement: Functional form is advertised

The MCP `query` tool documentation SHALL name every `TimeGranularity` value and the functional `date_trunc('<unit>', expr)` form for dimensions and time dimensions.

#### Scenario: tool docs list all granularities

- WHEN the MCP `query` tool's argument documentation is inspected
- THEN it names all nine granularity values and the `date_trunc('<unit>', expr)` form

### Requirement: Time dimensions bind on stage datasets

A `TimeDimension` in a downstream stage of a multi-stage query SHALL bind against any column of its upstream stage's schema whose type is DATE or TIMESTAMP, exactly as it binds against a model column: the stage column is bucketed at the requested granularity, the result key is the stage-prefixed column name, and the bucket takes part in the stage's grain alongside its plain dimensions. A column the upstream stage already bucketed SHALL re-bucket at the same granularity (idempotent) or at a coarser granularity the upstream one nests into. A column the upstream stage did not bucket — a raw temporal column projected as a plain dimension, or an aggregate output such as the `max` of a timestamp, including the auto-named `partition_by` form — SHALL accept every granularity. The binding SHALL work at any depth of the stage chain and for multi-hop flat names.

#### Scenario: Same granularity re-binds a multi-hop flat name

- **WHEN** an inner stage projects `customers.regions.last_activity_at` at `month` and the outer stage declares a time dimension on the flat name `customers__regions__last_activity_at` at `month`
- **THEN** the outer stage groups by that column's month bucket, its result key is the stage-prefixed flat name, and the executed values equal the upstream buckets

#### Scenario: Coarser granularity re-buckets

- **WHEN** an inner stage buckets `created_at` at `month` with a revenue sum, and the outer stage declares a time dimension on `created_at` at `year` with the sum of the inner sums
- **THEN** the outer stage returns one row per year whose value is the sum of that year's monthly sums, by executed values on SQLite and DuckDB

#### Scenario: Raw temporal column projected by the inner stage

- **WHEN** an inner stage projects `created_at` as a plain dimension and the outer stage declares a time dimension on `created_at` at `month`
- **THEN** the outer stage groups by month with correct executed values

#### Scenario: Aggregate-output timestamp with the partition_by auto-name and a same-column filter

- **WHEN** an inner stage grouped by `customer_id` selects `max(ordered_at, partition_by=customer_id)` (auto-named `ordered_at_max_partition_by_customer_id`), and the outer stage declares a time dimension on that column at `month`, a filter `ordered_at_max_partition_by_customer_id >= '<date>'` and a count
- **THEN** the query executes on SQLite and DuckDB, returns one row per cohort month with the count of customers whose last order falls in that month and after the filter date, and the same query binds at every granularity, `day` included, with no re-bucketing error

#### Scenario: Three-stage chain

- **WHEN** stage one buckets `created_at` at `month`, stage two declares a time dimension on `created_at` at `month` over stage one, and stage three declares one at `year` over stage two
- **THEN** stage three returns one row per year with correct executed values

#### Scenario: Stage time dimension joins the stage grain

- **WHEN** an outer stage declares a plain stage dimension and a stage time dimension together
- **THEN** the result has one row per (dimension value, bucket) with correct executed values

### Requirement: Re-bucketing a stage column is typed

Planning SHALL fail with a typed error (a `ValueError` subclass naming the time dimension), raised by the checker before any SQL is generated, when a stage time dimension's column is not DATE / TIMESTAMP, or when the requested granularity does not equal the upstream bucket's granularity and the upstream granularity does not nest into it. Every stage column carries a type (per `queries/multi-stage` › Every stage column carries a type). Nesting is: `second → minute → hour → day`, `day → week`, `day → week_sunday`, `day → month → quarter → year`, closed under transitivity; every other pair (finer, or non-nesting such as `week` against `month` in either direction, or `week` against `week_sunday`) is rejected. The re-bucketing error MUST name both granularities and the remedy (request the same or a nesting-coarser granularity, or bucket the raw column instead), and MUST be the same message whether the bucketed column belongs to a stage or to a model — it does not refer to an upstream stage. An unknown stage column SHALL raise the existing unknown-reference error listing the stage's columns, and a dotted name against a stage SHALL keep the existing illegal-scope error.

#### Scenario: Finer granularity rejected

- **WHEN** an inner stage buckets `created_at` at `month` and the outer stage declares a time dimension on `created_at` at `day`
- **THEN** planning fails with the typed error naming `month`, `day` and the remedy, and no SQL is generated

#### Scenario: Non-nesting granularities rejected in both directions

- **WHEN** an inner stage buckets `created_at` at `month` and the outer stage requests `week`, or the inner stage buckets at `week` and the outer requests `month`
- **THEN** planning fails with the same typed error naming both granularities

#### Scenario: Non-temporal stage column rejected

- **WHEN** the outer stage declares a time dimension on a TEXT column of the inner stage
- **THEN** planning fails with the typed error stating the column must be temporal (DATE / TIMESTAMP) and naming the observed type

#### Scenario: Untyped stage column fails closed

- **WHEN** the outer stage declares a time dimension on an inner-stage column that projects only `null` (a stage column always carries a type; this one is INT)
- **THEN** planning fails with the temporal-column typed error naming the observed type INT

#### Scenario: Unknown and dotted names keep their binder errors

- **WHEN** the outer stage declares a time dimension on a name the inner stage does not project, or on a dotted name
- **THEN** planning fails with the unknown-reference error listing the stage's columns, or the illegal-scope error, respectively

#### Scenario: One message for stage and model columns

- **WHEN** a finer time dimension is requested over a stage column bucketed at `month` and over a model column carrying granularity `month`
- **THEN** both fail with the same typed error text, which names both granularities and the remedy and does not mention an upstream stage

### Requirement: Functional surfaces apply to stage time dimensions

A `date_trunc('<unit>', col)` order entry over a stage time dimension SHALL sort by that bucket, and two stage time dimensions on one stage column at different granularities SHALL carry granularity-suffixed result keys, identically to the model-scope behaviour.

#### Scenario: Order by the stage bucket

- **WHEN** an outer stage declares a time dimension on `created_at` at `month` and orders by `"date_trunc('month', created_at)"` descending
- **THEN** rows sort by the month bucket descending, identically to ordering by `created_at`

#### Scenario: Two granularities of one stage column

- **WHEN** an outer stage declares time dimensions on `created_at` at `month` and at `year`
- **THEN** the result has keys `<stage>.created_at.month` and `<stage>.created_at.year` with correctly bucketed values

### Requirement: Re-bucketing a bucketed model column is typed

A time dimension over a model column that carries a granularity — a query-backed model's cached bucketed column, or a table-backed column declaring one — SHALL follow the same rule as a stage column: the same granularity re-binds, a granularity the recorded one nests into re-buckets, and a finer or non-nesting granularity is the typed re-bucketing error raised before any SQL is generated. The rule SHALL apply however the column is reached — bare, dotted through a join path, or through a nested query-backed model.

#### Scenario: Finer granularity over a query-backed model column rejected

- **WHEN** a query-backed model `monthly` is saved from a query bucketing `created_at` at `month` with a revenue sum, and a query on `monthly` requests a time dimension on `created_at` at `day`
- **THEN** planning fails with the typed re-bucketing error naming `month`, `day` and the remedy, and no SQL is generated, on SQLite and DuckDB

#### Scenario: Same granularity over a query-backed model column executes

- **WHEN** a query on `monthly` requests a time dimension on `created_at` at `month` with the sum of `rev`
- **THEN** it executes on SQLite and DuckDB and returns the same buckets and values as `monthly` itself

#### Scenario: Coarser granularity over a query-backed model column executes

- **WHEN** a query on `monthly` requests a time dimension on `created_at` at `year` with the sum of `rev`
- **THEN** it executes on SQLite and DuckDB and returns one row per year whose value is the sum of that year's monthly sums

### Requirement: Sibling-stage stand-ins carry the bucket

When a stage of a multi-stage query binds against a sibling stage through a model-shaped scope — a stage reading a named sibling that it extends, or a join or dotted reference to a sibling — the sibling's bucketed columns SHALL carry their granularity into that scope, so the re-bucketing rule applies exactly as it does for the flat stage-schema binding.

#### Scenario: ModelExtension over a bucketed sibling rejects finer

- **WHEN** a named stage buckets `created_at` at `month`, and a later stage whose source is that sibling, which it also extends, declares a time dimension on `created_at` at `day`
- **THEN** planning fails with the typed re-bucketing error, and the same shape at `year` executes with correct values

#### Scenario: Stage join to a bucketed sibling rejects finer

- **WHEN** a named stage buckets `created_at` at `month`, and a later stage joins it and declares a time dimension on the dotted sibling column at `day`
- **THEN** planning fails with the typed re-bucketing error, and the same shape at `month` binds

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

### Requirement: An expression time dimension behaves as a column in every time position

Every rule stated for a time dimension's column SHALL apply to an expression time dimension's per-row value: its `date_range` SHALL restrict the rows whose value falls in the range and SHALL take date bounds when the expression types DATE and instant bounds when it types TIMESTAMP; `whole_periods_only` SHALL snap its bounds by the same rule; a frame bound written as a comparison of the expression (or `date_trunc('<unit>', expression)`) with a time point SHALL behave as a frame bound on that time dimension; `window=` aggregations, time-ordered transforms and the `first` / `last` collapse SHALL use it as their time axis; and a downstream stage SHALL see it as a temporal column carrying the bucket granularity, re-bucketable under the existing nesting rule. Its values, row counts and companion measures SHALL equal those of the same query over a column holding the expression's per-row values.

#### Scenario: Date range on an expression time dimension
- **WHEN** a query buckets `coalesce(shipped_at, created_at)` at `month` with `date_range` `["2025-01-01", "2025-03-31"]`
- **THEN** only orders whose coalesced timestamp falls in the range are counted, and the result has the January–March buckets, by executed values

#### Scenario: DATE-typed expression takes date bounds
- **WHEN** the time dimension is `CAST(created_at AS DATE)` with `date_range` `["2025-01", "2025-02"]` and `whole_periods_only`
- **THEN** the bounds are compared as dates and snap to whole periods exactly as for a DATE column, by executed values

#### Scenario: Rolling window and change over an expression axis
- **WHEN** a query buckets `coalesce(shipped_at, created_at)` at `month` and selects `sum(amount, window='3m')` and `change(sum(amount))`
- **THEN** both read the months of the coalesced timestamp, including rows before the visible range for the window, by hand-computed executed values

#### Scenario: Two-stage re-bucketing of an expression time dimension
- **WHEN** an inner stage buckets `coalesce(shipped_at, created_at)` at `month` with a revenue sum, and the outer stage buckets that output column at `year` and at `day`
- **THEN** the `year` query returns one row per year summing the monthly sums, and the `day` query fails with the typed re-bucketing error naming `month` and `day`

#### Scenario: Equal to a column holding the per-row values
- **WHEN** a model declares a derived column `ts` with SQL `COALESCE(shipped_at, created_at)` and two queries bucket `ts` and `coalesce(shipped_at, created_at)` at `month` with the same measures
- **THEN** both return identical rows and values

### Requirement: Time dimension names

A time dimension SHALL accept an optional `name`. An unnamed column time dimension SHALL keep its existing result key. An unnamed expression time dimension SHALL be named by the one naming rule that names an unnamed computed dimension (`queries/measure-naming` › One namer derives every name, at every depth), its own granularity never entering the name, and its result key SHALL be that name prefixed by its references' common anchor (`queries/references`), extended with the granularity exactly when another projected time dimension shares its bound source. A named time dimension's result key SHALL be its bare name, never extended with the granularity. Names SHALL be unique across a query's dimensions and time dimensions; a collision between given names SHALL fail at construction naming it, and one involving a derived name at binding, naming it. A time dimension MAY be referred to by its name from `main_time_dimension` and from `partition_by=`, exactly as a computed dimension is by its name.

#### Scenario: Unnamed expression time dimension's key
- **WHEN** a query on `orders` buckets `coalesce(shipped_at, created_at)` at `month`
- **THEN** its result key is `orders.coalesce_shipped_at_created_at`

#### Scenario: Named time dimension
- **WHEN** the same time dimension carries `"name": "effective_at"`
- **THEN** its result key is `effective_at`, and `main_time_dimension` `"effective_at"` selects it as the axis of a `cumsum` measure in a query that also buckets `created_at`

#### Scenario: Named column time dimension
- **WHEN** a time dimension on `created_at` at `month` carries `"name": "m"`
- **THEN** its result key is `m` and its values equal the unnamed form's

#### Scenario: Partition by a time dimension's name
- **WHEN** a query buckets `coalesce(shipped_at, created_at)` at `month` named `effective_at`, groups by `region`, and selects `sum(amount, partition_by=effective_at)`
- **THEN** each row carries its month's total across regions, by executed values

#### Scenario: Name collision rejected
- **WHEN** a query declares a computed dimension and a time dimension both named `m`
- **THEN** construction fails with an error naming `m`

#### Scenario: Derived-name collision rejected at binding
- **WHEN** a query declares an unnamed computed dimension `coalesce(orders.shipped_at, orders.created_at)` and an unnamed time dimension bucketing `coalesce(orders.shipped_at, orders.created_at)` at `month`, and another declares two distinct unnamed computed dimensions whose derived names coincide
- **THEN** binding fails with an error naming the shared name and suggesting an `alias`

### Requirement: Re-bucketing is judged per bucketed leaf

A time dimension over an expression SHALL obey the re-bucketing rule for every bucketed temporal column the expression reads — a column carrying a granularity (a query-backed model's cached bucket, a table-backed column declaring one, a sibling stage's stand-in) or a stage column its upstream stage bucketed: the requested granularity SHALL equal that leaf's granularity or be one it nests into, else planning SHALL fail with the existing typed re-bucketing error naming that leaf, both granularities and the remedy. Leaves carrying no granularity and non-temporal leaves SHALL impose nothing.

#### Scenario: Cast of a month-bucketed column at day rejected
- **WHEN** a query on the query-backed `monthly` model (bucketing `created_at` at `month`) buckets `CAST(created_at AS DATE)` at `day`
- **THEN** planning fails with the typed re-bucketing error naming `created_at`, `month` and `day`, and no SQL is generated

#### Scenario: Same and coarser granularities bind
- **WHEN** the same expression is bucketed at `month` and at `year`
- **THEN** each executes on SQLite and DuckDB with the monthly and yearly values

#### Scenario: A bucketed leaf beside an unbucketed one still binds the rule
- **WHEN** a query buckets `coalesce(created_at, refunded_at)` at `day`, `created_at` bucketed at `month` and `refunded_at` unbucketed
- **THEN** planning fails with the typed re-bucketing error naming `created_at`

### Requirement: Cube's time-dimension keys

A time dimension carrying Cube's `dateRange` SHALL behave exactly as the same time dimension carrying `date_range` with that value. A time dimension carrying Cube's `compareDateRange` SHALL be refused with a typed error naming the key and stating that period comparison is written with the `change`, `change_pct` or `time_shift` metrics.

#### Scenario: dateRange filters like date_range
- **WHEN** the demo query of `orders` with metrics `total_revenue` and `order_count` and time dimension `ordered_at` at month carries `dateRange: ["2026-05-01", "2026-06-30"]`
- **THEN** it returns the same two rows (May and June 2026) and the same SQL as with `date_range`, not every month of history

#### Scenario: compareDateRange is refused with the SLayer equivalent
- **WHEN** a time dimension carries `compareDateRange`
- **THEN** it is refused with a typed error naming `compareDateRange` and pointing to `change`, `change_pct` and `time_shift`

#### Scenario: String shorthand time dimensions are unaffected
- **WHEN** a time dimension is given in its string shorthand
- **THEN** it is accepted and runs as before

### Requirement: A time bucket of an attached value behaves as a column's in every time position

A time dimension whose field reads attached values (› Time dimensions accept row-level expressions) SHALL behave in every time position exactly as a time dimension on a column holding the field's per-row values: it is a grain member and a time axis like any other; its `date_range` and frame bounds restrict the home rows whose value falls in the range and `whole_periods_only` snaps them; time-ordered transforms (`cumsum`, `lag`, `lead`, `time_shift`, `change`, `change_pct`, `consecutive_periods`) and `window=` aggregations use it as their axis; a ranked aggregation's default ranking key reads its per-row value, judged by `queries/semantics` › Home dataset (Axiom 2.4) like any ranking key — except a ranked aggregation the value contains, for which it is no candidate (`aggregations/functional-form` › Default ranking key); the same bucket text in a filter, an order key or a measure is the projected bucket; a filter on such a bucket, or on a date function of the attached value, that the query does not project SHALL restrict every measure, whichever dataset it aggregates and whatever the population, to exactly the rows and values of the same query with that bucket or function as a dimension, sliced to the filtered value (`queries/semantics` › Law 5); and a downstream stage sees it as a temporal column carrying the bucket granularity, re-bucketable under the existing nesting rule. A bucket's recorded granularity and time zone SHALL be part of its operand's type: a value-picking aggregation (`min`, `max`, `first`, `last`) keeps its input's, any other aggregate is unbucketed, and the re-bucketing and zone checks SHALL read that type, never the aggregate's interior. A time-ordered transform inside the time dimension whose axis would be that time dimension itself SHALL fail with the time-axis typed error of `queries/semantics` › Transforms are typed (11.3).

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

#### Scenario: A filter on the cohort year alone, measured on a child dataset
- **WHEN** customers 1, 2 and 3 have orders `(order, customer, order_date)` = `(1, 1, 1992-03-01)`, `(2, 1, 1993-05-01)`, `(3, 2, 1993-02-01)`, `(4, 3, 1992-07-01)`, `(5, 3, 1994-01-01)` (DATE order dates), each lineitem `(order, extended_price, discount)` = `(1, 100, 0.1)`, `(1, 50, 0)`, `(2, 200, 0.5)`, `(3, 80, 0)`, `(4, 40, 0.25)`, `(5, 60, 0)` reads its order, and a query with population `orders` and the measure `sum(lineitem.extended_price * (1 - lineitem.discount))` filters on `date_trunc('year', min(orders.order_date, partition_by=orders.customer_key)) = DATE '1992-01-01'`
- **THEN** it returns 330 — the revenue of customers 1 and 3, whose first order is in 1992 — equal to the 1992 row of the same query with that `date_trunc(…)` as a dimension (1992 → 330, 1993 → 80), on SQLite and DuckDB

#### Scenario: The cohort filter under every population
- **WHEN** the same filter and measure run with population `lineitem`, and with no population
- **THEN** each returns 330, equal to the dimension route's 1992 row under the same population, on SQLite and DuckDB

#### Scenario: A date function of the cohort in a filter
- **WHEN** the query with population `orders` instead filters on `year(min(orders.order_date, partition_by=orders.customer_key)) = 1992`
- **THEN** it returns 330, on SQLite and DuckDB

#### Scenario: An attached value of any type read where the filter is pushed
- **WHEN** a filter the query does not project compares with a literal one of: an attached boolean read as a number, an attached DATE (against a timestamp literal), an attached integer, an attached decimal, or an attached value NULL on every row — and the measure aggregates a child dataset of the population
- **THEN** each returns the hand-computed rows of the same query with the filtered value as a dimension, sliced to the rows the filter keeps, on SQLite and DuckDB

#### Scenario: A ranked cohort is no default ranking key of itself
- **WHEN** a query on `orders` has `time_dimensions=[{"field": "first(orders.ordered_at, partition_by=orders.customer_id)", "granularity": "month", "alias": "cohort"}]` and the measure `sum(orders.amount)`
- **THEN** it returns the rows of the cohort-month query (› Cohort month), by executed values on SQLite and DuckDB

### Requirement: A time bucket of an aggregate is attributed by the aggregate's grain
A dimension or time dimension that buckets an aggregate — a time dimension with a granularity over it, `date_trunc` of it, or a bucket of a row-level expression over it — SHALL be attributable to an aggregation exactly when the same aggregate unbucketed is: when the aggregation's home determines every member of the bucketed aggregate's grain (semantics Axioms 2.3, 5 and 7). Such a dimension SHALL then carry no `associated` warning, SHALL answer under `to_many_handling='error'`, and SHALL never be associated; its rows SHALL be the rows it returns when associated, whatever the population.

#### Scenario: A cohort year is attributed from a determining home
- **WHEN** on data where each lineitem has one order and each order one customer, a query with the time dimensions `min(orders.order_date, partition_by=orders.customer_key)` (granularity `year`) and `orders.order_date` (granularity `year`) and the metric `lineitem.revenue` runs with the population `orders`, with `lineitem`, and with none
- **THEN** none of the three carries an `associated` warning, all three return the same rows, and the earliest cohort's revenue in its own year equals all revenue of that year

#### Scenario: The error mode answers
- **WHEN** the same query runs with `to_many_handling='error'`
- **THEN** it returns the same rows instead of refusing the cohort dimension

#### Scenario: Every bucketing spelling
- **WHEN** the cohort year is written as the dimension `date_trunc('year', min(orders.order_date, partition_by=orders.customer_key))` and as `date_trunc('year', coalesce(min(orders.order_date, partition_by=orders.customer_key), DATE '1900-01-01'))`
- **THEN** each carries no `associated` warning and returns the rows of the time-dimension spelling

#### Scenario: An undetermined grain still associates
- **WHEN** the cohort year is `min(lineitem.ship_date, partition_by=lineitem.part_key)` bucketed by year, and the metric is `orders.total_price`
- **THEN** the dimension is associated with the `associated` warning, as the same aggregate unbucketed is
