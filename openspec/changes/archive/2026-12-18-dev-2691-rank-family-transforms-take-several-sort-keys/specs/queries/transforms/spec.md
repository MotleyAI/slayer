## ADDED Requirements

### Requirement: Rank-family transforms take several sort keys

`rank`, `dense_rank`, `percent_rank` and `ntile` SHALL take a keyword argument `order_by` whose value is a list of
sort items, or a single sort item without brackets. Each item SHALL be `asc(e)` or `desc(e)`, where `e` is any
orderable value: a measure, an aggregate formula, a dimension or row-level expression, or a nested transform. The
window SHALL order by every item in the written order, each ascending for `asc` and descending for `desc`. A call
SHALL give either its value positionally (with `direction=`, › Rank-family ordering direction) or `order_by=` with no
positional value, never both. `f(x, direction='d')` and `f(order_by=[d(x)])` SHALL be the identical value, as SHALL
`ntile(x, n=k)` and `ntile(n=k, order_by=[asc(x)])` (and likewise `percent_rank`); values differing in their item
list or any item's direction SHALL be distinct and never deduplicate into one. The sort items together SHALL be the
transform's input, so its operand grain is the union over every item (› Rank-family partition keys are determined by
the operand grain) and a row-level item that refines the consumer grain SHALL fail with the grain-refining-leaf error
(› Transforms reject grain-refining row-level leaves). `ntile` SHALL still break ties remaining after the written items
by the cell's grain, so a cell's bucket never depends on the plan.

Each of these SHALL fail before any SQL runs with a `TransformArgumentError`, in every position (measure, filter,
order, computed dimension, aggregation source or parameter, saved `DatasetMetric`), and the importer formula validator
SHALL apply the identical rule with the identical error: an item that is not `asc(…)` / `desc(…)` (the message showing
both); an empty `order_by=`; a positional value together with `order_by=`; `direction=` together with `order_by=` (the
message showing the `order_by=[desc(x), asc(y)]` spelling); `asc(…)` or `desc(…)` anywhere other than an `order_by=`
item (the message stating they are `order_by=` items only).

Values below use the DEV-1847 `sales` fixture over `[region, city]`, whose cells' `sum(amount)` are North Alpha 30,
Beta 60; South Alpha 40, Gamma 100; East Delta 50, Epsilon 50, Zeta 80; Gap the NULL city 12, Kappa 8; Void Xi NULL;
and `sum(quantity)` East Delta 3, Epsilon 1, Zeta 2.

#### Scenario: A tie-break orders tied cells

- **WHEN** a query over `[region, city]` selects `rank(order_by=[desc(sum(amount)), asc(city)], partition_by=region)`
- **THEN** the ranks are East Zeta 1, Delta 2, Epsilon 3; North Beta 1, Alpha 2; South Gamma 1, Alpha 2; Gap the NULL
  city 1, Kappa 2; Void Xi NULL on SQLite and DuckDB, and with `desc(city)` East is Zeta 1, Epsilon 2, Delta 3

#### Scenario: Top N per group with a tie-break

- **WHEN** the same query filters `rank(order_by=[desc(sum(amount)), asc(city)], partition_by=region) <= 2`
- **THEN** East keeps Zeta and Delta only, while the same filter on `rank(sum(amount), partition_by=region,
  direction='desc')` keeps Zeta, Delta and Epsilon

#### Scenario: A measure breaks the tie

- **WHEN** a query over `[region, city]` selects
  `dense_rank(order_by=[desc(sum(amount)), desc(sum(quantity))], partition_by=region)`
- **THEN** East is Zeta 1, Delta 2, Epsilon 3

#### Scenario: A formula as the first key

- **WHEN** a query over `[region, city]` selects
  `rank(order_by=[desc(sum(amount) / sum(quantity)), asc(city)], partition_by=region)`
- **THEN** the ranks are East Epsilon 1, Zeta 2, Delta 3; North Beta 1, Alpha 2; South Gamma 1, Alpha 2; Gap the NULL
  city 1, Kappa 2; and Void Xi, whose ratio is NULL, is NULL

#### Scenario: A nested transform as the first key

- **WHEN** a query over `[region, city]` selects
  `rank(order_by=[asc(rank(sum(amount), partition_by=region, direction='desc')), asc(city)])`
- **THEN** North Beta 1, South Gamma 2, East Zeta 3, Gap's NULL city 4, North Alpha and South Alpha 5, East Delta 7,
  East Epsilon 8, Gap Kappa 9, and Void Xi NULL

#### Scenario: Descending ntile and percent_rank

- **WHEN** a query over `[region]` selects `ntile(n=2, order_by=[desc(sum(amount))])` and
  `percent_rank(order_by=[desc(sum(amount))])`
- **THEN** `ntile` is East 1, South 1, North 2, Gap 2, Void NULL and `percent_rank` is East 0, South 1/3, North 2/3,
  Gap 1, Void NULL

#### Scenario: A tie-break decides the ntile bucket

- **WHEN** a query over `[region, city]` selects
  `ntile(n=2, order_by=[desc(sum(amount)), desc(city)], partition_by=region)`
- **THEN** East is Zeta 1, Epsilon 1, Delta 2, and with `asc(city)` East is Zeta 1, Delta 1, Epsilon 2

#### Scenario: Every position reads the same ranks

- **WHEN** the tie-break rank of › A tie-break orders tied cells is a saved `DatasetMetric` queried by name, an order
  key, a computed dimension written with explicit inner grains
  (`rank(order_by=[desc(sum(amount, partition_by=[region, city])), asc(city)], partition_by=region)`), or, over
  `[region]`, the source of `max(rank(order_by=[desc(sum(amount, partition_by=[region, city])),
  asc(min(city, partition_by=[region, city]))], partition_by=region))`
- **THEN** each reads the same ranks; the `max` is East 3, North 2, South 2, Gap 2, Void NULL

#### Scenario: Equal spellings merge, different ones stay distinct

- **WHEN** one query selects `rank(sum(amount), direction='desc')` and `rank(order_by=[desc(sum(amount))])` unnamed
- **THEN** the result carries one column; and `rank(order_by=[desc(sum(amount)), asc(city)])` beside
  `rank(order_by=[desc(sum(amount)), desc(city)])`, `rank(order_by=[asc(city), desc(sum(amount))])` or
  `rank(order_by=[desc(sum(amount)), asc(city), asc(city)])` yields one column each

#### Scenario: A single unbracketed item

- **WHEN** a query selects `rank(order_by=desc(sum(amount)))`
- **THEN** it binds to the identical value as `rank(sum(amount), direction='desc')`

#### Scenario: Malformed order_by is refused

- **WHEN** a query selects `rank(order_by=[sum(amount)])`, `rank(order_by=[])`,
  `rank(sum(amount), order_by=[asc(city)])`, `rank(order_by=[desc(sum(amount))], direction='desc')` or
  `ntile(n=2, order_by=[desc(sum(amount))], direction='asc')`
- **THEN** each fails with a `TransformArgumentError` stating its rule, and no SQL runs

#### Scenario: asc and desc outside order_by are refused

- **WHEN** a query selects the measure `desc(sum(amount))`, filters on `asc(city) = 'x'`, or passes
  `sum(amount, partition_by=desc(region))`
- **THEN** each fails with a `TransformArgumentError` stating that `asc` / `desc` are `order_by=` items only

#### Scenario: A grain-refining sort item is refused

- **WHEN** a query over `[region, city]` selects `rank(order_by=[desc(sum(amount)), asc(product)])`
- **THEN** it fails with the grain-refining-leaf error naming `rank` and `product`

#### Scenario: Importer validation shares the rule

- **WHEN** the importer formula validator parses `rank(order_by=[sum(amount)])`,
  `rank(sum(amount), order_by=[asc(city)])` or `desc(sum(amount))`
- **THEN** each fails with the same `TransformArgumentError` the query binder raises for the same formula

#### Scenario: A multi-key rank metric exports as SLayer-only

- **WHEN** a dataset holding a `DatasetMetric` whose formula is `rank(order_by=[desc(sum(amount)), asc(city)])` is
  exported to an Ossie document and loaded back
- **THEN** the metric is reported SLayer-only, as every transform is, and reloads with its formula unchanged

#### Scenario: Multi-key windows are pinned across dialects

- **WHEN** `rank`, `dense_rank`, `ntile` and `percent_rank` with two sort items, ascending and descending, are rendered
  for postgres, sqlite, duckdb, tsql and bigquery
- **THEN** each window orders by both items in their directions, only the first item carries the NULL guard, the
  later item states its NULL placement explicitly, and the generated SQL matches recorded golden baselines

## MODIFIED Requirements

### Requirement: Rank-family ordering direction

`direction` SHALL be the one-key spelling of `order_by=` (› Rank-family transforms take several sort keys) on all four
rank-family transforms: a keyword argument whose value is a string literal `asc`, `desc`, `ascending` or `descending`
(any case, surrounding whitespace ignored), normalised to `asc` / `desc`, ordering the window by the positional value
ascending for `asc` and descending for `desc`. On `rank` and `dense_rank` it SHALL be required unless `order_by=` is
given. On `ntile` and `percent_rank` it SHALL be optional with `asc` the default, so without it `ntile` bucket 1 holds
the lowest values and a higher value never gets a lower `percent_rank`. `direction` SHALL combine with
`partition_by=` and SHALL accept any orderable inner, numeric or not. A missing, unrecognised or non-literal
`direction` SHALL fail before any SQL runs with a `TransformArgumentError` (a `QueryTypeError`), in every position
(measure, filter, order, computed dimension, aggregation parameter, saved `DatasetMetric`); the missing-direction
message SHALL show both `direction='asc'` (lowest first) and `direction='desc'` (highest first). The importer formula
validator SHALL apply the identical rule with the identical error. `rank(x, direction='asc')` and
`rank(x, direction='desc')` SHALL be distinct values that never deduplicate into one, and `ntile(x, n=k)` and
`ntile(x, n=k, direction='asc')` SHALL be the identical value.

Values below use the DEV-1847 `sales` fixture, whose region totals are North
90, South 140, East 180, Gap 20 and Void NULL.

#### Scenario: Ascending rank puts the lowest value first

- **WHEN** a query over `[region]` selects `rank(sum(amount), direction='asc')`
- **THEN** the window orders the inner ascending and the ranks are Gap 1, North 2,
  South 3, East 4, Void NULL on SQLite and DuckDB

#### Scenario: Descending rank puts the highest value first

- **WHEN** a query over `[region]` selects `rank(sum(amount), direction='desc')`
- **THEN** the window orders the inner descending and the ranks are East 1, South 2,
  North 3, Gap 4, Void NULL

#### Scenario: dense_rank takes the same direction

- **WHEN** a query over `[region]` selects `dense_rank(sum(amount), direction='asc')`
- **THEN** the ranks are Gap 1, North 2, South 3, East 4, Void NULL

#### Scenario: Direction synonyms normalise

- **WHEN** a query selects `rank(sum(amount), direction=' Descending ')`
- **THEN** it binds to the identical value as `rank(sum(amount), direction='desc')`

#### Scenario: Non-numeric inner ranks ascending

- **WHEN** a query over `[region]` selects `rank(min(city), direction='asc')`
- **THEN** the ranks are North 1 and South 1 (both `Alpha`), East 3 (`Delta`), Gap 4
  (`Kappa`), Void 5 (`Xi`)

#### Scenario: Direction combines with partition_by

- **WHEN** a query over `[region, city]` selects
  `rank(sum(amount), partition_by=region, direction='asc')`
- **THEN** each city ranks lowest-first within its region: East Delta 1, Epsilon 1,
  Zeta 3; North Alpha 1, Beta 2; South Alpha 1, Gamma 2; Gap Kappa 1, the NULL city
  2; Void Xi NULL

#### Scenario: Both directions in one query stay distinct

- **WHEN** one query selects both `rank(sum(amount), direction='asc')` and
  `rank(sum(amount), direction='desc')` unnamed
- **THEN** the result carries two columns with the ascending and descending ranks
  above, never one deduplicated column

#### Scenario: Missing direction fails naming both spellings

- **WHEN** a query selects, filters on, or orders by `rank(sum(amount))` or
  `dense_rank(sum(amount), partition_by=region)`, or queries a saved
  `DatasetMetric` whose formula is `rank(sum(amount))`
- **THEN** it fails with a `TransformArgumentError` naming the transform and showing
  `direction='asc'` (lowest first) and `direction='desc'` (highest first), and no SQL
  runs

#### Scenario: Unrecognised or non-literal direction fails

- **WHEN** a query selects `rank(sum(amount), direction='up')`,
  `rank(sum(amount), direction=region)` or `ntile(sum(amount), n=2, direction='sideways')`
- **THEN** it fails with a `TransformArgumentError` listing the accepted values

#### Scenario: ntile and percent_rank take an optional direction

- **WHEN** a query over `[region]` selects `ntile(sum(amount), n=2, direction='desc')` and
  `percent_rank(sum(amount), direction='desc')`
- **THEN** `ntile` is East 1, South 1, North 2, Gap 2, Void NULL and `percent_rank` is East 0, South 1/3, North 2/3,
  Gap 1, Void NULL, each the identical value as its `order_by=[desc(sum(amount))]` spelling

#### Scenario: ntile and percent_rank reject direction

- **WHEN** a query selects `ntile(n=2, order_by=[desc(sum(amount))], direction='desc')` or
  `percent_rank(order_by=[asc(sum(amount))], direction='asc')`
- **THEN** it fails with a `TransformArgumentError` stating that `direction=` is the one-key spelling and cannot be
  combined with `order_by=`, and no SQL runs

#### Scenario: ntile and percent_rank order ascending

- **WHEN** a query over `[region]` selects `ntile(sum(amount), n=2)` and
  `percent_rank(sum(amount))`
- **THEN** `ntile` is Gap 1, North 1, South 2, East 2, Void NULL and `percent_rank` is
  Gap 0, North 1/3, South 2/3, East 1, Void NULL, each the identical value as its `direction='asc'` spelling

#### Scenario: Importer validation shares the rule

- **WHEN** the importer formula validator parses `rank(sum(amount))`,
  `rank(sum(amount), direction='sideways')` or `ntile(sum(amount), n=4, direction='up')`
- **THEN** each fails with the same `TransformArgumentError` the query binder raises
  for the same formula

#### Scenario: Window ordering is pinned across dialects

- **WHEN** `rank` with each direction, `dense_rank`, `ntile` and `percent_rank` with each direction are
  rendered for postgres, sqlite, duckdb, tsql and bigquery
- **THEN** each window orders the inner by the stated direction (`ASC` for `ntile` /
  `percent_rank` without one) and the generated SQL matches recorded golden baselines

### Requirement: Rank-family NULL inputs rank NULL

For `rank`, `dense_rank`, `ntile` and `percent_rank`, a row whose first sort key (the positional value, or the first
`order_by=` item) is NULL SHALL get a NULL result. NULL rows SHALL NOT take a rank position or an
`ntile` bucket, nor count in `percent_rank`'s denominator, within each partition;
the non-NULL rows SHALL rank exactly as if the NULL rows were absent. A NULL in a later sort key SHALL NOT make the
result NULL: it SHALL sort as the largest value, last for `asc` and first for `desc`. The result
SHALL be identical on every supported dialect, independent of the dialect's
native NULL ordering.

#### Scenario: Mixed NULL and non-NULL inners

- **WHEN** a query over `[region]` selects `rank(sum(amount), direction='desc')`,
  `percent_rank(sum(amount))` and `ntile(sum(amount), n=2)` on the `sales` fixture
- **THEN** Void (NULL total) gets NULL for all three, and the other regions get the
  values of the ordering-direction scenarios above, `percent_rank`'s denominator
  counting four rows, on SQLite and DuckDB

#### Scenario: An all-NULL partition ranks NULL without disturbing others

- **WHEN** a query over `[region, city]` selects
  `dense_rank(sum(amount), partition_by=region, direction='desc')`
- **THEN** Void Xi (NULL total) is NULL, and every other region's cities rank as they
  would without Void

#### Scenario: A NULL row inside a partition takes no position

- **WHEN** a query over `[region, city]` selects
  `rank(city, partition_by=region, direction='asc')`
- **THEN** Gap's NULL city is NULL and Kappa is 1; East Delta 1, Epsilon 2, Zeta 3

#### Scenario: A NULL first key ranks NULL

- **WHEN** a query over `[region, city]` selects `rank(order_by=[asc(city), asc(region)])`
- **THEN** Gap's NULL city is NULL and the others are North Alpha 1, South Alpha 2, Beta 3, Delta 4, Epsilon 5,
  Gamma 6, Kappa 7, Xi 8, Zeta 9

#### Scenario: A NULL later key sorts as the largest value

- **WHEN** a query over `[region, city]` selects `rank(order_by=[asc(region), asc(city)])`
- **THEN** East Delta 1, Epsilon 2, Zeta 3, Gap Kappa 4, Gap's NULL city 5, North Alpha 6, Beta 7, South Alpha 8,
  Gamma 9, Void Xi 10; with `desc(city)` Gap's NULL city is 4 and Kappa 5

#### Scenario: A filter on rank drops NULL-ranked rows

- **WHEN** a query over `[region]` filters `rank(sum(amount), direction='asc') <= 5`
- **THEN** East, Gap, North and South survive and Void does not

#### Scenario: NULL handling does not depend on the dialect's NULL ordering

- **WHEN** the rank family, with one sort key and with two, is rendered for tsql, whose native ordering puts NULLs
  first on `ASC`
- **THEN** the emitted SQL nulls the result for a NULL first key, keeps NULL rows out of
  the non-NULL rows' window, and places a later key's NULL as the largest value, exactly as on postgres

### Requirement: Stored rank calls without a direction load as descending

A persisted model, query or memory whose stored schema version predates this
change SHALL load with every `rank(` / `dense_rank(` call lacking a top-level
`direction=` and a top-level `order_by=` in its Mode-B fields rewritten to carry `direction='desc'`,
preserving its pre-change ordering. The Mode-B fields are `DatasetMetric.expression`
and a query's `measures`, `filters`, `dimensions`, `time_dimensions`, `order` and
`main_time_dimension`, including queries nested in `source_queries`, the measures of a
stored query's extensions (in either stored spelling), and `Memory.query`. Mode-A SQL (`DatasetField.sql`, model
`filters`, `DatasetField.filter`, aggregation templates), `ntile` / `percent_rank` calls and calls carrying
`order_by=` SHALL never be rewritten. The rewrite SHALL apply only to a payload read
from storage or one that declares an explicit schema version older than the
current one; a payload without a version, or at the current version, SHALL be
left as written, so a bare call in it fails with the missing-direction error. The
rewrite SHALL be idempotent, SHALL leave a formula it cannot tokenise
byte-identical, and a migrated model SHALL be persisted at the current
version only by a save or `slayer storage upgrade`.

#### Scenario: A stored model measure keeps its descending meaning

- **WHEN** a model stored at the previous version holds the measure
  `rank(sum(amount))` and is loaded
- **THEN** the measure reads `rank(sum(amount), direction='desc')`, the stored document
  is unchanged by the load, and querying it returns the descending ranks

#### Scenario: A stored query's every Mode-B field is rewritten

- **WHEN** a stored query-backed model's `source_queries` entry holds bare
  `rank(` / `dense_rank(` calls in a measure, a filter, an order item and a computed
  dimension expression, nested inside other calls and colon syntax
- **THEN** every call gains `direction='desc'` and nothing else in the formulas changes

#### Scenario: Unversioned legacy documents are rewritten

- **WHEN** a stored model with no `version`, whose nested source query also has no
  `version`, or a stored memory (YAML and SQLite) with no `version` or with an
  unversioned `query`, holds bare `rank(` calls
- **THEN** they load with `direction='desc'` filled in

#### Scenario: A fresh payload is never filled in

- **WHEN** a query or model with no `version`, or at the current version, is
  submitted through the API, MCP or Python with a bare `rank(sum(amount))`
- **THEN** it fails with the missing-direction `TransformArgumentError`

#### Scenario: A payload declaring an old version is treated as legacy

- **WHEN** a query submitted with an explicit older `version` holds `rank(sum(amount))`
- **THEN** it is filled in with `direction='desc'`, exactly as a stored document would be

#### Scenario: Calls that need no rewrite are untouched

- **WHEN** a stored document holds `rank(sum(amount), direction='asc')`, the text
  `rank(` inside a string literal, an attribute call `x.rank(`, `ntile(sum(amount), n=4)`,
  `percent_rank(sum(amount))`, or `dense_rank() over (order by id)` in a `DatasetField.sql`
- **THEN** each is left byte-identical

#### Scenario: Calls carrying order_by are untouched

- **WHEN** a payload declaring an older version holds `rank(order_by=[desc(sum(amount)), asc(city)])` or a
  multi-line `dense_rank(order_by=[desc(sum(amount))], partition_by=region)`, alone or nested inside another call,
  in a measure, a filter, an order item, a computed dimension, a `DatasetMetric.expression` or a `Memory.query`
- **THEN** each is left byte-identical, while a bare `rank(sum(amount))` beside it gains `direction='desc'`

#### Scenario: The rewrite is idempotent

- **WHEN** an already-migrated document is migrated again
- **THEN** it is unchanged

#### Scenario: An untokenisable formula still loads

- **WHEN** a stored model's measure formula cannot be tokenised
- **THEN** the formula is left byte-identical and the model still loads
