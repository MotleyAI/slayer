## MODIFIED Requirements

### Requirement: A bare name is a metric

A bare name in a query SHALL resolve, in order, to a name an entry of the same query declares, then to a model-scoped metric of the query's datasource (`queries/model-scoped-metrics`), and otherwise to the legacy conversion when the query names a population (see "Pre-2.0 root-relative spellings convert when a population is named"). Every entry SHALL declare its explicit name — a metric's or a dimension's alias, a computed dimension's name (its automatic name when unaliased), a time dimension's alias or expression name — and, when its result key (see "Result keys never depend on the population") is derived rather than spelled as the reference it reads, that result key; a result key spelled as a reference (a plain dimension, a saved-metric reference, an unaliased time dimension over a field) SHALL read that reference, except as an order key: an order key spelling an entry's result key, or that key's flattened column name, SHALL read the entry's column, a time dimension's bucket included. A declared name SHALL be readable alike in every position of the query that declares it — metric, dimension and time-dimension entries (inside aggregations, transforms and their arguments included), `main_time_dimension`, filters, order keys and `partition_by=` — except inside the entry that declares it, and SHALL read that entry's projected value, its declared `datatype` included; a time dimension's name SHALL read its bucket. An entry SHALL be able to read a name a later entry declares; entries whose names read one another in a cycle SHALL fail before execution with `MetricCycleError` naming the chain. A dotted name SHALL read a field or dataset-metric reference before a derived result key of the same spelling. An alias that two entries declare SHALL fail before execution with `NameCollisionError` (`DuplicateMetricNameError` for two metrics), whether or not anything reads it; any other spelling that two entries with different values declare SHALL fail where it is read with `NameCollisionError` naming both entries, and entries that merge as identical declare one name. Each stage of a multi-stage query SHALL have its own declared names. Any other bare name SHALL fail with a typed "unknown metric" error that names it and suggests each qualified field and metric of that name in the reading dataset's datasource.

#### Scenario: An alias is referenced bare
- **WHEN** a query measures `{"metric": "orders.total_revenue", "alias": "revenue"}`, filters `revenue > 100` and orders by `revenue`
- **THEN** both resolve to that entry

#### Scenario: An unknown bare name suggests qualified names
- **WHEN** a query without a population measures `max(amount)`
- **THEN** it fails with the unknown-metric error naming `amount` and suggesting `orders.amount` and `returns.amount`

#### Scenario: A metric reads sibling metric aliases
- **WHEN** a query measures `sum(orders.quantity)` aliased `qty`, `count(orders.*)` aliased `n` and `qty / n` aliased `qty_per_order`
- **THEN** `qty_per_order` equals `sum(orders.quantity) / count(orders.*)` written out, in every row

#### Scenario: A transform reads a metric alias
- **WHEN** a query with the time dimension `orders.ordered_at` at month measures `orders.total_revenue` aliased `rev` and `change_pct(rev)` aliased `growth`
- **THEN** `growth` equals `change_pct(orders.total_revenue)` written out, in every row

#### Scenario: A forward reference resolves
- **WHEN** a query measures `qty / n` aliased `qty_per_order` before `sum(orders.quantity)` aliased `qty` and `count(orders.*)` aliased `n`
- **THEN** it returns the same values as the query declaring `qty` and `n` first, with the columns in declaration order

#### Scenario: Names reading each other in a cycle are refused
- **WHEN** a query measures `b + 1` aliased `a` and `a * 2` aliased `b`
- **THEN** it fails with `MetricCycleError` naming the chain `a → b → a`

#### Scenario: An entry never reads its own name
- **WHEN** `orders` has the metric `total_revenue` and a query with `population: "orders"` measures `{"metric": "total_revenue", "alias": "total_revenue"}`
- **THEN** it runs as `orders.total_revenue` aliased `total_revenue`, exactly as before this change

#### Scenario: A filter and an order key read a time dimension's name
- **WHEN** a query measuring `count(orders.*)` has the time dimension `orders.ordered_at` at year aliased `order_year`, filters `order_year >= DATE '2024-01-01'` and orders by `order_year`
- **THEN** it returns the rows of the same query with the dimension `date_trunc('year', orders.ordered_at)` aliased `order_year` in place of the time dimension

#### Scenario: An unaliased time dimension's key reads its field
- **WHEN** a query measuring `count(orders.*)` has the time dimension `orders.ordered_at` at month and filters `orders.ordered_at >= DATE '2024-01-15'`
- **THEN** the filter compares each order's own `ordered_at`, so the January 2024 row counts only the orders from the 15th on

#### Scenario: A metric reads a dimension's and a time dimension's name
- **WHEN** a query has the dimension `orders.status` aliased `st` and the time dimension `orders.ordered_at` at month aliased `m`, and measures `count_distinct(st)` and `max(m)`
- **THEN** they equal `count_distinct(orders.status)` and `max(date_trunc('month', orders.ordered_at))` written out

#### Scenario: A computed dimension reads another dimension's name
- **WHEN** a query has the dimensions `upper(orders.status)` aliased `us` and `us || '-x'` aliased `us_x`
- **THEN** `us_x` equals `upper(orders.status) || '-x'` written out

#### Scenario: A computed dimension reading a metric name keeps the grain rule
- **WHEN** a query measures `sum(orders.amount)` aliased `tot` and has the dimension `tot * 2` aliased `d`
- **THEN** it fails with the same typed error as the dimension `sum(orders.amount) * 2`, which must declare `partition_by=`

#### Scenario: A derived result key is a name
- **WHEN** a query measures `sum(orders.amount)` unaliased and `orders.amount_sum * 2` aliased `twice`
- **THEN** `twice` is twice `orders.amount_sum` in every row

#### Scenario: A field reads before a derived key of the same spelling
- **WHEN** `orders` has a field `amount_sum`, and a query measuring `sum(orders.amount)` unaliased filters `orders.amount_sum > 0`
- **THEN** the filter reads the field `orders.amount_sum`

#### Scenario: A name two entries share is refused where read
- **WHEN** a query has two time dimensions over the expression `coalesce(orders.shipped_at, orders.ordered_at)`, at month and at year, and filters on their shared automatic name
- **THEN** it fails with `NameCollisionError` naming both time dimensions

#### Scenario: An alias two entries declare is refused though unread
- **WHEN** a query measures `sum(orders.amount)` aliased `x` and `count(orders.*)` aliased `x`, and nothing reads `x`
- **THEN** it fails with `DuplicateMetricNameError`

#### Scenario: An order key on a time dimension's key sorts by its bucket
- **WHEN** a query measuring `count(orders.*)` has the time dimension `orders.ordered_at` at month and orders by `orders.ordered_at` descending
- **THEN** its rows are the months in descending order, sorted by the month bucket

### Requirement: Pre-2.0 root-relative spellings convert when a population is named

In fresh input to a query or stage that names its population P, the following SHALL convert to the qualified spelling before anything else reads them, in every position:
- a bare name SHALL read what it read before 2.0, in this order: inside a metric, dimension or time-dimension entry, or the main time dimension, P's field, then P's metric, then a name of the same query other than the entry's own; in a filter or order, P's field, then a name of the same query, then P's metric; a name read from P becomes `P.<name>`, and a declared name, or a name that is none of these, stays bare; when P is a stage or a query-backed dataset, its output columns are its fields; a double-quoted name SHALL match only its exact spelling;
- a bare name that is the root-relative short form of an entry's derived result key — its key with `P.` removed (`amount_sum` for `sum(P.amount)`), or `count` for `count(P.*)`, also written `P.count` when P has no field or metric `count` — SHALL be read as a name of the same query and become that key (`P.amount_sum`, `P._count`); when the key it would become also names a metric of P, it SHALL instead fail with `NameCollisionError` naming the entry and that metric and suggesting an alias for the entry;
- `count(*)` becomes `count(P.*)`;
- a dotted reference whose first segment is not a dataset, a stage or the time spine (an edge of P, a list field of P) gets P prepended.

A dotted reference whose first segment names a dataset or a stage SHALL be read as qualified and SHALL NOT convert. Each distinct converted form SHALL emit exactly one `FutureWarning` and one structured `deprecated_input` warning per input document, naming the old spelling, its qualified twin and SLayer 3.0. A converted query SHALL behave, key its results, and be saved exactly as its qualified twin. A refinement and a cached result SHALL treat an entry and its converted twin as the same entry. A query that names no population SHALL NOT convert anything.

#### Scenario: Legacy bare names convert
- **WHEN** a query with `population: "orders"` selects the dimension `status` and measures `count(*)` and `sum(amount)`
- **THEN** it runs as the query selecting `orders.status` with `count(orders.*)` and `sum(orders.amount)`, with the same keys, and warns once for each of the three forms

#### Scenario: An edge-first path converts
- **WHEN** `orders` has a relationship named `buyer` to `customers` and a query with `population: "orders"` selects `buyer.region`
- **THEN** it runs as `orders.buyer.region`, with a `deprecated_input` warning

#### Scenario: A dataset-first path never converts
- **WHEN** a query with `population: "orders"` selects `customers.region`
- **THEN** it emits no deprecation warning and its key is `customers.region`

#### Scenario: A saved query stores the qualified twin
- **WHEN** a query with `population: "orders"` measuring `sum(amount)` is saved
- **THEN** the stored query measures `sum(orders.amount)`

#### Scenario: A refinement matches a converted entry
- **WHEN** a saved query with `population: "orders"` measuring `sum(orders.amount)` is refined by restating the metric `sum(amount)`
- **THEN** the restatement matches the saved entry: the response has one such column, with the same SQL and columns as the unrefined query, and one deprecation warning

#### Scenario: A metric reads the population metric a sibling alias shares
- **WHEN** `orders` has the metric `revenue` (`sum(amount)`) and a query with `population: "orders"` measures `count(*)` aliased `revenue` and `revenue * 10` aliased `r10`
- **THEN** it runs as `count(orders.*)` aliased `revenue` and `orders.revenue * 10` aliased `r10`, and `r10` is ten times the sum of `amount`

#### Scenario: A filter reads a population field before an alias of the same name
- **WHEN** a query with `population: "orders"` measures `sum(amount)` aliased `amount` and filters `amount > 15`
- **THEN** it runs as `sum(orders.amount)` aliased `amount` with the filter `orders.amount > 15`

#### Scenario: A filter reads an alias the population does not declare
- **WHEN** a query with `population: "orders"` has the dimension `status`, measures `count(*)` aliased `n` and filters `n > 1`
- **THEN** the filter stays `n > 1`, reading the metric, and the response has each `status` with more than one order

#### Scenario: A result-key short form converts
- **WHEN** a query with `population: "orders"` grouped by `orders.status` measures `sum(orders.amount)` and `count(orders.*)`, filters `amount_sum > 10` and orders by `count`
- **THEN** it runs as the filter `orders.amount_sum > 10` and the order key `orders._count`, with one `deprecated_input` warning for each of the two forms

#### Scenario: A qualified count short form converts
- **WHEN** a query with `population: "orders"` grouped by `orders.status` measures `count(orders.*)` and orders by `orders.count`
- **THEN** it runs as the order key `orders._count`, with one `deprecated_input` warning

#### Scenario: A short form spelling a population metric is refused
- **WHEN** `orders` has the metric `amount_sum` and a query with `population: "orders"` measuring `sum(orders.amount)` filters `amount_sum > 100`
- **THEN** it fails with `NameCollisionError` naming `sum(orders.amount)` and `orders.amount_sum`
