## MODIFIED Requirements

### Requirement: Inference fails closed

A query omitting `population` SHALL raise a typed population-inference error — with a stable
message prefix and the reason, candidates, and datasources in its payload — when it needs an
undefined dimension anchor: several viable candidates tie at the minimum (named), members linked by
more than one join path (the ambiguous-linkage reason, listing the paths and advising to spell a
member along the intended route), or a determination item's join path is
ambiguous from every otherwise-viable candidate. A query needs its dimension anchor
when it has no metrics, when a metric has no full-grain aggregate operand, or when it lists raw
rows. A query whose every metric has a full-grain operand SHALL execute whatever its dimension
anchor, reporting `population` as `null` when that anchor is undefined. Datasource scoping finding
zero or several candidate datasources SHALL fail closed (named). A query with metrics and no
dimensions SHALL NOT raise an error for lack of determination items: its rows are the unit. A
query whose only dimensions are on the spine SHALL NOT raise the nothing-to-infer error: its P is
the one-row unit. A stage query omitting `population` with a determination item anchored at a sibling
stage's name SHALL fail closed with the sibling-stage reason, naming that dimension and the sibling. A
sibling stage read anywhere else SHALL NOT raise it (› A sibling stage read outside the dimensions never
anchors the rows).

#### Scenario: Tie names the candidates

- **WHEN** two viable candidates tie at the minimal total routed hops and the query has no
  metrics
- **THEN** the error names both and asks for an explicit `population`

#### Scenario: An ambiguous linkage lists its paths

- **WHEN** over the store variant of the linkage seed a query without `population` groups by
  `orders.id` and `supplies.id`
- **THEN** the error's reason is the ambiguous linkage, it lists both paths, and it advises spelling a
  member along the intended route

#### Scenario: Nothing to infer from

- **WHEN** a query without `population` has only measures (no dimensions)
- **THEN** no error is raised and the result is exactly one row

#### Scenario: Spine-only query has the unit as P

- **WHEN** a query without `population` has only a spine time dimension with a
  `date_range` and measures
- **THEN** no inference error is raised and the population is `time_spine`

#### Scenario: Sibling-anchored stage refs

- **WHEN** a stage in a multi-stage query omits `population` and one of its dimensions is anchored at
  a sibling stage's name
- **THEN** the error's reason is the sibling stage, it names that dimension and the sibling, and it
  tells the author to name that sibling as the stage's `population`

#### Scenario: A time dimension or a partition key on a sibling is a dimension

- **WHEN** a stage omitting `population` has a time dimension on a sibling stage's column, or a computed
  dimension `sum(orders.amount, partition_by=[isl.code])` whose partition key reads the sibling `isl`
- **THEN** each is refused with the sibling-stage reason, naming that dimension and the sibling

#### Scenario: An undefined anchor a query does not need

- **WHEN** a query without `population` has dimensions whose minimal candidates tie, and only
  metrics whose homes determine every dimension
- **THEN** it executes, its rows are the metrics' cells, and it reports `population` `null`

### Requirement: Datasource scoping for root-less queries

For a query omitting `population`, the candidate datasources SHALL be those
containing every referenced anchor name that matches a saved model — the anchors of its
dimensions, field-typed filters and metrics, a saved metric counted by the datasets its
definition reads; an explicit execution-level datasource argument SHALL pin scoping to that
datasource before anchor voting. A filter reference that resolves to a saved measure —
including one reached through a named join — SHALL NOT contribute an anchor through the filter
to datasource scoping. A reference anchored at a sibling stage SHALL scope by the datasets that
sibling reads, never by a stored dataset sharing the sibling's name. Exactly one candidate datasource
SHALL remain, else inference fails closed naming them.

#### Scenario: Anchor intersection resolves the datasource

- **WHEN** the referenced model names all exist together in exactly one datasource
- **THEN** inference proceeds within that datasource

#### Scenario: Ambiguous datasources fail closed

- **WHEN** two datasources both contain every referenced model name and no
  datasource argument is given
- **THEN** the error names both datasources

#### Scenario: Saved-measure filter does not steer datasource scoping

- **WHEN** a rootless query's only reference to a foreign model is a filter that
  resolves to a saved measure reached via a named join
- **THEN** that reference contributes no anchor and datasource scoping is the same
  as without the filter

#### Scenario: Saved-measure name colliding with a sibling stage

- **WHEN** a stage query omitting `population` has a filter resolving to a saved
  measure whose model name equals a sibling stage's name, and its dimensions are
  anchored elsewhere
- **THEN** the sibling-stage diagnostic is not raised; inference proceeds from the
  dimensions' anchors

#### Scenario: A stage naming only siblings takes their datasource

- **WHEN** several datasources exist, sibling stage `s` names `population: customers`, a dataset of
  exactly one of them, and a stage omitting `population` has no dimensions and the one metric
  `count(s.*)`, with no datasource argument
- **THEN** it runs in that datasource and returns one row

#### Scenario: A measures-only query scopes by its metrics

- **WHEN** a query without `population` and without dimensions measures `orders.total_revenue`,
  and `orders` exists in exactly one datasource
- **THEN** it runs in that datasource

#### Scenario: Metric homes in two datasources fail closed

- **WHEN** a query without `population` measures `orders.total_revenue` and `count(events.*)`,
  and no datasource holds both `orders` and `events`
- **THEN** it fails closed naming the datasources involved

## ADDED Requirements

### Requirement: A sibling stage read outside the dimensions never anchors the rows

A stage omitting `population` SHALL read a sibling stage in a filter, a metric, an aggregate inside a
computed dimension, or an order entry without the sibling-stage refusal. Its rows SHALL be its row supply
(› Rows of an inferred query are the row supply), the sibling supplying, restricting and warning exactly as
a stored dataset with the same rows and relationships would: unrelated, its aggregate extends to the
dimension anchor's cells with the `unrelated_dataset` warning; reaching the dimensions over its inherited
edges, it supplies the cells its rows reach. With no dimensions the result SHALL be exactly one row
whatever the metrics read, and the rows and values SHALL NOT depend on the order the metrics are written
in. A first segment naming a sibling stage SHALL read the stage even when a stored dataset shares its
name. This SHALL hold alike for the final stage and a non-final one, for a spine query, in raw-row mode,
and for a saved query-backed dataset run by name, which SHALL return the rows of the same list run
directly.

Scenario stages, over the row-supply seed (› Rows of an inferred query are the row supply), executed on
SQLite and DuckDB. `isl` has `population: tickets` and the one dimension `upper(tickets.ticket_id)` aliased
`code`: its rows are T1, T2 and T3, and no relationship reaches it. `big` has `population: orders` and the
dimensions `orders.customer_id` and `orders.amount` aliased `amount`: it inherits `orders`' edge to
`customers`. The reading stage names no `population`.

#### Scenario: A filter on an unrelated sibling

- **WHEN** the reading stage groups by `customers.region` and measures `orders.total_revenue`, with the
  filter `isl.code = 'T1'`, and again with `isl.code = 'none'`
- **THEN** the first returns EAST 350 and WEST 300 with a `semi_join_pushed` warning and reports
  `population` `customers`; the second returns no rows

#### Scenario: A filter on a related sibling restricts by association

- **WHEN** the reading stage groups by `customers.region` and measures `returns.total_returns`, with the
  filter `big.amount > 100`
- **THEN** the only row is EAST 25: the returns of customers with such a `big` row

#### Scenario: A filter on a sibling with no metrics

- **WHEN** the reading stage groups by `customers.region` with no metrics and the filter `isl.code = 'T1'`,
  once grouped and once with `distinct_dimension_values: false`
- **THEN** the first returns EAST, WEST and NORTH; the second one row per customer, EAST twice

#### Scenario: A metric on an unrelated sibling supplies the anchor's cells

- **WHEN** the reading stage groups by `customers.region` and measures `orders.total_revenue` and
  `max(isl.code)`, and again `max(isl.code)` alone
- **THEN** the first returns EAST (350, T3), WEST (300, T3) and NORTH (NULL, T3); the second EAST, WEST
  and NORTH, each T3; both with an `unrelated_dataset` warning naming the sibling's metric

#### Scenario: A metric on a related sibling supplies the cells its rows reach

- **WHEN** the reading stage groups by `customers.region` and measures `returns.total_returns` and
  `max(big.amount)`
- **THEN** the rows are EAST (25, 200), WEST (NULL, 300) and NORTH (10, NULL), with `row_sources` `big`
  and `returns` and no `unrelated_dataset` warning

#### Scenario: No dimensions returns one row in any metric order

- **WHEN** the reading stage has no dimensions and measures, in turn, `max(isl.code)` alone;
  `max(isl.code)` then `orders.total_revenue`; `orders.total_revenue` then `max(isl.code)`; and
  `orders.total_revenue` with the filter `isl.code = 'T1'`
- **THEN** each returns exactly one row with `row_sources` `["unit"]` and `population` `null`: T3;
  (T3, 650); (650, T3); 650

#### Scenario: An aggregate over a sibling in a filter, an order entry or a computed dimension

- **WHEN** the reading stage groups by `customers.region` and measures `orders.total_revenue`, in turn with
  the filter `max(isl.code) > 'T0'`, with an order entry on `max(isl.code)`, and with the computed
  dimension `case when max(isl.code, partition_by=[customers.region]) > 'T0' then 'y' else 'n' end`
- **THEN** every result's regions are EAST and WEST: the sibling adds no row

#### Scenario: A sibling named like a stored dataset is read as the stage

- **WHEN** a sibling named `returns` has `population: tickets` and the dimension `upper(tickets.ticket_id)`
  aliased `code`, and the reading stage groups by `customers.region` and measures `orders.total_revenue`
  and `count(returns.*)`; and again measures `orders.total_revenue` with the filter `returns.amount > 1`
- **THEN** the first returns EAST (350, 3), WEST (300, 3) and NORTH (NULL, 3); the second is refused as an
  unknown reference of stage `returns`, never with a population-inference error

#### Scenario: A non-final stage reads a sibling

- **WHEN** a non-final stage `mid` names no `population`, groups by `customers.region` and measures
  `orders.total_revenue` aliased `rev` and `max(isl.code)`, and the final stage over `mid` measures
  `sum(mid.rev)` and `count(mid.*)`
- **THEN** the result is one row (650, 3)

#### Scenario: A spine stage reads a sibling

- **WHEN** the reading stage buckets `time_spine.timestamp` over a `date_range` and measures
  `orders.total_revenue`, once with the filter `isl.code = 'T1'` and once with the second metric
  `max(isl.code)`
- **THEN** neither is refused, each returns one row per bucket of the range, and each bucket's revenue
  equals that of the same stage without the sibling

#### Scenario: A saved list reads a sibling as the direct run does

- **WHEN** the lists of "No dimensions returns one row in any metric order" and of "A metric on an
  unrelated sibling supplies the anchor's cells" are each saved as a query-backed dataset and run by name
- **THEN** each save succeeds and each run returns the rows of the same list run directly

#### Scenario: The demo's island

- **WHEN** over the demo, stage `island` has `population: supplies` and the dimensions
  `upper(supplies.sku)` aliased `code` and `supplies.cost` aliased `cost`, and the final stage names no
  `population`, groups by `stores.name` and measures `count(orders.*)`, in turn with nothing else, with the
  filter `island.cost > 1`, with the second metric `max(island.cost)`, with that second metric and no
  dimensions, and with an order entry on `max(island.cost)`
- **THEN** none is refused; the first, second and fifth return the stores with orders, each with the count
  of the same query naming `population: orders`; the third returns every store, `max(island.cost)`
  repeated on each, with an `unrelated_dataset` warning; the fourth returns one row
