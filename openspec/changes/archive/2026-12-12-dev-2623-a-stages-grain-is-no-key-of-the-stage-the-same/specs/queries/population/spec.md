## MODIFIED Requirements

### Requirement: Inference fails closed

A query omitting `population` SHALL raise a typed population-inference error — with a stable
message prefix and the reason, candidates, and datasources in its payload — when it needs an
undefined dimension anchor: several closest viable candidates (the tie reason, naming each), members
linked by more than one join path (the ambiguous-linkage reason, listing the paths and advising to
spell a member along the intended route), or a determination item's join path is
ambiguous from every otherwise-viable candidate. A query needs its dimension anchor
when it has no metrics, when a metric has no full-grain aggregate operand, or when it lists raw
rows. A query whose every metric has a full-grain operand SHALL execute whatever its dimension
anchor, reporting `population` as `null` when that anchor is undefined. Datasource scoping finding
zero or several candidate datasources SHALL fail closed (named). A query with metrics and no
dimensions SHALL NOT raise an error for lack of determination items: its rows are the unit. A
query whose only dimensions are on the spine SHALL NOT raise the nothing-to-infer error: its P is
the one-row unit. A stage query omitting `population` whose dimensions, filters or metrics are anchored at sibling
stage names, or reach a sibling stage by a hop (`queries/references` › A query reference is anchored at its first
segment), SHALL be inferred as any root-less query is, each such sibling standing in as the dataset its schema
defines (`queries/multi-stage` › A stage is read as the dataset its schema defines): its output columns, its grain
as a key, its inherited stage edges, and the relationships the query's `extensions` give it; a sibling read outside
the dimensions SHALL NOT anchor the rows (› A sibling stage read outside the dimensions never anchors the rows). A
stored query-backed model SHALL stand in the same way: its stored fields, its saved relationships, and the edges its
final stage inherits. A sibling stage at which no item of the query anchors SHALL NOT be a candidate. A stored stage
that omits `population` SHALL be inferred by the same rule whenever it runs, and SHALL fail closed the same way.

#### Scenario: Tie names the candidates

- **WHEN** two viable candidates are each closest — neither determines the other, or each
  determines the other — and the query has no metrics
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

- **WHEN** a query list holds stages `carriers` (distinct carrier codes), `names` (code and name) and `operated`
  (flight id and carrier code), and a final query omitting `population` with dimension `names.v`, metric
  `count(operated.r0)` and extension relationships `carriers → names` and `operated → carriers`, both declared to-one
- **THEN** it returns the rows the same query over the datasets returns (`American 4`, `Delta 2`, no row for the
  carrier with no flight), and reports the inferred population by the stage's name

#### Scenario: A time dimension or a partition key on a sibling is a dimension

- **WHEN** a stage omitting `population` has a time dimension on a sibling stage's column, or a computed
  dimension `sum(orders.amount, partition_by=[isl.code])` whose partition key reads the sibling `isl`
- **THEN** each is inferred with the sibling standing in as a dataset, returning the rows, population and warnings
  the same query over a stored dataset holding the sibling's rows returns

#### Scenario: A hop into a sibling stage without a population

- **WHEN** a stage in a multi-stage query omits `population` and a dimension, time dimension or partition key reaches
  the sibling stage `sx` by the hop `a.sx`
- **THEN** it is inferred over `a`, with the outcome the same stage with `population: a` has

#### Scenario: An undefined anchor a query does not need

- **WHEN** a query without `population` has dimensions with several closest candidates, and only
  metrics whose homes determine every dimension
- **THEN** it executes, its rows are the metrics' cells, and it reports `population` `null`

#### Scenario: A stored unpinned stage with a tie fails closed when run

- **WHEN** a stored query-backed model whose stage omits `population` without
  `population_inferred` groups by `x.v` and `y.w`, which `a` and `b` each determine while neither
  determines the other, runs by name
- **THEN** it fails with the population-inference tie error naming `a` and `b`; with the stage
  naming `population: "a"` it runs

#### Scenario: A sibling grouped by an edge's key ties with its target

- **WHEN** a stage `s1` groups `orders` by `customer_id` only, and a query without `population` reads `s1.customer_id` and `customers.region`
- **THEN** it is refused with the tie error naming `s1` and `customers`, since the edge `s1` inherits to `customers` is one-to-one; with `population: "s1"` it runs
