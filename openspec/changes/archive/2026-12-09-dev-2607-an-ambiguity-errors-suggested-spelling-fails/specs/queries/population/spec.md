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
the one-row unit. A stage query omitting `population` whose dimensions, filters or metrics are anchored at sibling
stage names, or reach a sibling stage by a hop (`queries/references` › A query reference is anchored at its first
segment), SHALL fail closed with a diagnostic naming the sibling.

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

- **WHEN** a stage in a multi-stage query omits `population` and its dimensions, filters or metrics
  are anchored at a sibling stage's name
- **THEN** the error tells the author to name that sibling as the stage's
  `population`

#### Scenario: A hop into a sibling stage without a population

- **WHEN** a stage in a multi-stage query omits `population` and a dimension, filter or metric reaches the sibling
  stage `sx` by the hop `a.sx`
- **THEN** it fails closed with the sibling-stage diagnostic naming `sx` and asking for an explicit `population`

#### Scenario: An undefined anchor a query does not need

- **WHEN** a query without `population` has dimensions whose minimal candidates tie, and only
  metrics whose homes determine every dimension
- **THEN** it executes, its rows are the metrics' cells, and it reports `population` `null`
