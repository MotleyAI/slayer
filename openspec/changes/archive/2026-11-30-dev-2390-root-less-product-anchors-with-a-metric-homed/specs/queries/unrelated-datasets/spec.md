## ADDED Requirements

### Requirement: Product-anchor metrics resolve the other groups' dimensions per mode

In a query omitting `population` whose dimension anchor is a product, an aggregation homed in one group SHALL resolve
the other groups' dimensions per `to_many_handling` exactly as an aggregation homed on an unrelated dataset resolves
the population's dimensions (Aggregates across a product hop resolve like unattributable aggregates): when the mode
is omitted or `associate`, every cell carries its value at the dimensions its home reaches, with the existing
`associated` warning; under `broadcast` the same values with the existing `broadcast` warning; under `error` the
query fails with the existing unattributable-dimension error naming the metric and those dimensions. A product
anchor SHALL be inferred in every mode, so the query SHALL never fail with a population-inference error for being a
product. A product-anchor query with no metrics SHALL return the anchor's cells in every mode.

The scenarios run over the seed of `queries/population` › Rows of an inferred query are the row supply.

#### Scenario: Associate mode broadcasts by association

- **WHEN** a query groups by `customers.region` and `tickets.priority` and measures `customers.customer_count`,
  omitting the mode and again under `to_many_handling: associate`
- **THEN** both return EAST 2, NORTH 1 and WEST 1 for each priority, with an `associated` warning naming
  `customers.customer_count` and `tickets.priority`

#### Scenario: Broadcast mode returns the same values

- **WHEN** the query, and one measuring `tickets.ticket_count` instead, set `to_many_handling: broadcast`
- **THEN** the first returns the same rows with a `broadcast` warning naming `customers.customer_count` and
  `tickets.priority`, and the second returns `high` 1 and `low` 2 for each region with a `broadcast` warning naming
  `tickets.ticket_count` and `customers.region`

#### Scenario: Error mode refuses with the unattributable-dimension error

- **WHEN** the two queries set `to_many_handling: error`
- **THEN** the first fails with the existing unattributable-dimension error naming `customers.customer_count` and
  `tickets.priority`, the second with the same error naming `tickets.ticket_count` and `customers.region`

#### Scenario: A product anchor with no metrics answers in every mode

- **WHEN** a query groups by `customers.region` and `tickets.priority` with no metrics under
  `to_many_handling: error`
- **THEN** it returns every region paired with every priority

## MODIFIED Requirements

### Requirement: Reading an unrelated dataset is announced

Every query stage in which an aggregation crosses a product hop SHALL carry one warning of kind `unrelated_dataset` per unrelated dataset, naming the dataset, the population, the measures homed on it and the stage location, surfaced both as a Python warning and on the response's warnings, whether or not the stage has dimensions. A stage omitting `population` with no dimensions SHALL instead carry one `unrelated_dataset` warning per metric home when its metric homes fall into two or more groups with no join path between them, naming each home and its metrics with the population `null`, and none otherwise. A stage omitting `population` whose dimension anchor is a product SHALL instead carry one `unrelated_dataset` warning per metric home, naming that home, the population it reports (`customers × tickets`) and the metrics homed there, whatever the order of its dimension groups. The `broadcast` and `associated` warnings SHALL fire independently of it, exactly as for any unattributable aggregate.

#### Scenario: Dimensionless query

- **WHEN** the grand-total ratio query runs
- **THEN** its warnings hold exactly one `unrelated_dataset` entry, naming `events`, `customers` and the measure `events_per_customer`, and no `broadcast` entry

#### Scenario: Grouped query

- **WHEN** the grouped query runs omitting the mode
- **THEN** its warnings hold one `unrelated_dataset` entry and one `associated` entry, and under `to_many_handling: broadcast` one `unrelated_dataset` entry and one `broadcast` entry

#### Scenario: Dimensionless inferred query over unrelated homes

- **WHEN** a query without `population` and without dimensions measures `count(customers.*)` and `count(events.id)`, and another measures `count(customers.*)` and `count_distinct(customers.city)`
- **THEN** the first carries one `unrelated_dataset` entry for `customers` and one for `events`, each with population `null`; the second carries none

#### Scenario: One entry per dataset and stage

- **WHEN** a stage measures `count(events.id)` and `sum(events.amount)`, and a second stage of the same list measures `count(events.id)`
- **THEN** each stage carries exactly one `unrelated_dataset` entry for `events`, listing its own measures

#### Scenario: A product anchor names each metric home

- **WHEN** over the seed of `queries/population` › Rows of an inferred query are the row supply a query without
  `population` groups by `customers.region` and `tickets.priority` and measures `customers.customer_count` and
  `tickets.ticket_count`, and another lists `tickets.priority` first
- **THEN** each carries exactly two `unrelated_dataset` entries: one naming `customers` and
  `customers.customer_count`, one naming `tickets` and `tickets.ticket_count`, each with the population that query
  reports (`customers × tickets`, `tickets × customers`)
