## ADDED Requirements

### Requirement: A field's portable expression binds variables

A `{var}` placeholder in a field's portable `expression` or `filter` SHALL be bound as a literal value, by the
rules of › Mode-A surfaces bind variables as literals, on every dataset: table-backed, query-backed and composite.
Its value SHALL come from the query's variable layers, a stage's variables included, then from the declaring
dataset's own defaults; another dataset's defaults SHALL NOT reach it. Each reading context SHALL bind the field
under its own layers, so two stages of one statement MAY read it with different values. A placeholder with no value
SHALL fail with the undefined-variable error naming the variable when, and only when, the query reads that field,
directly or through a definition that reads it. A save SHALL accept such a field with or without a default: ›
Saving a query-backed model requires every variable covers the placeholders a model's stages read, and a declared
field is read only by a query. Model variable inspection SHALL report a field's placeholders as required unless the
dataset defaults them.

Scenarios use the composite shop, where `sum(orders.amount)` is 225.

#### Scenario: A default and an override
- **WHEN** `orders` declares `scaled` = `amount * {k}` with `query_variables: {k: 2}`, and `sum(orders.scaled)` is
  queried with no variables, and with `variables: {k: 3}`
- **THEN** they return 450 and 675

#### Scenario: No value
- **WHEN** `orders` declares `scaled` with no default and is saved, then queried with no `k` for `sum(orders.scaled)`,
  and for `sum(orders.amount)`
- **THEN** the save succeeds, the first query fails with the undefined-variable error naming `k`, and the second
  returns 225

#### Scenario: A stage supplies the value
- **WHEN** `orders` defaults `k` to 2, a named stage reads `sum(orders.scaled)` with `variables: {k: 3}` and a sibling
  stage reads it with none
- **THEN** the stages hold 675 and 450

#### Scenario: Through a relationship and a second definition
- **WHEN** `orders` declares `scaled_plus` = `orders.scaled + 1`, and a query with population `returns` reads a field
  of `customers` defined as `id * {m}` with `customers` defaulting `m` to 10
- **THEN** `sum(orders.scaled_plus)` returns 454, and the `customers` field returns 10 and 30 for the two returns

#### Scenario: A query-backed dataset's declared field
- **WHEN** `qb` (`models/field-expressions`) declares `scaled` = `amount_sum * {k}` with `query_variables: {k: 2}`
  and `sum(qb.scaled)` is queried with no variables, and with `variables: {k: 3}`
- **THEN** they return 450 and 675

#### Scenario: Another dataset's default
- **WHEN** `orders` and `returns` each declare `scaled` = `amount * {k}`, defaulting `k` to 2 and to 10, and one query
  selects `sum(orders.scaled)` and `sum(returns.scaled)`
- **THEN** it returns 450 and 400

#### Scenario: Inspection lists a field's variables
- **WHEN** `orders` declares `scaled` with no default
- **THEN** model variable inspection reports `k` as required
