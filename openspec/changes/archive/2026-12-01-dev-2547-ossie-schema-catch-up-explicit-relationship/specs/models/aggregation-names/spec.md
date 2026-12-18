## ADDED Requirements

### Requirement: metric is reserved for metric definition
The function name `metric` SHALL be reserved in every case, as Ossie reserves `METRIC` for metric definition. A Mode-B call `metric(...)` in any spelling and position SHALL fail with a typed error stating that `METRIC` is reserved for metric definition. A custom model aggregation named `metric` in any case SHALL be rejected when saved; one already stored SHALL be upgraded per `models/stored-upgrade`. A field, column, saved measure or metric named `metric` SHALL remain legal and be referenced by name. Mode-A text — a field's `filter`, a dataset's `filters` and a definition's entry for a dialect — SHALL be unaffected, as Ossie's reservation covers only `OSSIE_SQL_2026` expressions.

#### Scenario: A call is refused
- **WHEN** a query has the measure `METRIC(SUM(amount))`, and a dataset is saved with a metric whose expression is `metric(sum(amount))`
- **THEN** each fails with the typed error stating that `METRIC` is reserved for metric definition

#### Scenario: A new aggregation is refused
- **WHEN** a model is saved with a custom aggregation named `Metric`
- **THEN** the save fails naming the reserved name `metric`

#### Scenario: A field or measure named metric is legal
- **WHEN** one model has a column `metric`, and another model has the saved measure `metric` with formula `sum(amount)`
- **THEN** both models save, and queries read the column `metric` and the measure `metric` by name

#### Scenario: A dialect entry is not judged
- **WHEN** a field's only definition is the datasource-dialect entry `METRIC(amount)`
- **THEN** the save succeeds and the text reaches the database as written
