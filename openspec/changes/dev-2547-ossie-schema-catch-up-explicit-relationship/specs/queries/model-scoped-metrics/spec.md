## MODIFIED Requirements

### Requirement: Model-scoped metric names and definitions are checked at save
Saving a model-scoped metric through SLayer SHALL be refused, with a typed error naming the metric, when its name collides with a reserved word, a library function name or a dataset name of the datasource, or when its definition is circular through other model-scoped metrics. The reserved function names `agg` and `metric` are not library function names: a model-scoped metric SHALL be allowed either name, as Ossie allows a metric to be named `agg` or `metric`.

#### Scenario: A circular definition is refused
- **WHEN** model-scoped metrics `a` (`b + 1`) and `b` (`a + 1`) are saved together
- **THEN** the save fails with a typed error naming the cycle

#### Scenario: A name equal to a library function is refused
- **WHEN** a model-scoped metric named `sum` is saved
- **THEN** the save fails with a typed error naming `sum`

#### Scenario: A reserved function name is a legal metric name
- **WHEN** model-scoped metrics named `agg` and `metric`, each with expression `SUM(orders.amount)`, are saved
- **THEN** both save, and a query naming `agg` and `metric` returns each one's value
