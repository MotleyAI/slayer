# models/aggregation-names Specification

## Purpose
Defines which names a custom model aggregation may take and how a name it shares with a library function resolves, so the functional call form `name(col)` has one meaning in each model.

## Requirements

### Requirement: Granularity names are reserved

A custom model aggregation SHALL be rejected at model validation when its name case-insensitively matches a `TimeGranularity` value, with an error naming the reserved granularity set — so the extraction calls `year(col)` … `second(col)` and the `date_trunc` units can never be shadowed by a like-named aggregation.

#### Scenario: aggregation named month rejected

- WHEN a model defines a custom aggregation named `month` (in any case)
- THEN model validation fails with an error naming the reserved time-granularity names

### Requirement: A model aggregation may take a library function name

A custom model aggregation SHALL be accepted when its name matches a Mode-B scalar or list function, or a function spelling the parser accepts (`strpos`, `date_trunc`, `json_extract`, …). Inside the model that defines it, a call whose value argument belongs to that model SHALL resolve to the aggregation in every spelling — functional (`reverse(amount)`) and method (`orders.reverse(amount)`), with or without arguments and parameters, in queries, stored measures, saved queries and memories — and SHALL keep resolving to the library function wherever the owning model does not define that name or the call has no owning model. A call is matched to the owning model's definitions exactly by case first, then by a unique case-insensitive match; several case-insensitive matches and no exact one SHALL be rejected as ambiguous, naming every candidate. A call that is not a valid library call and whose owning model does not define the name SHALL fail with the library function's own error.

#### Scenario: Stored custom aggregation named reverse answers

- **WHEN** a stored model `t` defines the aggregation `reverse` with formula `SUM({value})` and a query asks for `reverse(a)` and `t.reverse(a)`
- **THEN** the model loads and both measures return the sum of `a`

#### Scenario: Stored custom aggregation named like a list function answers

- **WHEN** a model stored by the previous release defines the aggregation `contains` with formula `SUM({value})` and a query asks for `contains(a)`
- **THEN** the model loads and the measure returns the sum of `a`

#### Scenario: Another model keeps the library function

- **WHEN** `orders` defines the aggregation `reverse` and a query on `orders` asks for the dimension `reverse(customers.name)` where `customers` does not define it
- **THEN** the dimension is the reversed customer name

#### Scenario: A literal argument keeps the library function

- **WHEN** a model defining the aggregation `reverse` is queried for `reverse('abc')`
- **THEN** the value is `'cba'`

#### Scenario: A parser spelling is shadowed by its own name

- **WHEN** a model defines the aggregation `strpos` and a query asks for `strpos(a)`
- **THEN** the measure is the custom aggregation, and the shadow warning names `strpos`

#### Scenario: Parameters that the library function would refuse

- **WHEN** a model defines the aggregation `left` with a parameter `n` and a query asks for `left(a, n=2)`
- **THEN** the measure is the custom aggregation with `n = 2`

#### Scenario: Case resolution

- **WHEN** a model defines the aggregation `reverse` and a query asks for `REVERSE(a)`
- **THEN** the measure is the custom aggregation

#### Scenario: Ambiguous case-insensitive match

- **WHEN** a model defines the aggregations `Reverse` and `REVERSE` and a query asks for `reverse(a)`
- **THEN** the query is rejected with an error naming `Reverse` and `REVERSE`

#### Scenario: An undefined name keeps the library error

- **WHEN** a model that does not define `left` is queried for `left(a, n=2)`
- **THEN** the query fails with the same error the library function gives for a keyword argument

#### Scenario: A stored colon call to a shadowing aggregation still answers

- **WHEN** a stored model `t` defines the aggregation `reverse` and a stored measure written before the colon removal is `a:reverse`
- **THEN** it loads as `reverse(a)` and returns the custom aggregation's value

### Requirement: Shadowing a library function is announced every time

Saving or loading a model that defines an aggregation shadowing a library function, and every query response in which a call resolved to such an aggregation instead of the library function, SHALL carry a structured warning naming the model, the aggregation and the shadowed function, both as a Python warning and on the response's warnings. This SHALL hold for executed, dry-run and EXPLAIN queries and for a response served from the result cache, over the Python API, REST and MCP. A formula-backed definition of a built-in aggregation SHALL NOT carry this warning.

#### Scenario: Warning on every response

- **WHEN** a model defining the aggregation `reverse` is saved, reloaded, and queried for `reverse(a)` twice with caching on
- **THEN** the save, the load and both responses carry the shadow warning naming the model, `reverse` and the library function

#### Scenario: Warning on dry run and over REST and MCP

- **WHEN** the same query runs as a dry run, through the REST API and through the MCP `query` tool
- **THEN** each response carries the shadow warning

#### Scenario: No warning without a shadowing call

- **WHEN** the same model is queried for `sum(a)`
- **THEN** the response carries no shadow warning

### Requirement: Transform and date-syntax names stay reserved

A custom model aggregation SHALL be rejected at model validation when its name is a transform that is not a built-in aggregation, or a date-part alias or `extract`.

#### Scenario: Aggregation named cumsum rejected

- **WHEN** a model defines a custom aggregation named `cumsum`
- **THEN** model validation fails with an error naming the reserved transform names

### Requirement: Built-in aggregation names resolve exactly

A call whose aggregation name is a built-in aggregation in any case SHALL resolve to the owning model's definition named exactly that built-in's lowercase name, when there is one, and otherwise to the built-in — in every spelling (functional, method), in queries, stored measures and saved queries. A model definition whose name differs from a built-in only by case SHALL NOT answer such a call, and SHALL NOT make it ambiguous; result keys SHALL keep the built-in's name. Case resolution of every other aggregation name is unchanged.

#### Scenario: A differently-cased built-in name is not an override
- **WHEN** model `t` defines the aggregation `Sum` with formula `SUM({value}) * 100` and a query asks for `sum(a)`, `SUM(a)`, `t.sum(a)` and `Sum(a)`
- **THEN** each measure is the built-in sum of `a` under the result key `t.a_sum`

#### Scenario: Stored measures and saved queries keep the built-in
- **WHEN** the same model has the stored measure `total` = `SUM(a)` and a saved query asks for `sum(a)`
- **THEN** both return the built-in sum of `a`

#### Scenario: An exact lowercase definition still overrides
- **WHEN** model `t` defines `sum` with formula `SUM({value}) * 100` and a query asks for `SUM(a)`
- **THEN** the measure is the model's `sum`

#### Scenario: Several case variants of a built-in
- **WHEN** model `t` defines `Sum` and `SUM` and a query asks for `sum(a)`
- **THEN** the measure is the built-in sum, with no ambiguity error

#### Scenario: Other names keep case resolution
- **WHEN** model `t` defines `upper` and `Total` and a query asks for `UPPER(a)` and `total(a)`
- **THEN** they resolve to `upper` and `Total`

### Requirement: agg is reserved for measure evaluation
The function name `agg` SHALL be reserved in every case, as Ossie reserves `AGG` for measure evaluation. A Mode-B call `agg(...)` in any spelling and position SHALL fail with a typed error stating that `AGG` is reserved for measure evaluation. A custom model aggregation named `agg` in any case SHALL be rejected when saved; one already stored SHALL be upgraded per `models/stored-upgrade`. A column or saved measure named `agg` SHALL remain legal and be referenced by name as before.

#### Scenario: A call is refused
- **WHEN** a query has the measure `AGG(amount)`
- **THEN** it fails with the typed error stating that `AGG` is reserved for measure evaluation

#### Scenario: A new aggregation is refused
- **WHEN** a model is saved with a custom aggregation named `Agg`
- **THEN** the save fails naming the reserved name `agg`

#### Scenario: A measure or column named agg is legal
- **WHEN** one model has a column `agg`, and another model has the saved measure `agg` with formula `sum(amount)`
- **THEN** both models save, and queries read the column `agg` and the measure `agg` by name

### Requirement: AGG is refused in a field expression
A dataset field's Mode-B `expression` that calls `AGG` in any case SHALL be refused when saved, with a typed error naming the field and stating that `AGG` is allowed only in metrics, as `AGG(dataset.metric)` in a model-scoped metric and `AGG(source.measure)` in a dataset-scoped metric — the rule Ossie documents already follow (`models/semantic-model-documents`). A field stored without that check SHALL fail every query that reads it with the same typed error; its `AGG` argument SHALL never be evaluated as a plain reference. Mode-A text — a field's `filter`, a dataset's `filters` and a definition's entry for a dialect — SHALL be unaffected, as Ossie's reservation covers only `OSSIE_SQL_2026` expressions.

#### Scenario: A field calling AGG is refused when saved
- **WHEN** a dataset is saved with the field `a` whose expression is `AGG(amount)`, and another with the field `b` whose expression is `agg(amount) + 1`
- **THEN** each save fails with the typed error naming the field and stating that `AGG` is allowed only in metrics

#### Scenario: A field saved without the check fails every query
- **WHEN** a dataset holding the field `a` with expression `AGG(amount)` is saved without validation and a query reads `orders.a`
- **THEN** the query fails with the same typed error, and no SQL reading `amount` for `a` is executed

#### Scenario: Mode-A text is not judged
- **WHEN** a dataset is saved with a field whose `filter` is `AGG(amount) > 1`
- **THEN** the save succeeds and the filter reaches the database as written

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
