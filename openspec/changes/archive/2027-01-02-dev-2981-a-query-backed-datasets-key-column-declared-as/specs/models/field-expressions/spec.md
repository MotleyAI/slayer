## MODIFIED Requirements

### Requirement: A query-backed dataset declares derived fields

A query-backed dataset MAY declare fields that carry an expression. Its source columns SHALL be its final stage's
output columns: in such a field's `expression` and `filter` a bare name SHALL read an output column,
`<dataset>.<field>` the dataset's own field and `<hop>.<field>` a field across a relationship (› Inside a row
definition a bare name is a source column and a path is a field). Every other rule of a field SHALL apply
unchanged: it is row-level, its paths keep their arity rules, a cycle is refused, a dialect entry runs first on its
dialect, it is typed, it is checked when saved, and one that cannot be resolved fails only its readers. An output
column SHALL stay a field of the dataset without being declared, and SHALL be generated each time the dataset is
saved. A declared field MAY take an output column's name; the bare name SHALL still read the output column. A
stored field with an expression SHALL be a declaration and SHALL be kept as written, save one whose expression is
its own output column (› A query-backed dataset annotates an output column under its name); a supplied field with
no expression that annotates nothing SHALL be refused. A declared field SHALL be readable wherever a field is: as a
dimension, in a filter, in an order, as a metric's argument, in a saved metric, in a dataset filter, through a
relationship, in SLayer SQL, and SHALL be shown by `inspect`, search, the SQL catalog and GraphQL with its
definition.

Scenarios use the composite shop (`models/composite-datasets`) and `qb`, the query-backed dataset
`{population: orders, dimensions: [orders.customer_id], metrics: [sum(orders.amount)]}`, whose rows are `(1, 150)`,
`(2, 70)` and `(NULL, 5)`.

#### Scenario: An expression over an output column
- **WHEN** `qb` declares `double` = `amount_sum * 2` and is queried for `qb.customer_id` and `qb.double`
- **THEN** it returns `(1, 300)`, `(2, 140)`, `(NULL, 10)`

#### Scenario: In a filter and an order
- **WHEN** that query is filtered `qb.double > 200`, and again ordered by `qb.double` descending with no filter
- **THEN** the first returns `(1, 300)` and the second lists 300, 140, 10

#### Scenario: Across a relationship
- **WHEN** `qb` relates to `customers` on `customer_id` and declares `tier` = `customers.tier`, and is queried for
  `qb.customer_id` and `qb.tier`
- **THEN** it returns `(1, gold)`, `(2, silver)`, `(NULL, NULL)`

#### Scenario: Read through a relationship
- **WHEN** `customers` relates to `qb` on `id` → `customer_id` and a query with population `customers` selects
  `customers.id` and `qb.double`
- **THEN** it returns `(1, 300)`, `(2, 140)`, `(3, NULL)`

#### Scenario: Its own field by path
- **WHEN** `qb` also declares `quad` = `qb.double * 2`
- **THEN** `qb.quad` returns 600, 280 and 20

#### Scenario: A name of an output column
- **WHEN** `qb` declares `amount_sum` = `amount_sum * 2`
- **THEN** `qb.amount_sum` returns 300, 140 and 10

#### Scenario: In a metric
- **WHEN** `qb` declares `double` and the metric `doubled` = `sum(double)`
- **THEN** `qb.doubled` returns 450

#### Scenario: In SLayer SQL
- **WHEN** `SELECT customer_id, double FROM qb ORDER BY customer_id` is run
- **THEN** it returns the rows of the first scenario

#### Scenario: A bare name that is no output column
- **WHEN** `qb` is saved declaring `x` = `missing * 2`
- **THEN** the save is refused naming `x` and `missing`

#### Scenario: A field with no expression
- **WHEN** `qb` is saved with the field `{name: x}`
- **THEN** the save is refused, saying a query-backed dataset's output columns are generated

#### Scenario: Not row-level
- **WHEN** `qb` is saved declaring `total` = `sum(amount_sum)`
- **THEN** the save is refused with the error a table dataset's field gets

#### Scenario: A fanning path
- **WHEN** `qb` relates one-to-many to `orders` and declares `last` = `orders.amount`
- **THEN** the save is refused with the fanning-hop error naming `last`

#### Scenario: An output column a field reads goes away
- **WHEN** `qb`'s query is edited to drop `amount_sum` while `double` stays declared
- **THEN** the save is refused naming `double` and `amount_sum`

#### Scenario: Saved again
- **WHEN** `qb`, stored with `double`, is loaded and saved unchanged, and its query is then edited to add a dimension
- **THEN** `double` is stored as written each time, and the stored output columns follow the query

#### Scenario: Shown with its definition
- **WHEN** `qb` with `double` is inspected, searched for `double`, and listed by the SQL catalog and GraphQL
- **THEN** each shows `double` among `qb`'s fields, and `inspect` shows its expression

## ADDED Requirements

### Requirement: A query-backed dataset annotates an output column under its name

A field of a query-backed dataset whose `expression` is its own output column, and that carries no `filter`, SHALL be
an **annotation** of that column, not a derived field. The expression SHALL be the field's own column when it is the
field's name as written, or the spelling `models/stored-format` › "A column field is stored in Ossie's spelling" gives
that column on the datasource, as a plain string or as `{sql: ...}` with no dialect entry. Any other expression, a
spelling of the name in another case or other quotes included, and any field with a `filter`, SHALL be a derived
field.

An annotated column SHALL be the output column in every respect: its place among the dataset's fields in the order
its backing query gives, its type, time role, granularity, time zone, label, description, format and `hidden` as the
dataset generates them, and each key it is part of (`models/save-validation` › A query-backed dataset's keys come
from its backing query). It SHALL also carry what its author wrote. An annotation MAY set `meta`, `ai_context`,
`group_labels`, `default_aggregation`, `default_time_granularity`, `allowed_aggregations`, `not_null` and
`nonportable_extensions`. A save SHALL refuse an annotation that sets `datatype`, `element_type`, `dimension`,
`granularity`, `time_zone`, `label`, `description`, `format` or `hidden`, naming the field and the attribute, and one
that names no output column, naming the field. A value SLayer itself records on a field (its database type, its
profile) SHALL neither make a field an annotation nor be refused.

A field with no `expression` and no `filter` that sets one of the attributes an annotation may set SHALL be read as
the same annotation. Every save SHALL keep a stored dataset's annotations: a save of the loaded dataset's own
fields, an edit, an edit that replaces the backing query, and the reading of a composite over it. An annotation
SHALL be shown by `inspect`, search, the SQL catalog and GraphQL as the column, with what it carries.

Scenarios use `cells(month DATE, region, target)` with primary key `[month, region]`, holding
`(2026-01-01, north, 10)`, `(2026-01-01, south, 20)` and `(2026-02-01, north, 30)`; its field `month` has the
description `the month`. `q` is the dataset backed by
`SELECT c.month AS month, c.region AS region, c.target AS target FROM cells c`.

#### Scenario: An own-name declaration annotates the column
- **WHEN** `q` declares `month` = `month` with `meta: {provenance: copied}` and is saved and loaded
- **THEN** its fields are `month`, `region`, `target` in that order, and `month` has no expression, type `Date`, the
  description `the month` and that `meta`

#### Scenario: The annotated column is read as the column
- **WHEN** that `q` is queried for its fields, read through a relationship from `cells`, and read by
  `SELECT month, target FROM q`
- **THEN** each returns the rows `cells` holds, with `month` a date; and `q` queried for `q.month` and
  `sum(q.target)` returns `(2026-01-01, 30)` and `(2026-02-01, 30)`

#### Scenario: A field with no expression that carries meta
- **WHEN** `q` is saved with the field `{name: target, meta: {provenance: copied}}`
- **THEN** it is stored as the scenario above stores an own-name declaration of `target`

#### Scenario: An edit keeps the annotation
- **WHEN** `q`, stored with that `month`, has its description edited, and then another field declared
- **THEN** `month` carries its `meta` after each save

#### Scenario: An edit changes the annotation
- **WHEN** `q`, stored with that `month`, is edited with the field `{name: month, meta: {provenance: derived}}`
- **THEN** `month` carries `meta: {provenance: derived}` and stays the column

#### Scenario: A replaced backing query keeps the annotation
- **WHEN** `q`'s backing query is replaced by one that also selects `c.target * 2 AS double`
- **THEN** `month` carries its `meta`, and `double` is an output column

#### Scenario: A backing query that drops an annotated column
- **WHEN** `q`'s backing query is replaced by `SELECT c.region AS region, c.target AS target FROM cells c`
- **THEN** the save is refused naming `month`

#### Scenario: An annotation that sets a generated attribute
- **WHEN** `q` is saved declaring `month` = `month` with `description: first day`, and again with `hidden: true`
- **THEN** each save is refused, naming `month` and the attribute

#### Scenario: Another spelling of the name is a derived field
- **WHEN** `q` on DuckDB declares `month` = `"Month"` with that `meta`, and again `month` = `MONTH`
- **THEN** each is stored with its expression as written, as a derived field

#### Scenario: An own-name declaration with a filter is a derived field
- **WHEN** `q` declares `target` = `target` with `filter: target > 10` and is saved, loaded and edited
- **THEN** `q.target` returns NULL, 20 and 30 after each save

#### Scenario: A composite over an annotated dataset
- **WHEN** a composite with base `q`, whose `month` and `region` are annotated, is saved and queried for `month` and
  `target`
- **THEN** it saves, and returns the rows `cells` holds

#### Scenario: Shown as the column
- **WHEN** `q` with that `month` is inspected and listed by the SQL catalog and GraphQL
- **THEN** each shows `month` as a date column with no expression, and `inspect` shows its `meta`
