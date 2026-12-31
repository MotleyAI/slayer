## ADDED Requirements

### Requirement: A query-backed dataset declares derived fields

A query-backed dataset MAY declare fields that carry an expression. Its source columns SHALL be its final stage's
output columns: in such a field's `expression` and `filter` a bare name SHALL read an output column,
`<dataset>.<field>` the dataset's own field and `<hop>.<field>` a field across a relationship (› Inside a row
definition a bare name is a source column and a path is a field). Every other rule of a field SHALL apply
unchanged: it is row-level, its paths keep their arity rules, a cycle is refused, a dialect entry runs first on its
dialect, it is typed, it is checked when saved, and one that cannot be resolved fails only its readers. An output
column SHALL stay a field of the dataset without being declared, and SHALL be generated each time the dataset is
saved. A declared field MAY take an output column's name; the bare name SHALL still read the output column. A
stored field with an expression SHALL be a declaration and SHALL be kept as written; a supplied field with no
expression SHALL be refused. A declared field SHALL be readable wherever a field is: as a dimension, in a filter, in
an order, as a metric's argument, in a saved metric, in a dataset filter, through a relationship, in SLayer SQL, and
SHALL be shown by `inspect`, search, the SQL catalog and GraphQL with its definition.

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
