# queries/column-metadata Specification

## Purpose
Defines the label and description each result column of a query carries — in the response's `attributes` and in the
schema a stage exposes to a query-backed model or a later stage — and how a declared datatype that coerces a value
makes that column a value of its own.

## Requirements

### Requirement: A metric column's label
A metric column's label SHALL be, in order: its query entry's `label`; else the `label` of the saved metric the entry
references (bare or dotted); else, when the column is an aggregate whose source is a field (of the population or of a
joined dataset) and whose aggregation returns one of that field's own values — `min`, `max`, `first`, `last` or
`percentile_disc`, with or without `FILTER (WHERE …)`, `partition_by=` or `window=` — that field's label; else none.
Any other aggregation, a custom aggregation, arithmetic, a transform, and an aggregate whose source is a metric or an
expression SHALL inherit no label.

#### Scenario: A saved metric's label
- **WHEN** `orders` has the field `id` labelled "Order ID" and the saved metric `order_count = count(id)` labelled "Orders", and a query selects `orders.order_count`
- **THEN** `attributes.metrics["orders.order_count"].label` is "Orders"

#### Scenario: A query label beats the saved label
- **WHEN** a query selects `{"metric": "orders.order_count", "label": "Order volume"}`
- **THEN** the column's label is "Order volume"

#### Scenario: A count or sum inherits nothing
- **WHEN** a query selects `count(orders.id)`, `count_distinct(orders.id)`, `sum(orders.amount)`, `avg(orders.amount)` and the unlabelled saved metric `orders.unlabelled_revenue = sum(amount)`, where `id` and `amount` are labelled
- **THEN** none of these columns carries a label

#### Scenario: An observed value inherits the field's label
- **WHEN** a query selects `max(orders.amount)`, `min(orders.amount)`, `first(orders.amount, orders.created_at)`, `last(orders.amount, orders.created_at)` and `percentile_disc(orders.amount, 0.5)`, where `amount` is labelled "Amount"
- **THEN** each column's label is "Amount"

#### Scenario: Modifiers and joins keep the inheritance
- **WHEN** a query on `orders` with the time dimension `orders.created_at` by month selects `max(orders.amount) FILTER (WHERE orders.status = 'paid')`, `max(orders.amount, partition_by=[])`, `max(orders.amount, window='90d')`, `first(orders.customers.name, orders.customers.signup_at)` and `last(orders.customers.name, orders.customers.signup_at)`, where `customers.name` is labelled "Customer"
- **THEN** the first three columns are labelled "Amount" and the last two "Customer"

### Requirement: A dimension column's label
A dimension column's label SHALL be its query entry's `label`, else its field's label.

#### Scenario: A field's label
- **WHEN** a query selects the dimension `orders.status`, where `status` is labelled "Status"
- **THEN** `attributes.dimensions["orders.status"].label` is "Status"

### Requirement: A column's description
A metric column's description SHALL be, in order: its query entry's `description`; else the `description` of the saved
metric it references; else, under the conditions on which its label inherits a field's label, that field's
description; else none. A dimension column's description SHALL be its field's description.

#### Scenario: The entry's description is kept
- **WHEN** a query-backed model's final stage selects `{"metric": "sum(orders.amount)", "alias": "revenue", "description": "Paid revenue"}`
- **THEN** the model's field `revenue` carries the description "Paid revenue"

#### Scenario: A saved metric's description
- **WHEN** a query-backed model's final stage selects the saved metric `orders.revenue` described "Revenue net of refunds"
- **THEN** the model's field for it carries that description

#### Scenario: Only an observed value inherits the field's description
- **WHEN** a query-backed model's final stage selects `count(orders.id)`, `sum(orders.amount)`, `avg(orders.amount)`, `count_distinct(orders.id)` and `max(orders.amount)`, where `id` and `amount` carry descriptions
- **THEN** only the field for `max(orders.amount)` carries a description, `amount`'s

### Requirement: Each result column keeps its own metadata
Every result column SHALL carry its own label and description, also when another column of the query computes the
same value. The response's `attributes` and the schema a stage exposes (a query-backed model's fields, a later stage's
dataset) SHALL carry the same label for each column; the stage schema SHALL also carry its description.

#### Scenario: Two metric columns over one value
- **WHEN** a query selects `orders.order_count` (labelled "Orders") and `{"metric": "count(orders.id)", "alias": "n", "label": "Rows"}`
- **THEN** `orders.order_count` is labelled "Orders" and `n` is labelled "Rows"

#### Scenario: Two dimension columns over one field
- **WHEN** a query selects the dimensions `{"field": "orders.status", "alias": "a", "label": "A"}` and `{"field": "orders.status", "alias": "b", "label": "B"}`
- **THEN** `a` is labelled "A" and `b` is labelled "B"

#### Scenario: The response and the stage schema agree
- **WHEN** a query-backed model's final stage selects `orders.order_count`, `max(orders.amount)`, `sum(orders.amount)` and the dimension `orders.status`
- **THEN** each of the model's fields carries the label the response's `attributes` give the same column when the stage runs as a query

### Requirement: A coercing declared datatype makes a distinct value
A declared datatype — a query metric entry's `datatype`, else the referenced saved metric's — SHALL coerce the column
when the projection casts the value to it; it SHALL NOT when it equals the value's inferred type, or when it is
`Decimal` over a value whose native decimals are kept. A coerced column SHALL be the cast of its value, cast exactly
once, and SHALL be a different value from the uncast value and from a cast to another type. A column whose declared
datatype does not coerce SHALL share its value with the other columns computing it. A single entry with a declared
datatype SHALL produce the SQL it produced before this change. A filter or order naming an entry's alias SHALL read
that entry's column; one naming a formula by its text SHALL read the column of the one entry listing that formula,
and SHALL be refused with a typed error naming their aliases when several entries list it with different coercions.

#### Scenario: Two coercions of one sum
- **WHEN** a query on an executed database selects `{"metric": "sum(orders.amount)", "alias": "x", "datatype": "Integer"}` and `{"metric": "sum(orders.amount)", "alias": "y", "datatype": "Decimal"}` over amounts whose sum has a fractional part
- **THEN** `x` holds the integer cast and `y` the exact decimal sum, and each column's SQL casts the sum exactly once

#### Scenario: A non-coercing declared datatype shares the value
- **WHEN** a query selects `count(orders.id)` and `{"metric": "count(orders.id)", "alias": "n", "datatype": "Integer"}`
- **THEN** both columns project one computed value

#### Scenario: A single declared datatype is unchanged
- **WHEN** a query selects `{"metric": "sum(orders.amount)", "alias": "x", "datatype": "Integer"}` alone
- **THEN** the generated SQL is the SQL generated before this change

#### Scenario: A formula's text naming two coercions
- **WHEN** the query with columns `x` and `y` above also filters on `sum(orders.amount) > 10`
- **THEN** it is refused with a typed error naming `x` and `y`

#### Scenario: A formula's text naming one coercion
- **WHEN** a query selects `{"metric": "sum(orders.amount)", "datatype": "Integer"}` and orders by `sum(orders.amount)`
- **THEN** it orders by that column, as before this change
