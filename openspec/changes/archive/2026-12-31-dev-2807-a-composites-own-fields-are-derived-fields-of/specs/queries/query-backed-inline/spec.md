## ADDED Requirements

### Requirement: A field definition reading a query-backed dataset is a read of it

A field whose definition reads a query-backed dataset across a relationship SHALL resolve at query time, on a
table-backed, a query-backed and a composite dataset alike, at any depth of definitions, with the values the same
reference written in the query returns. The query-backed dataset SHALL be spliced exactly when a query reads such a
field, once per statement. A cycle through definitions and stages SHALL be refused with the query-backed cycle
error. A query-backed dataset that cannot be planned SHALL fail only the queries that read it, with its own error.
A dataset stored with such a field SHALL load.

Scenarios use the composite shop and `qb` of `models/field-expressions` › A query-backed dataset declares derived
fields; `customers` relates to `qb` on `id` → `customer_id`.

#### Scenario: A table field reads a query-backed dataset
- **WHEN** `customers` declares `spent` = `qb.amount_sum` and is queried for `customers.id` and `customers.spent`
- **THEN** it returns `(1, 150)`, `(2, 70)`, `(3, NULL)`

#### Scenario: Not read, not spliced
- **WHEN** a query on that `customers` selects `customers.name` only
- **THEN** it runs, and its SQL holds nothing of `qb`

#### Scenario: Through a second definition
- **WHEN** `customers` also declares `spent_twice` = `customers.spent * 2`, and `orders` declares `buyer_spent` =
  `customers.spent`
- **THEN** `customers.spent_twice` returns 300, 140 and NULL, and `orders.buyer_spent` returns 150 for orders 10 and
  11, 70 for order 12 and NULL for order 13

#### Scenario: Read by the field and by the query
- **WHEN** a query on `customers` selects `customers.spent` and `qb.amount_sum`
- **THEN** both columns hold the same values, and the SQL defines `qb` once

#### Scenario: A stored dataset
- **WHEN** a store holds `customers` with `spent`, written before this requirement held
- **THEN** it loads with no migration, and `customers.spent` returns the rows above

#### Scenario: A target that cannot be planned
- **WHEN** `qb`'s stored stage reads a field that no longer exists
- **THEN** `customers.name` still queries, and `customers.spent` fails with `qb`'s own error

#### Scenario: A cycle through a definition
- **WHEN** `qb`'s stage reads `customers.spent`
- **THEN** the save of `qb` is refused with the query-backed cycle error naming `qb`
