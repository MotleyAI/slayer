## ADDED Requirements

### Requirement: The default conformance groups by a relation's rows

Under `slayer`, a `GROUP BY` key written `<relation>.*`, `<relation>` a relation of the statement's `FROM` or a path from one, SHALL be the native dataset dimension over that relation (`queries/dataset-dimensions`): the statement groups by the relation's row identity and returns no column for it. `<relation>.*` in a select list SHALL keep its meaning (› The default conformance reads a top-level star as its columns). A bare relation name as a grouping key SHALL keep its meaning as a column reference. Under `ossie` the key SHALL fail with the typed error of › ossie accepts Layer 2 queries only, naming the construct and its clause, before any database is read.

#### Scenario: A statement groups by a relation's rows
- **WHEN** on the twins fixture of `queries/dataset-dimensions` a statement over `orders` selects the customer's name and `SUM(amount)` and groups by that name and by the `customers` relation's star, under `slayer`
- **THEN** it returns (Ann, 30), (Ann, 5), (Bob, 7) in two columns, as the native query with dimensions `orders.customers.*` and `orders.customers.name` does

#### Scenario: A relation without a row identity is refused
- **WHEN** a statement groups by the star of a relation whose dataset declares no primary key
- **THEN** it fails with the native `PartitionKeyWithoutPrimaryKeyError`, naming the relation as the statement spells it

#### Scenario: ossie refuses the key
- **WHEN** the statement of "A statement groups by a relation's rows" runs under `ossie`
- **THEN** it fails with a typed error naming the `<relation>.*` grouping key and the `GROUP BY` clause
