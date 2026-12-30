## ADDED Requirements

### Requirement: A query-backed dataset's key is judged as any dataset's

A relationship key naming a field of a query-backed dataset, on either side, SHALL be judged by › Join keys name
model columns, the dataset's output columns being its source columns: an output column and a declared field that
reads only output columns MAY be a key; a declared field that reads another dataset, or carries a `filter`, SHALL
be refused with the same error.

Scenarios use `qb` of `models/field-expressions` › A query-backed dataset declares derived fields.

#### Scenario: A computed key of a query-backed dataset
- **WHEN** `qb` declares `cid` = `customer_id + 0` and a relationship `buyer` to `customers` from `cid`, and is
  queried for `qb.cid` and `qb.buyer.tier`
- **THEN** it saves, and the query returns `(1, gold)`, `(2, silver)`, `(NULL, NULL)`

#### Scenario: A computed key on the target side
- **WHEN** `customers` declares a relationship `spend` to `qb` on `id` → `cid` and a query with population
  `customers` selects `customers.id` and `customers.spend.amount_sum`
- **THEN** it saves, and the query returns `(1, 150)`, `(2, 70)`, `(3, NULL)`

#### Scenario: A key reading another dataset
- **WHEN** `qb` declares `tier` = `customers.tier` and relates to `regions` from `tier`
- **THEN** the save is refused with the error an expression key reading another dataset gets, naming `tier`
