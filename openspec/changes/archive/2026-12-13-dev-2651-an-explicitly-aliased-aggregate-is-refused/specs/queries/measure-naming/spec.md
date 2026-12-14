## ADDED Requirements

### Requirement: A field never blocks an aggregate named after it

An aggregate entry SHALL run whatever fields its datasets have, including a field named like the aggregate's derived name (`amount_sum`, `_count`). This SHALL hold whether the entry is aliased, unaliased or a saved-metric reference, under any population or none, and whether the aggregate is over the population or across a relationship. It SHALL also hold when the aggregate is a hidden dependency of a filter, an order key or a transform, or is read by a later stage. An aliased entry and a saved-metric reference SHALL declare no name for their formula: the entry declares only its alias or its result key (`queries/references` › A bare name is a metric). So a reference spelled as the formula's derived name SHALL resolve exactly as it would if that entry were absent: a qualified one reads the field of that name, and a bare one beside an aliased entry fails as an unknown reference when no field or entry has that name. Each entry SHALL return the same values as the same query over a dataset without the same-named field.

#### Scenario: Aliased aggregates beside fields of their derived names
- **WHEN** `orders` has the fields `amount_sum` and `_count`, and a query with `population: "orders"` grouped by `orders.status` measures `sum(orders.amount)` aliased `total` and `count(orders.*)` aliased `n`
- **THEN** it returns the rows of the same query over `orders` without those two fields, keyed `total` and `n`

#### Scenario: A saved metric beside a field of its formula's derived name
- **WHEN** `orders` has the field `amount_sum` and the metric `revenue` defined as `sum(amount)`, and a query with `population: "orders"` measures `orders.revenue` and `orders.revenue` aliased `r`
- **THEN** both return the per-group `sum(amount)`, keyed `orders.revenue` and `r`

#### Scenario: An unaliased aggregate beside a field of its derived name
- **WHEN** `orders` has the field `amount_sum`, and a query with `population: "orders"` measures `sum(orders.amount)` unaliased
- **THEN** it returns the sum of `amount` keyed `orders.amount_sum`

#### Scenario: A cross-dataset aggregate beside a field of its derived name
- **WHEN** `customers` has the fields `credit` and `credit_sum`, `orders` reaches `customers` to-one and has the field `amount_sum`, and queries grouped by the customer's region measure `sum(customers.credit)` aliased `c` and `sum(orders.amount)` aliased `t`, once with `population: "orders"` and once with `population: "customers"`
- **THEN** each returns the values of the same query over datasets without `credit_sum` and `amount_sum`

#### Scenario: Hidden and transform dependencies beside fields of their derived names
- **WHEN** `orders` has the field `amount_sum`, and queries with `population: "orders"` order by `sum(orders.amount)` while measuring only `count(orders.*)` aliased `n`, filter `sum(orders.amount) > 15` beside `sum(orders.amount)` aliased `total`, and, by month, measure `sum(orders.amount)` aliased `total` with `cumsum(total)` aliased `running`
- **THEN** each returns the rows of the same query over `orders` without `amount_sum`

#### Scenario: A later stage reads an aliased aggregate beside a same-named field
- **WHEN** `orders` has the field `amount_sum`, a stage `s1` with `population: "orders"` grouped by `orders.status` measures `sum(orders.amount)` aliased `total`, and the next stage measures `sum(s1.total)` aliased `grand`
- **THEN** `grand` is the sum of every order's `amount`

#### Scenario: The derived name of an aliased aggregate reads the field
- **WHEN** `orders` has the field `amount_sum` defined as `amount * 100`, and a query with `population: "orders"` grouped by `orders.status` measures `sum(orders.amount)` aliased `total` and filters `orders.amount_sum > 1500`
- **THEN** the filter keeps each order whose own `amount_sum` exceeds 1500, so each `total` sums only those orders' `amount`

#### Scenario: The derived name of an aliased aggregate is no name of the query
- **WHEN** `orders` has no field `amount_sum`, and a query with `population: "orders"` measures `sum(orders.amount)` aliased `total` and filters `amount_sum > 15`, or orders by `amount_sum`
- **THEN** it fails as an unknown reference naming `amount_sum`
