## ADDED Requirements

### Requirement: An inferred query does not depend on which dataset hosts it

A query omitting `population` SHALL return the same rows, values, column names, warnings, reported
population and `row_sources` whichever of its datasets its statement is emitted from. Its metrics SHALL
NOT change how its dimensions, its field filters or its order keys are resolved: a dimension SHALL be
resolved from the query's dimension anchor, and each aggregation's home SHALL read the query's
references through that aggregation's own source (`queries/references`), back along the source's
written path. A reference in any position (a field filter, an order key, a computed dimension, a
window key) that the dimension anchor reaches by more than one path SHALL be refused as ambiguous only
when the anchor's own rows are read: when the anchor supplies cells (Rows of an inferred query are the
row supply) or an aggregation is homed on it. An error or a warning SHALL name a dimension as the
query writes it.

Scenario seed: the orphan variant of the seed of Rows of an inferred query are the row supply. The
**parallel variant** declares two many-to-one relationships from `orders` to `customers` on
`customer_id`, named `customer` and `buyer`. The **routing seed**, executed on SQLite and DuckDB:
`regions(region_id PK, name, manager_id)` r1 North m1, r2 South m2; `managers(manager_id PK, name)`
m1, m2; `customers(customer_id PK, region_id, segment)` C1 r1, C2 r1, C3 r2; `orders(order_id PK,
customer_id, manager_id, amount)` O1 C1 m2 100, O2 C2 m1 50, O3 C3 m1 300; `orders → customers →
regions`, `regions → managers` and `orders → managers` many-to-one; `orders.total_revenue =
sum(amount)`.

#### Scenario: A measure homed across one of two parallel relationships

- **WHEN** over the parallel variant a query without `population` groups by `orders.order_id` and
  measures `count(orders.customer.*)`
- **THEN** it returns O1 1, O2 1, O3 1, O4 1 and the NULL tuple 1 (customer C4, who has no order);
  order O5, whose customer does not exist, is not a row; and it reports `population` `orders` and
  `row_sources` `["customers"]`

#### Scenario: The same measure grouped by another field of the anchor

- **WHEN** over the parallel variant a query without `population` groups by `orders.status` and
  measures `count(orders.customer.*)`
- **THEN** it returns completed 2, open 2 and the NULL tuple 1

#### Scenario: A named population keeps its own rows

- **WHEN** the query of "A measure homed across one of two parallel relationships" names
  `population: "orders"`
- **THEN** it returns O1 1, O2 1, O3 1, O4 1 and O5 0

#### Scenario: A filter the anchor cannot route restricts the home

- **WHEN** over the routing seed a query without `population` groups by `regions.name`, measures
  `orders.total_revenue` and filters `orders.amount > 60`
- **THEN** it returns North 100 and South 300: `regions` reaches `orders` by two paths, but supplies
  no rows, and `orders` reads the filter on its own rows

#### Scenario: The same filter is refused when the anchor's rows are read

- **WHEN** over the routing seed a query without `population` groups by `regions.name`, measures
  `count(regions.*)` and filters `orders.amount > 60`
- **THEN** it is refused as ambiguous, naming `orders.amount` and both paths from `regions`

#### Scenario: Adding a metric never changes how a dimension resolves

- **WHEN** over the parallel variant a query without `population` groups by `orders.order_id` and
  measures `orders.total_revenue`, and another adds `count(orders.customer.*)` beside it
- **THEN** the first returns O1 100, O2 200, O3 50, O4 300 and O5 70; the second returns those rows
  with the same `orders.total_revenue` and counts 1, 1, 1, 1 and 0, plus the NULL tuple with
  `orders.total_revenue` NULL and count 1, and reports `row_sources` `["customers", "orders"]`

#### Scenario: A warning names the dimension as written

- **WHEN** the query of "A measure homed across one of two parallel relationships" runs
- **THEN** its association warning names the dimension `orders.order_id`
