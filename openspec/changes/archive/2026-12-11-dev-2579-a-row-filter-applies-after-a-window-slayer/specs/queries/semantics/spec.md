## MODIFIED Requirements

### Requirement: Filters restrict every home of an inferred query
In a query omitting `population`, a field-typed filter conjunct SHALL restrict the rows of every
measure-position aggregation's home, and of the dimension anchor where its cells are supplied,
before any tuple is taken: inlined where the dataset determines every reference of the conjunct,
otherwise by association, exactly as a conjunct restricts a named population (each restricted row
counted once, the restriction reported through the semi-join informational entry naming the
aggregate). A query window, and an aggregate inside a dimension or a field-typed conjunct, SHALL
read only the rows the conjuncts reading no aggregate and no query window keep, each restricting a
query window's dataset as it restricts a home (`queries/positions` › Filter conjuncts stratify by
position).
Each conjunct's references SHALL be routed from the dataset it restricts (`queries/references`).
A query-declared INNER join SHALL restrict each dataset as the field filter "some row is reached
along the route from that dataset to the join's declaring dataset". A conjunct reading several
homes SHALL restrict each of them by its own disposition. A conjunct on a dataset that supplies no
rows SHALL still restrict every home it reaches. No conjunct SHALL choose the dimension anchor or
make an aggregation supply rows.

#### Scenario: One filter, two homes
- **WHEN** a query without `population` groups by `customers.region`, measures
  `orders.total_revenue` and `returns.total_returns`, and filters `orders.amount > 100`, over the
  seed of `queries/population` › Rows of an inferred query are the row supply
- **THEN** revenue is restricted inline and returns by association: EAST (200, 25), WEST
  (300, NULL)

#### Scenario: A filter on a dataset no metric is homed on
- **WHEN** the same query measures only `orders.total_revenue` and filters `visits.visit_id is
  not null`
- **THEN** the orders are restricted to customers with a visit: the only row is WEST 300

#### Scenario: A query-declared INNER join restricts each home
- **WHEN** a query without `population` declares an `inner` relationship from `customers` to a
  dataset listing C1 and C4, groups by `customers.region` and measures `orders.total_revenue` and
  `returns.total_returns`
- **THEN** the rows are EAST (300, 25) and NORTH (NULL, 10)

#### Scenario: A filter over an attached value restricts every home
- **WHEN** the same query, without `population`, measures `orders.total_revenue` and
  `returns.total_returns` and filters `orders.amount > avg(orders.amount, partition_by=customers.region)`
- **THEN** revenue reads only the orders above their region's average over all orders, returns are
  restricted by association to customers with such an order, and the region averages are not
  recomputed over the kept orders

