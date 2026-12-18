## MODIFIED Requirements

### Requirement: Filters restrict every home of an inferred query
In a query omitting `population`, a field-typed filter conjunct SHALL restrict the rows of every
measure-position aggregation's home, and of the dimension anchor where its cells are supplied,
before any tuple is taken: inlined where the dataset determines every reference of the conjunct,
otherwise by association, exactly as a conjunct restricts a named population (each restricted row
counted once, the restriction reported through the semi-join informational entry naming the
aggregate). Where a home's cells read a dimension by association, a conjunct whose every reference
lies on the rows that dimension is read through SHALL restrict those rows themselves, so no cell is
read through a row the conjunct rejects; a conjunct reading rows no dimension is read through SHALL
keep restricting the home by association. The cells a metric supplies SHALL be the cells its own
value is computed on, so an inferred query returns no row that none of its metrics supplies. A query
window, and an aggregate inside a dimension or a field-typed conjunct, SHALL
read only the rows the conjuncts reading no aggregate and no query window keep, each restricting a
query window's dataset as it restricts a home (`queries/positions` › Filter conjuncts stratify by
position), wherever the dimension holding the aggregate is read from.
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

#### Scenario: A filter on the dimension a second home reads by association
- **WHEN** over the shop seed (`orders` 1–8, `customers` 1–4) a query without `population` groups by
  `orders.status`, filters `orders.status = 'paid'` and measures `customers.customer_count` and
  `orders.revenue`
- **THEN** the only row is `paid` (3, 276.5), as each metric alone returns; no `open` or `void` row

#### Scenario: A date range on the dimension a second home reads by association
- **WHEN** the same seed is grouped by `orders.status` and the day of `orders.created_at` with
  `date_range` 2024-02-10 to 2024-03-15, measuring `revenue_per_customer`
- **THEN** the rows are `open` 2024-03-09 60 and `paid` 2024-02-14 120; no row dated outside the range

#### Scenario: A filter on another field of the rows a dimension is read through
- **WHEN** the same grouping, without the date range, filters `orders.amount > 100` and measures
  `revenue_per_customer`
- **THEN** the rows are `open` 2024-05-18 210 and `paid` 2024-02-14 120; no `void` row

#### Scenario: An aggregate inside a dimension read by association
- **WHEN** the same seed is grouped by `iif(sum(orders.amount, partition_by=orders.status) > 150, 'h', 'l')`
  and the day of `orders.created_at` with `date_range` `["2024-02"]`, measuring `revenue_per_customer`
- **THEN** the rows are `l` 2024-02-02 12 and `l` 2024-02-14 120: the sum reads February's orders
  wherever the dimension is read from, and no `h` row appears

#### Scenario: A conjunct that keeps the unmatched row
- **WHEN** a query without `population` groups by a dimension of `orders`, measures a `customers`
  metric and an `orders` metric, and filters on a predicate of `orders` that a missing order
  satisfies (`orders.discount is null`), over data holding a customer with no order
- **THEN** its rows are the union of the rows each metric alone returns under that filter

#### Scenario: A conjunct reading the dimension's rows and a second branch
- **WHEN** such a query's filter conjunct reads both the rows the dimension is read through and a
  dataset reached from the home along another fanning path
- **THEN** its rows are the union of the rows each metric alone returns under that filter
