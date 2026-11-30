## MODIFIED Requirements

### Requirement: A window with an aggregate-valued operand is a transform over its cells

A window function with an aggregate, a transform or an attached value in its arguments, partition keys or order keys SHALL be measure-level: a transform whose result grain is its operand grain, evaluated with SQL's meaning over the cells of its operand's domain (`queries/transforms` › Transforms evaluate over their operand's domain). Each partition key and order key SHALL be aggregate-valued or determined by the operand grain (`queries/semantics` Axiom 5), a determined key that is not a member being read at each cell without changing the operand's cells (`queries/partitioned-aggregates` › Determined partition keys execute as their by-name spelling); any other key, and any other row-level reference outside an aggregate, SHALL fail with a typed error naming it and the remedy of adding it as a dimension. Query dimensions the window does not name SHALL NOT partition it. A step SHALL be a cell of the domain, never a calendar step. A cell outside the domain SHALL read NULL, so a sibling measure, a named population or a measure filter SHALL never change the window's value in a surviving cell. A measure-level window SHALL be accepted wherever a transform is: metric, order key, measure filter, second-order aggregation source, aggregation parameter, and dimension position under the explicit-grain rule. A dataset-scoped and a model-scoped metric whose expression is a measure-level window SHALL be saved and evaluated.

#### Scenario: A running total over the query's cells
- **WHEN** a query has the dimension `orders.ordered_at` and the metric `SUM(SUM(orders.amount)) OVER (ORDER BY orders.ordered_at ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)`
- **THEN** it returns `120`, `190` and `280` for the three days in order

#### Scenario: A period-over-period change
- **WHEN** a query has the dimension `orders.ordered_at` and the metric `SUM(orders.amount) - LAG(SUM(orders.amount), 1) OVER (ORDER BY orders.ordered_at)`
- **THEN** it returns NULL, `-50` and `20` for the three days in order

#### Scenario: A rank within a partition
- **WHEN** a query has the dimensions `orders.region` and `orders.ordered_at` and the metric `RANK() OVER (PARTITION BY orders.region ORDER BY SUM(orders.amount) DESC)`
- **THEN** within EU and within US the three days rank `3, 2, 1` in date order, and the AS row ranks `1`

#### Scenario: A key that is not a dimension is refused
- **WHEN** a query has the dimension `orders.region` and the metric `SUM(SUM(orders.amount)) OVER (ORDER BY orders.ordered_at)`
- **THEN** it fails with a typed error naming `orders.ordered_at` and the remedy of adding it as a dimension

#### Scenario: Extra dimensions do not partition the window
- **WHEN** a query has the dimensions `orders.region` and `orders.ordered_at` and the metric `SUM(SUM(orders.amount)) OVER ()`
- **THEN** every row carries `280`

#### Scenario: The window runs over its own cells
- **WHEN** a query with the population `customers` has the dimension `customers.id` and the metric `RANK() OVER (ORDER BY SUM(orders.amount) DESC)`
- **THEN** it returns `2` for customer `1`, `3` for customer `2`, `1` for customer `3` and NULL for customer `4`, who has no orders

#### Scenario: A measure filter does not change the window
- **WHEN** a query has the dimension `orders.region`, the metric `RANK() OVER (ORDER BY SUM(orders.amount) DESC)` and the filter `sum(orders.amount) < 100`
- **THEN** it returns `2` for AS and `3` for EU

#### Scenario: A stored windowed metric
- **WHEN** dataset `orders` declares the metric `revenue_rank` with expression `RANK() OVER (ORDER BY SUM(amount) DESC)`, saved through the engine and through the storage backend, and a query has the dimension `orders.region` and the metric `orders.revenue_rank`
- **THEN** both saves succeed and the query returns `1` for US, `2` for AS and `3` for EU

#### Scenario: A measure-level window as an aggregation source
- **WHEN** a query has no dimension and the metric `max(RANK() OVER (ORDER BY sum(orders.amount, partition_by=orders.region) DESC))`
- **THEN** it returns `3`


#### Scenario: A partition key the operand grain determines
- **WHEN** on the DEV-2119 `orders` fixture a query over `[orders.region, orders.city]` has the metric `SUM(SUM(orders.amount)) OVER (PARTITION BY lower(orders.city))`
- **THEN** it returns Berlin 70, berlin 70, Paris 50, paris 50 and NYC 90, with no column for the key

#### Scenario: An order key the operand grain determines
- **WHEN** the same query has the metric `SUM(SUM(orders.amount)) OVER (PARTITION BY orders.region ORDER BY lower(orders.city))`, whose default frame is SQL's `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`, peers included
- **THEN** it returns EU Berlin 70, berlin 70 and Paris 80, and US NYC 90 and paris 130
