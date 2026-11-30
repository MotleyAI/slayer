## ADDED Requirements

### Requirement: A producer is emitted once per statement

A producer — an aggregate that needs its own rows, compiled as one planned body over one set of rows — SHALL be
emitted once per statement and read from every plan that reads it, wherever that plan is rooted. Sharing it SHALL
NOT change any result.

#### Scenario: Read by the outer plan and by a producer inside it

- **WHEN** a query with population `customers`, dimension `customers.region`, metric `count(customers.*)` and filter
  `orders.amount > avg(orders.amount, partition_by=CASE WHEN sum(orders.amount, partition_by=orders.status) > 250 THEN 1 ELSE 0 END)`
  is compiled on SQLite and on DuckDB
- **THEN** the statement holds exactly one CTE computing `sum(orders.amount)` by `orders.status`
- **AND** both the outer plan's filter and the `avg` producer read that CTE
- **AND** executing it returns the same rows as before this change

#### Scenario: Keyed through a dimension alias

- **WHEN** a query with dimensions `customers.region` and `band` =
  `CASE WHEN sum(orders.amount, partition_by=customers.region) > 250 THEN 1 ELSE 0 END`, metrics
  `orders.total_revenue` and `returns.total_returns`, and filter `orders.amount > avg(orders.amount, partition_by=band)`
  is compiled on SQLite and on DuckDB
- **THEN** the statement holds exactly one CTE computing `sum(orders.amount)` by `customers.region`
- **AND** executing it returns the same rows as before this change
