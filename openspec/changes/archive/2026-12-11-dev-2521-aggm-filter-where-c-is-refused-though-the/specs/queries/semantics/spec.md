## ADDED Requirements

### Requirement: An aggregate read by another aggregate answers from any population
`first` / `last` and every other second-order aggregation over an aggregate homed on a dataset other than the population SHALL return, in every cell, the value it returns with that dataset as the population or with none, whatever the query's other time dimensions and dimensions are — an aggregate one with a `date_range` included. An aggregate read as a coordinate aligning another aggregate's cells — a `partition_by` key, a grain member — SHALL have the value it has as a dimension: it reads the rows kept by the field filters reading no aggregate (semantics Axiom 14), never a filter on itself.

#### Scenario: A cohort index rooted at the orders
- **WHEN** on data where each lineitem has one order and each order one customer, a query with the time dimensions `min(orders.order_date, partition_by=orders.customer_key)` (granularity `year`, a `date_range` over its first two years) and `orders.order_date` (granularity `year`, the main time dimension) and the metric `lineitem.revenue / first(lineitem.revenue)` runs with the population `orders`, with `lineitem` and with none
- **THEN** all three return the same rows, each cohort's own first year reading 1.0

#### Scenario: The cohort index without the date range
- **WHEN** the same query runs without the `date_range` on the cohort year
- **THEN** the three populations again return the same rows
