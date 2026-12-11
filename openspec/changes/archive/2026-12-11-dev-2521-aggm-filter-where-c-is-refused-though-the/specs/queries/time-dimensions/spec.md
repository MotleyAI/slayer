## ADDED Requirements

### Requirement: A time bucket of an aggregate is attributed by the aggregate's grain
A dimension or time dimension that buckets an aggregate — a time dimension with a granularity over it, `date_trunc` of it, or a bucket of a row-level expression over it — SHALL be attributable to an aggregation exactly when the same aggregate unbucketed is: when the aggregation's home determines every member of the bucketed aggregate's grain (semantics Axioms 2.3, 5 and 7). Such a dimension SHALL then carry no `associated` warning, SHALL answer under `to_many_handling='error'`, and SHALL never be associated; its rows SHALL be the rows it returns when associated, whatever the population.

#### Scenario: A cohort year is attributed from a determining home
- **WHEN** on data where each lineitem has one order and each order one customer, a query with the time dimensions `min(orders.order_date, partition_by=orders.customer_key)` (granularity `year`) and `orders.order_date` (granularity `year`) and the metric `lineitem.revenue` runs with the population `orders`, with `lineitem`, and with none
- **THEN** none of the three carries an `associated` warning, all three return the same rows, and the earliest cohort's revenue in its own year equals all revenue of that year

#### Scenario: The error mode answers
- **WHEN** the same query runs with `to_many_handling='error'`
- **THEN** it returns the same rows instead of refusing the cohort dimension

#### Scenario: Every bucketing spelling
- **WHEN** the cohort year is written as the dimension `date_trunc('year', min(orders.order_date, partition_by=orders.customer_key))` and as `date_trunc('year', coalesce(min(orders.order_date, partition_by=orders.customer_key), DATE '1900-01-01'))`
- **THEN** each carries no `associated` warning and returns the rows of the time-dimension spelling

#### Scenario: An undetermined grain still associates
- **WHEN** the cohort year is `min(lineitem.ship_date, partition_by=lineitem.part_key)` bucketed by year, and the metric is `orders.total_price`
- **THEN** the dimension is associated with the `associated` warning, as the same aggregate unbucketed is
