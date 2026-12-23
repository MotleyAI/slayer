## ADDED Requirements

### Requirement: A rank-family partition_by may be relative

`rank`, `dense_rank`, `percent_rank` and `ntile` SHALL accept a relative `partition_by=` (`plus(k, …)` or `except(k, …)`), partitioning by the transform's context grain (`queries/partitioned-aggregates` › A relative partition_by is the context grain with keys added or removed) with the keys added or removed; each resolved key SHALL be determined by the operand grain, as an absolute key must (`Rank-family partition keys are determined by the operand grain`). Time-ordered transforms SHALL keep refusing `partition_by=`.

#### Scenario: Rank within everything but the city
- **WHEN** a query by `stores.region` and `stores.city` selects `rank(sum(orders.amount), partition_by=except(stores.city), direction='desc')`
- **THEN** each city reads its rank within its region, as `rank(sum(orders.amount), partition_by=stores.region, direction='desc')` does

#### Scenario: A relative rank key outside the operand grain is refused
- **WHEN** the same query selects `rank(sum(orders.amount, partition_by=[stores.region]), partition_by=except(stores.region), direction='desc')`
- **THEN** it fails with the rank-family partition-key error naming `stores.city` and the operand grain

### Requirement: The time axis of an inner level

A time-ordered transform's time axis SHALL be the finest bucket of the active time column — the query's active time dimension's column, else the operand grain's only time column — that its operand grain adds to its context grain; when the operand grain adds none, the axis SHALL be the query's active time bucket. With no time dimension and an operand grain holding buckets of two time columns, the transform SHALL fail with a `TimeAxisError` whose remedy names `main_time_dimension`.

#### Scenario: An inner day level inside a month query steps by day
- **WHEN** a query with the spine time dimension at month over January selects `max(change(coalesce(sum(orders.amount, partition_by=plus(date_trunc('day', time_spine.timestamp))), 0)))`
- **THEN** January reads 100: the largest day-over-day rise, from the filled January 9 to the order of January 10

#### Scenario: An inner day level with no time dimension
- **WHEN** a query by `customers.region` bounded to January on the spine selects `max(cumsum(coalesce(sum(orders.amount, partition_by=plus(date_trunc('day', time_spine.timestamp))), 0)))`
- **THEN** N reads 100 and S 50, the running totals stepping over every January day

#### Scenario: A top-level transform keeps the query's active bucket
- **WHEN** a query with the time dimensions `orders.order_date` at month and at day and `main_time_dimension` set to the month selects `cumsum(sum(orders.amount))`
- **THEN** the running total steps by month, as it did before inner levels had an axis of their own

#### Scenario: Two time columns and no time dimension
- **WHEN** a query by `customers.region` selects `max(cumsum(sum(orders.amount, partition_by=plus(date_trunc('day', orders.order_date), date_trunc('day', orders.shipped_at)))))`
- **THEN** it fails with a `TimeAxisError` whose remedy names `main_time_dimension`

## MODIFIED Requirements

### Requirement: consecutive_periods rejects the period keyword

`consecutive_periods` SHALL reject a `period=` keyword argument with the
unsupported-keyword `ValueError` every other transform raises for a keyword it
does not accept; the counted period is always its time axis (`The time axis of an inner level`).

#### Scenario: period keyword rejected

- **WHEN** a query requests `consecutive_periods(sum(amount) > 100, period='year')`
- **THEN** the query fails with a `ValueError` naming the unsupported `period`
  keyword, instead of silently ignoring it
