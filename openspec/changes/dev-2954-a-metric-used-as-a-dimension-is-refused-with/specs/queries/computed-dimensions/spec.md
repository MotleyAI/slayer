## ADDED Requirements

### Requirement: An ungrained aggregate behind a name is refused by that name
When an aggregate refused for declaring no `partition_by=` in a dimension or time dimension ("Grain self-containment
error surface"), alone, inside a larger expression or under a transform, or refused there in a raw-row query, entered
the entry through a reference — a dataset metric, a related dataset's metric, a model-scoped metric, or the alias of a
metric entry of the same query — the refusal SHALL name that reference as the query wrote it and SHALL give a fix
the writer can apply to a name. It SHALL keep the error type the formula written out in that position gets
(`queries/saved-measures` › Position parity and resolution order), and SHALL NOT state that a metric may not be a
dimension. The fix SHALL be:

- for a metric that is the whole entry: list it under the query's metrics, or write its aggregate out with
  `partition_by=`;
- for a metric inside a larger expression or under a transform: write its aggregate out with `partition_by=`;
- for the alias of a metric entry: add `partition_by=` to that entry's aggregate, or write the aggregate out;
- in a raw-row query (`distinct_dimension_values: false`), under a transform too: remove the reference, or group.

What a reference is SHALL be what the query's name resolution found for it: an alias that shadows a metric is an
alias. An aggregate the query wrote out SHALL keep its refusal, byte for byte. A metric whose formula declares
`partition_by=`, or is row-level, SHALL stay legal in dimension position.

Scenarios use the shop catalog: `orders` with metrics `revenue` = `SUM(amount)` and `order_count` = `COUNT(*)`,
`customers` with `customer_count` = `COUNT(*)`, and the model-scoped metric `revenue_per_customer`.

#### Scenario: A dataset metric as a dimension
- **WHEN** queries over `orders` with the metric `count(orders.*)` declare, in turn, the dimension `revenue`, `orders.revenue` and `customers.customer_count`
- **THEN** each fails with `ComputedDimensionError` naming `revenue`, `orders.revenue` and `customers.customer_count` respectively, with the fix to list it under metrics or write its aggregate out with `partition_by=`, and none shows a `CASE WHEN` example

#### Scenario: A model-scoped metric as a dimension
- **WHEN** a query over `orders`, and a query with no population, declares the dimension `revenue_per_customer`
- **THEN** each fails with `ComputedDimensionError` naming `revenue_per_customer`, with the same fix

#### Scenario: A metric as a time dimension
- **WHEN** a query over `orders` declares the time dimension `orders.revenue` at granularity `month`
- **THEN** it fails with `ComputedDimensionError` naming `orders.revenue`, placed at that time dimension

#### Scenario: A metric inside a larger dimension expression
- **WHEN** a query over `orders` declares the dimension `CASE WHEN revenue > 50 THEN 1 ELSE 0 END` as `b`
- **THEN** it fails with `ComputedDimensionError` naming `revenue`, with the fix to write its aggregate out with `partition_by=`, and no fix to list it under metrics

#### Scenario: A metric under a transform in a dimension
- **WHEN** a query over `orders` declares the dimension `rank(orders.revenue, direction='desc')` as `r`
- **THEN** it fails with `ComputedDimensionError` naming `orders.revenue` and never `sum(amount)`, with the fix to write its aggregate out with `partition_by=`

#### Scenario: The alias of a query metric in a dimension
- **WHEN** a query over `orders` with the metric `sum(orders.amount)` as `total` declares, in turn, the dimension `total` as `t` and the dimension `CASE WHEN total > 5 THEN 1 ELSE 0 END` as `b`
- **THEN** each fails with `ComputedDimensionError` naming `total`, with the fix to add `partition_by=` to that metric's aggregate or write the aggregate out

#### Scenario: An alias that shadows a metric is an alias
- **WHEN** a query over `orders` with the metric `sum(orders.amount)` as `revenue_per_customer` declares the dimension `revenue_per_customer` as `d`
- **THEN** it fails with the refusal of an alias, never that of the model-scoped metric `revenue_per_customer`

#### Scenario: Two references in one entry
- **WHEN** a query over `orders` declares the dimension `orders.revenue / order_count` as `a`
- **THEN** it fails with `ComputedDimensionError` naming `orders.revenue`, the first, as written

#### Scenario: A name beside a written partitioned aggregate
- **WHEN** a query over `orders` declares the dimension `orders.revenue + sum(orders.amount, partition_by=orders.status)` as `a`
- **THEN** it fails with `ComputedDimensionError` naming `orders.revenue`

#### Scenario: A raw-row query
- **WHEN** a query over `orders` with `distinct_dimension_values: false` declares the dimension `orders.revenue`
- **THEN** it fails with `DistinctDimensionValuesError` naming `orders.revenue`, with the fix to remove the reference or group, and no fix to list it under metrics

#### Scenario: A metric under a transform in a raw-row query
- **WHEN** a query over `orders` with `distinct_dimension_values: false` declares the dimension `rank(orders.revenue, direction='desc')` as `r`
- **THEN** it fails with `ComputedDimensionError` naming `orders.revenue`, with the fix to remove the reference or group

#### Scenario: A written aggregate keeps its refusal
- **WHEN** queries over `orders` declare, in turn, the dimension `sum(orders.amount)`, `CASE WHEN sum(orders.amount) > 5 THEN 1 ELSE 0 END` and `cumsum(sum(orders.amount))`, and the first again with `distinct_dimension_values: false`
- **THEN** each fails with the error type and the text it has today, byte for byte

#### Scenario: A partitioned or row-level metric stays a dimension
- **WHEN** `orders` saves `by_status` as `sum(amount, partition_by=status)` and `placed` as its timestamp field, and queries declare the dimension `orders.by_status` and the time dimension `orders.placed`
- **THEN** each runs and returns the rows of the formula written out

### Requirement: A dimension naming a query metric's alias never fails internally
A dimension whose whole text is the alias of a metric entry of the same query, written with or without an alias of its
own, SHALL be the computed dimension of that entry's expression. Written without an alias of its own, it SHALL fail
with a typed query error: the refusal of an ungrained aggregate behind a name when that entry's aggregate declares no
`partition_by=`, else the refusal of two entries sharing one name. It SHALL never fail with an internal error. A
reference to the alias of a dimension or a time dimension, and to a column of an earlier stage, SHALL keep the reading
it has.

#### Scenario: A bare dimension naming an ungrained metric's alias
- **WHEN** a query over `orders` with the metric `sum(orders.amount)` as `total`, and the same with the metric `orders.revenue` as `total`, declares the dimension `total`
- **THEN** each fails with `ComputedDimensionError` naming `total`

#### Scenario: A bare dimension naming a partitioned metric's alias
- **WHEN** a query over `orders` with the metric `sum(orders.amount, partition_by=orders.status)` as `total` declares the dimension `total`
- **THEN** it fails with `NameCollisionError`, and the same dimension written as `t` runs with the columns `t` and `total`

#### Scenario: Other aliases keep their reading
- **WHEN** a query over `orders` declares the dimension `upper(orders.status)` as `us` and the dimension `us || '-x'`, and a two-stage query's second stage groups by a first-stage column that was a metric there
- **THEN** each runs with the rows it returns today
