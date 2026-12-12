## MODIFIED Requirements

### Requirement: Determined partition keys execute as their by-name spelling
A partition key that the grain it is judged against determines (`queries/semantics` Axiom 5) but that is not a member of that grain SHALL execute with the values of the by-name spelling: the same query with the key declared as a computed dimension (a time dimension, for a bucket) and named in `partition_by=`, minus that dimension's column. A grain determines a key that has one value per cell. That is a member, a literal, a calendar-coarser bucket of a member bucket over the same source (granularities that nest, custom ones included), a field the members pin over provably to-one hops, an aggregate whose grain it determines, a transform whose result grain it determines, or a row-level combination of these. The query grain SHALL stay as written. The reader SHALL evaluate the key at each of its cells and read the partitioned value there, so no other term — no sibling's grain, value or supply, no population inference, no transform domain, no result column, no response metadata, no row count — SHALL depend on whether the key is spelled inline. A calendar-coarser key SHALL be read from the member bucket it nests over, never from the raw source, so a spine cell with no source row carries it too. A key pinned across a to-one hop that is not trusted SHALL follow the policy for any input read across such a hop: it SHALL never split or multiply a cell on data violating the declared cardinality, and SHALL fail with the typed untrusted-relationship error under `to_many_handling: "error"`. A cross-dataset aggregate's key SHALL be carried in both the reader's and the home's coordinates, and SHALL resolve per the mode exactly as the by-name spelling's key does (`queries/attribution-modes` › Unattributable explicit partition keys resolve per the mode). The rule SHALL hold in every combined position — measure, composite, transform input, measure-typed filter and order key — and in the re-aggregation-operand and computed-dimension positions.

Values below are on the DEV-2119 `orders` fixture (Paris EU 10, Berlin EU 20, NYC US 30, paris US 40, berlin EU 50, NYC US 60; customers 1 North spend 100, 2 South 200, 3 North 300; orders of customer 1: 10, 20, 60, of 2: 30, 40, of 3: 50), executed on SQLite and DuckDB. `BAND45` is `CASE WHEN sum(orders.amount, partition_by=orders.city) > 45 THEN 'hi' ELSE 'lo' END`.

#### Scenario: An expression of a dimension
- **WHEN** a query over `[orders.region, orders.city]` selects `sum(orders.amount, partition_by=lower(orders.city))`
- **THEN** it returns Berlin 70, Paris 50, berlin 70, NYC 90 and paris 50, equal to declaring `lower(orders.city)` as a dimension and naming it in `partition_by=`, and its columns are exactly `orders.region`, `orders.city` and the measure

#### Scenario: A key carrying an attached aggregate
- **WHEN** a query over `[orders.region, orders.city]` selects `sum(orders.amount, partition_by=CASE WHEN sum(orders.amount, partition_by=orders.city) > 35 THEN 1 ELSE 0 END)`
- **THEN** it returns Berlin 30, Paris 30, berlin 180, NYC 180 and paris 180, equal to the by-name spelling

#### Scenario: A key carrying a transform
- **WHEN** a query over `[orders.region, orders.city]` selects `sum(orders.amount, partition_by=CASE WHEN rank(sum(orders.amount, partition_by=[orders.region, orders.city]), partition_by=orders.region, direction='desc') = 1 THEN 'top' ELSE 'rest' END)`
- **THEN** it returns Berlin 70, Paris 70, berlin 140, NYC 140 and paris 70, equal to the by-name spelling

#### Scenario: A key whose inner aggregate is ungrained
- **WHEN** a query over `[orders.region]` selects `sum(orders.amount, partition_by=sum(orders.amount))`
- **THEN** the inner aggregate takes the query grain, the key is determined, and each region carries the total over the regions sharing its own total — EU 80 and US 130 — by executed values

#### Scenario: Filter and order positions
- **WHEN** the query over `[orders.region, orders.city]` with the measure `sum(orders.amount)` filters `sum(orders.amount, partition_by=lower(orders.city)) > 60`, and separately orders by `sum(orders.amount, partition_by=lower(orders.city))` descending then by `orders.city`
- **THEN** the filter keeps exactly Berlin, berlin and NYC with their unfiltered `sum(orders.amount)` values, and the order lists NYC first, then the two berlin cities, then the two paris cities, equal row for row to the by-name spelling; neither query has a column for the key

#### Scenario: A sibling never observes the key
- **WHEN** a query over `[orders.region, orders.city]` with the measures `sum(orders.amount)` and `count(orders.*)` adds `sum(orders.amount, partition_by=lower(orders.city))`, with the population named and again omitted
- **THEN** the rows, the sibling values, the row count and the response's columns and metadata are those of the query without it, plus the one added measure column

#### Scenario: A field pinned over a to-one hop
- **WHEN** a query over `[orders.customers.id]` selects `sum(orders.amount, partition_by=orders.customers.region)`
- **THEN** it returns 1 → 140, 2 → 70 and 3 → 140, equal to the by-name spelling

#### Scenario: A pinned key across an untrusted hop on violating data
- **WHEN** the `customers` table holds a second row for customer 1 with another region, the relationship from `orders` is not trusted, and a query over `[orders.customer_id]` selects `sum(orders.amount, partition_by=orders.customers.region)`
- **THEN** under the default mode each `orders.customer_id` appears in exactly one row and no order's amount is counted twice; under `to_many_handling: "error"` the query fails with the typed untrusted-relationship error; with the relationship marked trusted it returns the by-name spelling's values on clean data

#### Scenario: A calendar-coarser bucket
- **WHEN** a query over `[orders.region]` with the time dimension `orders.created_at` at month selects `sum(orders.amount, partition_by=date_trunc('year', orders.created_at))`
- **THEN** every 2025 row carries 150 and the 2024-12 row 60, equal to the by-name spelling; with `date_trunc('week', orders.created_at)` as the key it fails with the partition-key error naming the bucket

#### Scenario: A calendar-coarser bucket on the time spine
- **WHEN** the same measure runs over the time spine at month from 2024-11 through 2025-03
- **THEN** 2024-11, which has no orders, carries 60, its year's total, and every other month carries its year's total as above

#### Scenario: A finer key in the re-aggregation operand position
- **WHEN** a query over `[orders.region]` selects `avg(sum(orders.amount, partition_by=[orders.region, BAND45]))`
- **THEN** it returns EU 40 and US 65

#### Scenario: A cross-dataset aggregate
- **WHEN** a query over `[orders.customers.region]` selects `sum(customers.spend, partition_by=lower(customers.region))`, with the mode omitted and again under `"error"`
- **THEN** it returns North 400 and South 200 in both runs, equal to the by-name spelling

#### Scenario: A cross-dataset key unattributable from the home
- **WHEN** a query over `[orders.city]` selects `sum(customers.spend, partition_by=lower(orders.city))`
- **THEN** with the mode omitted it returns the by-name spelling's associated values, and under `"error"` it fails with the typed partition-key error naming the key, as the by-name spelling does

#### Scenario: An undetermined key keeps its error
- **WHEN** a query over `[orders.region]` selects `sum(orders.amount, partition_by=upper(orders.city))`, or `sum(orders.amount, partition_by=BAND45)`
- **THEN** each fails at plan time with the partition-key error naming the key and the remedy of adding it as a (computed) dimension, never with an internal join-back failure

#### Scenario: A re-aggregation partitioned by its own operand
- **WHEN** a query over `[orders.region]` on orders created EU 2024-01-05 10:00 and 2024-01-20 11:00, US
  2024-02-10 12:00 and 2024-02-25 09:00, and NULL region 2024-03-15 08:00 selects
  `max(min(orders.created_at, partition_by=orders.region), partition_by=min(orders.created_at, partition_by=orders.region))`
- **THEN** it returns EU 2024-01-05 10:00, US 2024-02-10 12:00 and the NULL region 2024-03-15 08:00 on SQLite and
  DuckDB, equal to the by-name spelling, and the same values when it is consumed in a measure-typed filter, as an
  order key, or as the value of a computed dimension

#### Scenario: A re-aggregation partitioned by a transform
- **WHEN** a query with a month time dimension on `orders.order_date`, over one order per month (2024-03 10,
  2024-04 20, 2025-03 30, 2025-04 40) and a fiscal year starting in April, selects
  `max(sum(orders.amount), partition_by=time_shift(sum(orders.amount), -1, 'fiscal_year'))`
- **THEN** it returns 20, 20, 30 and 40 on SQLite and DuckDB: the two months with no prior-year value share their
  maximum

#### Scenario: An aggregate key the query grain does not determine keeps its error in every position
- **WHEN** a query over `[orders.region]` consumes
  `sum(orders.amount, partition_by=sum(orders.amount, partition_by=orders.status))` as a measure, as an order key or
  as a transform input, or selects
  `max(sum(orders.amount, partition_by=orders.city), partition_by=sum(orders.amount, partition_by=orders.status))`
- **THEN** each fails at plan time with the typed partition-key error naming the key, never an internal error

#### Scenario: A key aggregate carrying its own attached parameter
- **WHEN** a query over `[orders.region]`, on an `orders` table holding North ok 45, North ok 20, North new 20,
  North ok 20, South new 25, South ok 25 and South ok 60 (region, status, amount), names the key
  `K = weighted_avg(orders.amount, weight=sum(orders.amount, partition_by=orders.status), partition_by=orders.region)`
  and selects `sum(orders.amount, partition_by=K)`, and separately
  `weighted_avg(orders.amount, weight=sum(orders.amount, partition_by=K))`
- **THEN** the first returns North 105 and South 110 and the second North 105/4 and South 110/3 on SQLite and DuckDB —
  `K` is North 15350/555 and South 15575/385, so each region keeps its own partition — and the same values when `K` is
  spelled without its own `partition_by=`, taking the query grain

#### Scenario: A key aggregate carrying its own parameter in every consumer position
- **WHEN** the same query over `[orders.region]` with the measure `count(orders.*)` filters
  `sum(orders.amount, partition_by=K) > 107`, separately orders by `sum(orders.amount, partition_by=K)` descending,
  separately filters `weighted_avg(orders.amount, weight=sum(orders.amount, partition_by=K)) > 30`, separately selects
  `K` and `sum(orders.amount, partition_by=K)` as two measures, and separately declares `K` as a computed dimension
  beside each of these
- **THEN** each filter keeps only South with `count(orders.*)` 3, the order lists South then North, the two measures
  return `K` North 15350/555 and South 15575/385 beside North 105 and South 110, and declaring `K` as a computed
  dimension changes none of these values

#### Scenario: A key aggregate carrying its own parameter inside an expression key
- **WHEN** the same query over `[orders.region]` selects
  `sum(orders.amount, partition_by=CASE WHEN K > 20 THEN 1 ELSE 0 END)`
- **THEN** both regions fall in one partition and it returns North 215 and South 215 on SQLite and DuckDB

#### Scenario: A key aggregate at exactly the query grain computes in the reading plan
- **WHEN** the same query over `[orders.region]` selects `K` alone
- **THEN** it returns North 15350/555 and South 15575/385, computed in the plan that reads it with no separate producer
  for it, its SQL unchanged

#### Scenario: A key aggregate carrying its own parameter the query grain does not determine keeps its error
- **WHEN** the same `orders` table is queried over `[orders.status]` selecting `sum(orders.amount, partition_by=K)`
- **THEN** it fails at plan time with the typed partition-key error naming `K`, never an internal error
