## MODIFIED Requirements

### Requirement: A dataset as a partition key is its row identity

A `partition_by=` key of an aggregation or of a rank-family transform written `D.*`, or `A.<route>.*` reaching dataset `D`, SHALL stand for `D`'s **row identity**: the fields of its primary key, else of a key unique by construction (a grouped stage's complete grain), each reached by the same path as `D`; a composite key SHALL stand for all of its fields. Grain, attribution and association SHALL treat these keys exactly as the same fields written out. A key written `D` or `A.<route>` that is no name the query declares, no model-scoped metric and no field, and that names a dataset or reaches one, SHALL be read as its star form, and the response SHALL carry one `DATASET_PARTITION_KEY` normalization warning naming the written key and its star form. A dataset key whose dataset has no row identity — no primary key and no key unique by construction, a unique key never standing in — SHALL fail with `PartitionKeyWithoutPrimaryKeyError` naming the dataset as the query spells it (a stage by its own name, never an internal one) and suggesting declaring `primary_key` on it; a keyless dataset's other uses SHALL behave as before.

#### Scenario: A dataset key equals its primary key
- **WHEN** `partsupp` (primary key `part_key`, `supp_key`) has a relationship to `part` (primary key `part_key`), and a query with `population: "partsupp"` grouped by `part.manufacturer` measures `avg(min(partsupp.supply_cost, partition_by=part.*))`
- **THEN** it returns the same rows and values as the same query with `partition_by=partsupp.part_key`

#### Scenario: A dataset key through a path
- **WHEN** `lineitem` has a relationship to `part`, and a query with `population: "lineitem"` grouped by `lineitem.ship_mode` measures `avg(max(lineitem.quantity, partition_by=lineitem.part.*))`
- **THEN** it returns the same rows and values as the same query with `partition_by=lineitem.part.part_key`

#### Scenario: A composite primary key stands for all its fields
- **WHEN** `lineitem` has a relationship to `partsupp`, and a query with `population: "lineitem"` grouped by `lineitem.ship_mode` measures `avg(count(lineitem.*, partition_by=lineitem.partsupp.*))`
- **THEN** it returns the same rows and values as the same query with `partition_by=[lineitem.partsupp.part_key, lineitem.partsupp.supp_key]`

#### Scenario: A rank-family transform takes a dataset key
- **WHEN** a query with `population: "lineitem"` grouped by `lineitem.part.part_key` and `lineitem.ship_mode` measures `rank(sum(lineitem.quantity), partition_by=lineitem.part.*, direction='desc')`
- **THEN** it returns the same rows and values as the same query with `partition_by=lineitem.part.part_key`

#### Scenario: A bare dataset key is read as its star form
- **WHEN** the queries of "A dataset key equals its primary key" and "A dataset key through a path" are written with `partition_by=part` and `partition_by=lineitem.part`
- **THEN** each returns the rows of its star form, and its response carries one `DATASET_PARTITION_KEY` warning naming the written key and its star form

#### Scenario: A keyless dataset is refused as a key
- **WHEN** `orders` has a relationship to `notes`, which declares no primary key, and a query measures `sum(orders.amount, partition_by=orders.notes.*)`
- **THEN** it fails with `PartitionKeyWithoutPrimaryKeyError` naming `notes` and suggesting declaring `primary_key` on it

#### Scenario: A stage grouped by one dimension is a dataset key
- **WHEN** stage `s1` (population `lineitem`) groups by `lineitem.ship_mode` alone with `sum(lineitem.quantity)` aliased `qty`, and the next stage (population `s1`) measures `avg(max(s1.qty, partition_by=s1.*))`
- **THEN** it returns the same value as the same stage written with `partition_by=s1.ship_mode`, exactly as a stage grouped by two dimensions does with `partition_by=s1.*`

#### Scenario: A unique key is no row identity
- **WHEN** a dataset declares a unique key and no primary key, and a query writes it as `partition_by=D.*`
- **THEN** it fails with `PartitionKeyWithoutPrimaryKeyError` naming the dataset

#### Scenario: A keyless stage is named as the query spells it
- **WHEN** a raw-row stage `s1` is written as `partition_by=s1.*` by the next stage
- **THEN** it fails with `PartitionKeyWithoutPrimaryKeyError` whose message names `s1` and no internal stage name

### Requirement: A relative partition_by is the context grain with keys added or removed

An aggregation's `partition_by=` SHALL accept a **relative** value, `plus(k, …)` or `except(k, …)`, naming at least one key, as its whole value. Its grain SHALL be the aggregation's **context grain** — the grain of the nearest enclosing aggregation, skipping a `first` / `last` over an aggregate whose grain is its operand's, else the query's dimensions — with the keys added (`plus`) or removed (`except`). A transform or window between the aggregation and the enclosing aggregation SHALL NOT change the context grain. Keys SHALL be matched against the context grain as bound keys: names and aliases resolved, paths canonical, `D.*` standing for `D`'s row identity (› A dataset as a partition key is its row identity), and a time field standing for each of its buckets; `except` SHALL remove exactly the members it matches, never a member they merely determine. A `plus` key already in the context grain, or an `except` key absent from it, SHALL change nothing, and every key SHALL still bind as a reference. An ungrained aggregation SHALL keep the query's dimensions as its grain.

A relative aggregation SHALL be exactly the aggregation partitioned by the grain it resolves to: the same values, one computation of the two, every position rule applied to the resolved grain. Its result name SHALL derive from the written text. A dataset metric written with a relative `partition_by=` SHALL be stored as written, SHALL fail at save time when a key does not bind against its dataset, and SHALL resolve in each query that reads it.

#### Scenario: Plus is the query grain plus the key
- **WHEN** on the spine seed a query with the time dimension `orders.order_date` at month selects `avg(sum(orders.amount, partition_by=plus(orders.customer_id)))`
- **THEN** January reads 75 and February 70, the same values and SQL producer as `avg(sum(orders.amount, partition_by=[date_trunc('month', orders.order_date), orders.customer_id]))`

#### Scenario: Except is the query grain minus the key
- **WHEN** a query by `customers.region` with the time dimension `orders.order_date` at month selects `sum(orders.amount, partition_by=except(orders.order_date))`
- **THEN** every N row reads 170 and the S row 50, as `sum(orders.amount, partition_by=[customers.region])` does

#### Scenario: An except key the query does not group by is ignored
- **WHEN** a query by `customers.region` only selects `sum(orders.amount, partition_by=except(orders.order_date))`
- **THEN** N reads 170 and S 50, as `sum(orders.amount)` does

#### Scenario: A time field removes each of its buckets, a bucket only itself
- **WHEN** on the spine seed with an added order (4, customer 1, 2024-12-20, 5) a query with time dimensions `orders.order_date` at year and at month selects `sum(orders.amount, partition_by=except(orders.order_date))` and `sum(orders.amount, partition_by=except(date_trunc('month', orders.order_date)))`
- **THEN** the first reads 225 on every row; the second reads 5 on the 2024 row and 220 on each 2025 row

#### Scenario: A key not in the context grain is not removed by determination
- **WHEN** a query by `orders.customers.id` and `customers.region` selects `sum(orders.amount, partition_by=except(orders.customers.id))`
- **THEN** each row reads its region's total, `customers.region` kept though `customers.id` determines it

#### Scenario: A relative inner composes with a relative outer
- **WHEN** a query by `customers.region` selects `max(avg(sum(orders.amount, partition_by=plus(orders.customer_id)), partition_by=plus(orders.order_date)))`
- **THEN** N reads 100 and S 50, the same values as `max(avg(sum(orders.amount, partition_by=[customers.region, orders.order_date, orders.customer_id]), partition_by=[customers.region, orders.order_date]))`

#### Scenario: A first or last typed by its operand is skipped
- **WHEN** a query by `customers.region` with the time dimension `orders.order_date` at month selects `sum(last(sum(orders.amount, partition_by=plus(orders.customer_id))))`
- **THEN** it executes with the inner grain `{region, month, customer_id}` — the context the outer `sum` gives, the `last` between them skipped — reading as the absolute spelling of that grain does

#### Scenario: A saved relative metric adapts to each query
- **WHEN** the dataset `orders` saves the metric `avg_per_customer` as `avg(sum(amount, partition_by=plus(customer_id)))`, and queries read `orders.avg_per_customer` by `orders.order_date` month, by `customers.region`, and with no dimensions
- **THEN** they read January 75 and February 70; N 170 and S 50; and 110

#### Scenario: A saved relative metric with an unknown key is refused at save time
- **WHEN** a dataset metric is saved as `sum(amount, partition_by=plus(no_such_field))`
- **THEN** the save fails with the unknown-reference error naming `no_such_field`

#### Scenario: Plus in measure position follows the measure rule
- **WHEN** a query by `customers.region` selects `sum(orders.amount, partition_by=plus(orders.customer_id))` as a measure
- **THEN** it fails with the partition-key error its absolute twin `partition_by=[customers.region, orders.customer_id]` raises

#### Scenario: Malformed relative values are refused
- **WHEN** a query selects an aggregation whose `partition_by=` is `[customers.region, plus(orders.customer_id)]`, `plus(except(orders.order_date))`, or `plus()`
- **THEN** each fails before any SQL runs with a typed error naming the relative form and the remedy

#### Scenario: A relative grain in top-level dimension position is refused
- **WHEN** a query lists the dimension `{"field": "sum(orders.amount, partition_by=plus(orders.customer_id))", "alias": "c"}`
- **THEN** it fails with the explicit-grain error a dimension aggregate without `partition_by=` raises

#### Scenario: A relative grain inside an explicitly grained dimension aggregate resolves
- **WHEN** a query by `orders.customer_id` lists the dimension `{"field": "max(sum(orders.amount, partition_by=plus(orders.order_date)), partition_by=[orders.customer_id])", "alias": "best_day"}` and selects `count(orders.*)`
- **THEN** customer 1 reads `best_day` 100 and customer 2 reads 50

#### Scenario: Relative forms compose with the other aggregation arguments
- **WHEN** a query by month selects `sum(orders.amount, partition_by=except(orders.order_date), window='60d')`, `sum(orders.amount, partition_by=except(orders.order_date)) FILTER (WHERE orders.amount > 60)`, a custom aggregation with `partition_by=except(orders.order_date)`, and `sum(sum(orders.amount, partition_by=plus(orders.customer_id)), window='2m')`
- **THEN** each reads what its absolute twin reads
