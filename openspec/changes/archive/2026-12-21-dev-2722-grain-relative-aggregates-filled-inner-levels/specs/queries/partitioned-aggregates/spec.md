## ADDED Requirements

### Requirement: A relative partition_by is the context grain with keys added or removed

An aggregation's `partition_by=` SHALL accept a **relative** value, `plus(k, …)` or `except(k, …)`, naming at least one key, as its whole value. Its grain SHALL be the aggregation's **context grain** — the grain of the nearest enclosing aggregation, skipping a `first` / `last` over an aggregate whose grain is its operand's, else the query's dimensions — with the keys added (`plus`) or removed (`except`). A transform or window between the aggregation and the enclosing aggregation SHALL NOT change the context grain. Keys SHALL be matched against the context grain as bound keys: names and aliases resolved, paths canonical, `D.*` standing for `D`'s primary key, and a time field standing for each of its buckets; `except` SHALL remove exactly the members it matches, never a member they merely determine. A `plus` key already in the context grain, or an `except` key absent from it, SHALL change nothing, and every key SHALL still bind as a reference. An ungrained aggregation SHALL keep the query's dimensions as its grain.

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

### Requirement: An inner level may be a finer time bucket

A re-aggregation operand's partition key, written absolutely or through `plus`, SHALL be accepted when it is a time bucket that is not one of the query's time dimensions, a bucket finer than the query's bucket on the same column included; the operand SHALL be grouped on that bucket. Every other position SHALL keep refusing such a key.

#### Scenario: Average daily revenue per month
- **WHEN** a query with the time dimension `orders.order_date` at month selects `avg(sum(orders.amount, partition_by=plus(date_trunc('day', orders.order_date))))`
- **THEN** January reads 75 and February 70, as `avg(sum(orders.amount, partition_by=[date_trunc('month', orders.order_date), date_trunc('day', orders.order_date)]))` does

#### Scenario: A finer bucket outside an operand stays refused
- **WHEN** a query by month on `orders.order_date` selects `sum(orders.amount, partition_by=date_trunc('day', orders.order_date))` as a measure, as a filter and as an order key
- **THEN** each fails with the partition-key error naming the bucket

### Requirement: A filled inner level crosses its fill set with the other keys' tuples

A member of a re-aggregation operand's grain that is finer than its consumer SHALL be **filled** when it is a time-spine bucket (`queries/time-spine` › A filled spine member) or is written `fill(k, V)`. The operand's cells SHALL then be every value of the member's fill set crossed with the tuples of the other members, a coarser bucket of the filled member's column derived from it, never crossed; several filled members SHALL cross all their fill sets. A filled cell with no rows SHALL take the inner aggregation's empty value — 0 for the count family, `[]` for `collect`, NULL otherwise — and every transform or window inside the operand SHALL evaluate over the filled cells. Filled cells SHALL change the outer aggregation's values, never the query's rows: the query's row supply SHALL be the unfilled operand's.

`fill(k, V)` SHALL take its fill set from `V`, a field reference on a dataset or a query stage: the distinct non-NULL values of `V` over its dataset's rows that the query's field filters reading that dataset, directly or over its to-one hops, keep, a filter on any other dataset never restricting it. A value SHALL match a cell by SLayer's typed equality of the two values, each read in the query's zone; when `k` is a time bucket, `V`'s values SHALL be bucketed to `k`'s granularity. A fact row whose `k` is NULL SHALL keep its own cell. `V` incomparable with `k` SHALL fail at plan time with a typed error. `fill` anywhere other than a member finer than its consumer in a re-aggregation operand SHALL fail with a typed error naming `population` and a spine time dimension as remedies.

#### Scenario: Customers without orders count as zero
- **WHEN** on the spine seed a query with the time dimension `orders.order_date` at month selects `avg(coalesce(sum(orders.amount, partition_by=plus(fill(orders.customer_id, customers.id))), 0))`
- **THEN** January reads 50 and February 70/3, customers 2 and 3 counted as 0 in February

#### Scenario: Weekdays from a stage
- **WHEN** a query list's stage `weekdays` lists `calendar.date` over `calendar` filtered to `EXTRACT(DAYOFWEEK FROM calendar.date) <= 5` and `calendar.date in '2025-01'`, and the main query by `customers.region` filtered to `orders.order_date in '2025-01'` selects `avg(coalesce(sum(orders.amount, partition_by=plus(fill(orders.order_date, weekdays.date))), 0))`
- **THEN** N reads 100/23 and S 50/23, the orders filter leaving the 23 weekdays of January in place

#### Scenario: A filled cell takes the empty value
- **WHEN** the customers fill selects, by month, `avg(sum(orders.amount, partition_by=plus(fill(orders.customer_id, customers.id))))`, `avg(count(orders.*, partition_by=plus(fill(orders.customer_id, customers.id))))` and `avg(count_distinct(orders.id, partition_by=plus(fill(orders.customer_id, customers.id))))`
- **THEN** February reads 70, 1/3 and 1/3: a filled `sum` is NULL and `avg` skips it, a filled count is 0

#### Scenario: A fill never adds a query row
- **WHEN** the customers fill query groups by `customers.region` instead of month
- **THEN** the rows are N and S only: region E's customer fills cells inside N's and S's operand, but supplies no row

#### Scenario: A time-bucket key buckets its fill values
- **WHEN** a query by `customers.region` filtered to `orders.order_date in '2025-01'` selects `avg(coalesce(sum(orders.amount, partition_by=plus(fill(date_trunc('week', orders.order_date), calendar.date))), 0))` with `calendar.date` restricted to January by a filter
- **THEN** each region averages over the five ISO weeks January's days fall in, one cell per week, never one per day: N reads 20 and S 10

#### Scenario: Matching a TIMESTAMP key with DATE values
- **WHEN** a dataset's TIMESTAMP field bucketed by day is filled from a DATE field, once without a time zone and once with `time_zone` set
- **THEN** each day value meets the bucket starting at its midnight in the query's zone, and no day is counted twice

#### Scenario: Incomparable fill values are refused
- **WHEN** a query selects `avg(sum(orders.amount, partition_by=plus(fill(orders.customer_id, calendar.date))))`
- **THEN** it fails before any SQL runs with a typed error naming both types

#### Scenario: A fill outside an inner level is refused
- **WHEN** a query by `orders.customer_id` selects `sum(orders.amount, partition_by=[fill(orders.customer_id, customers.id)])`, and another lists `fill(orders.customer_id, customers.id)` as a dimension
- **THEN** both fail with the typed error naming `population` as the remedy

#### Scenario: A fill is the same under every to_many_handling mode
- **WHEN** the customers fill query runs with `to_many_handling` omitted and set to `error`
- **THEN** both return the same rows and values
