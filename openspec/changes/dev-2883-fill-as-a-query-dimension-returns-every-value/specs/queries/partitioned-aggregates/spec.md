## MODIFIED Requirements

### Requirement: A filled inner level crosses its fill set with the other keys' tuples

A member of a re-aggregation operand's grain that is finer than its consumer SHALL be **filled** when it is a time-spine bucket (`queries/time-spine` › A filled spine member) or is written `fill(k, V)` or `fill(k)` (`fill(k)` ≡ `fill(k, k)`). The operand's cells SHALL then be its own cells together with every value of the member's fill set crossed with the tuples of the other members, a coarser bucket of the filled member's column derived from it, never crossed; several filled members SHALL cross all their fill sets. A filled cell with no rows SHALL take the inner aggregation's empty value — 0 for the count family, `[]` for `collect`, NULL otherwise — and every transform or window inside the operand SHALL evaluate over the filled cells. Filled cells SHALL change the outer aggregation's values, never the query's rows: the query's row supply SHALL be the unfilled operand's.

`k` SHALL be any row-level expression with a home dataset, and `fill(k)` SHALL take `k`'s own values over that dataset's rows. `fill(k, V)` SHALL take its fill set from `V`, a field reference on a dataset or a query stage, or `k` itself: the distinct non-NULL values of `V` over its dataset's rows that the query's field filters reading that dataset, directly or over its to-one hops, keep, a filter on any other dataset never restricting it. A value SHALL match a cell by SLayer's typed equality of the two values, each read in the query's zone; when `k` is a time bucket, `V`'s values SHALL be bucketed to `k`'s granularity. A fact row whose `k` is NULL SHALL keep its own cell. `V` incomparable with `k`, and a `k` that is aggregate-valued or has no home dataset, SHALL fail at plan time with a typed error. `fill` anywhere other than a member finer than its consumer in a re-aggregation operand or a query dimension (`queries/population` › A filled dimension lists every value of its fill set as a row) SHALL fail with a typed error naming a filled dimension and `population` as remedies.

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
- **WHEN** a query by `orders.customer_id` selects `sum(orders.amount, partition_by=[fill(orders.customer_id, customers.id)])`, and another selects `rank(sum(orders.amount), partition_by=[fill(orders.customer_id)])`
- **THEN** both fail with the typed error naming a filled dimension and `population` as remedies

#### Scenario: A fill is the same under every to_many_handling mode
- **WHEN** the customers fill query runs with `to_many_handling` omitted and set to `error`
- **THEN** both return the same rows and values

#### Scenario: An inner level filled from its own values
- **WHEN** on the spine seed a query with the time dimension `orders.order_date` at month selects `avg(coalesce(sum(orders.amount, partition_by=plus(fill(orders.customer_id))), 0))`
- **THEN** January reads 75 and February 35: customer 2, an order customer, counts as 0 in February, and customer 3, who has no order, is no cell

#### Scenario: An expression key on an inner level
- **WHEN** the same query fills `plus(fill(orders.customer_id * 10))`, and another fills `plus(fill(count(orders.*, partition_by=[orders.customer_id])))`
- **THEN** the first reads 75 and 35, and the second fails before any SQL runs with the typed error naming the aggregate-valued key
