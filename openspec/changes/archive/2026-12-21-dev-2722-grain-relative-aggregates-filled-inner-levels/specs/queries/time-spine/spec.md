## ADDED Requirements

### Requirement: A filled spine member

A time-spine bucket (`date_trunc('<unit>', time_spine.timestamp)`, or `time_spine.timestamp` read at a spine time dimension's granularity) that is a member of a re-aggregation operand's grain finer than its consumer SHALL be filled (`queries/partitioned-aggregates` › A filled inner level crosses its fill set with the other keys' tuples), its fill set every bucket in range. Its range SHALL follow `Spine bounds decide which buckets exist`, in any query, with or without spine time dimensions: a frame bound on `time_spine.timestamp` — a spine time dimension's `date_range` or a conjunctive comparison filter — SHALL be required from below, else the query SHALL fail with the typed missing-lower-bound error; without a stated upper bound the range SHALL end with the period containing now at the finest granularity among the spine time dimensions and filled spine members; and the bounds SHALL restrict the rows of every home like a field filter. A frame-bound filter on `time_spine.timestamp` SHALL be accepted in a query without spine time dimensions when it bounds a filled spine member. A moved frame (`time_shift`) SHALL move the fill range with it. A filled spine member SHALL never add a query row; in a spine query the query's buckets are still the spine time dimensions'.

#### Scenario: Average daily revenue per region, empty days as zero
- **WHEN** on the spine seed a query by `customers.region` filtered to `time_spine.timestamp >= '2025-01-01'` and `time_spine.timestamp < '2025-02-01'` selects `avg(coalesce(sum(orders.amount, partition_by=plus(date_trunc('day', time_spine.timestamp))), 0))` and `avg(sum(orders.amount, partition_by=plus(date_trunc('day', time_spine.timestamp))))`
- **THEN** the rows are N (100/31, 100) and S (50/31, 50); region E, with no order in range, is no row

#### Scenario: A filled spine member needs a lower bound
- **WHEN** the same query has no bound on `time_spine.timestamp`
- **THEN** it fails with the typed missing-lower-bound error before any SQL runs

#### Scenario: The upper bound defaults to the current bucket at the filled granularity
- **WHEN** the engine clock reads 2025-02-10 12:00 and the query is bounded only by `time_spine.timestamp >= '2025-02-01'`
- **THEN** N reads 7.0: February's 70 over the ten days Feb 1–10

#### Scenario: Days inside a spine month
- **WHEN** a query with the spine time dimension at month and `date_range: ["2025-01-01", "2025-03-31"]` selects `avg(coalesce(sum(orders.amount, partition_by=plus(date_trunc('day', time_spine.timestamp))), 0))`
- **THEN** January reads 150/31, February 70/28 and March 0: each month averages over its own days only, never over another month's

#### Scenario: The biggest daily drop
- **WHEN** a query by `customers.region` bounded to January on the spine selects `max(-change(coalesce(sum(orders.amount, partition_by=plus(date_trunc('day', time_spine.timestamp))), 0)))` and `max(LAG(coalesce(sum(orders.amount, partition_by=plus(date_trunc('day', time_spine.timestamp))), 0)) OVER (PARTITION BY except(time_spine.timestamp) ORDER BY date_trunc('day', time_spine.timestamp)) - coalesce(sum(orders.amount, partition_by=plus(date_trunc('day', time_spine.timestamp))), 0))`
- **THEN** both read N 100 and S 50: each region's order day is followed by a filled day of 0

#### Scenario: A shift over a filled level reaches outside the bounds
- **WHEN** a query by `customers.region` bounded to `time_spine.timestamp >= '2025-01-11'` and `< '2025-02-01'` selects `max(time_shift(coalesce(sum(orders.amount, partition_by=plus(date_trunc('day', time_spine.timestamp))), 0), -1))`
- **THEN** N reads 100 — January 11 reads January 10, outside the bounds — and S 50

#### Scenario: A streak over filled days
- **WHEN** a query by `customers.region` bounded to January on the spine selects `max(consecutive_periods(coalesce(sum(orders.amount, partition_by=plus(date_trunc('day', time_spine.timestamp))), 0) = 0))`
- **THEN** N reads 21 (January 11–31) and S 19 (January 1–19): every filled day is a period, and an order day breaks the run
