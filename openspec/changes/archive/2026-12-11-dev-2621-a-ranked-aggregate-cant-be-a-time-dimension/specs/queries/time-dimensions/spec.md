## MODIFIED Requirements

### Requirement: A time bucket of an attached value behaves as a column's in every time position

A time dimension whose field reads attached values (› Time dimensions accept row-level expressions) SHALL behave in every time position exactly as a time dimension on a column holding the field's per-row values: it is a grain member and a time axis like any other; its `date_range` and frame bounds restrict the home rows whose value falls in the range and `whole_periods_only` snaps them; time-ordered transforms (`cumsum`, `lag`, `lead`, `time_shift`, `change`, `change_pct`, `consecutive_periods`) and `window=` aggregations use it as their axis; a ranked aggregation's default ranking key reads its per-row value, judged by `queries/semantics` › Home dataset (Axiom 2.4) like any ranking key — except a ranked aggregation the value contains, for which it is no candidate (`aggregations/functional-form` › Default ranking key); the same bucket text in a filter, an order key or a measure is the projected bucket; and a downstream stage sees it as a temporal column carrying the bucket granularity, re-bucketable under the existing nesting rule. A bucket's recorded granularity and time zone SHALL be part of its operand's type: a value-picking aggregation (`min`, `max`, `first`, `last`) keeps its input's, any other aggregate is unbucketed, and the re-bucketing and zone checks SHALL read that type, never the aggregate's interior. A time-ordered transform inside the time dimension whose axis would be that time dimension itself SHALL fail with the time-axis typed error of `queries/semantics` › Transforms are typed (11.3).

#### Scenario: Cohort month
- **WHEN** a query on `orders` has `time_dimensions=[{"field": "min(orders.ordered_at, partition_by=orders.customer_id)", "granularity": "month", "alias": "cohort"}]` and the measure `sum(orders.amount)`
- **THEN** each row is one cohort month — the month of each customer's first order — with the amount of every order of the customers in it, by hand-computed executed values on SQLite and DuckDB

#### Scenario: Cohort month as a computed dimension
- **WHEN** the cohort query instead has `dimensions=[{"field": "date_trunc('month', min(orders.ordered_at, partition_by=orders.customer_id))", "alias": "cohort"}]`
- **THEN** it returns the same rows, by hand-computed executed values on SQLite and DuckDB

#### Scenario: Bucket of an attached value inside an expression dimension
- **WHEN** a computed dimension is `coalesce(date_trunc('month', min(orders.ordered_at, partition_by=orders.customer_id)), orders.ordered_at)`
- **THEN** it groups by the cohort month, by executed values

#### Scenario: Time-ordered transforms over the cohort axis
- **WHEN** the cohort query also selects `cumsum(sum(orders.amount))`, `change(sum(orders.amount))` and `time_shift(sum(orders.amount), -1)`
- **THEN** each steps along the cohort months, by hand-computed executed values

#### Scenario: Rolling window over the cohort axis
- **WHEN** the cohort query selects `sum(orders.amount, window='3m')`
- **THEN** each cohort month sums the orders whose cohort falls in that month or the two before it, by hand-computed executed values

#### Scenario: Date range and whole periods on the cohort
- **WHEN** the cohort time dimension carries `date_range` `["2024-01-01", "2024-01-31"]`, and separately `["2024-01-05", "2024-02-20"]` with `whole_periods_only`
- **THEN** only orders whose cohort timestamp falls in the (snapped) range are counted, by hand-computed executed values

#### Scenario: Cohort by order month
- **WHEN** a query has the cohort time dimension and the time dimension `orders.ordered_at` at `month`
- **THEN** each row is one (cohort month, order month) cell with its orders' amount, by hand-computed executed values; with `main_time_dimension` set to the cohort, `cumsum(sum(orders.amount))` steps along the cohort within each order month

#### Scenario: The cohort bucket reused in other positions
- **WHEN** the cohort query also filters on `date_trunc('month', min(orders.ordered_at, partition_by=orders.customer_id)) >= '2024-02-01'` and orders by the same bucket
- **THEN** the filter and the order key read the projected cohort bucket, by executed values

#### Scenario: Cohort beside the time spine
- **WHEN** a spine query buckets `time_spine.timestamp` at `month` over a bounded range and has the computed dimension `date_trunc('month', min(orders.ordered_at, partition_by=orders.customer_id))`
- **THEN** each (cohort month, spine month) cell carries its orders' amount and every other cell the empty value, by executed values

#### Scenario: Downstream stage re-buckets the cohort
- **WHEN** an inner stage projects the cohort time dimension at `month` with a revenue sum, and an outer stage buckets that column at `year`, respectively at `day`
- **THEN** the `year` query sums the monthly revenue per year, and the `day` query fails with the typed re-bucketing error naming `month` and `day`

#### Scenario: A value-picking aggregate keeps its input's bucket
- **WHEN** an inner stage buckets `orders.ordered_at` at `month` with `orders.customer_id` as a dimension, and an outer stage buckets `min(s1.ordered_at, partition_by=s1.customer_id)` at `year`, respectively at `day`
- **THEN** the `year` query executes, and the `day` query fails with the typed re-bucketing error naming `month` and `day`

#### Scenario: Cohort under a query time zone
- **WHEN** a query with a query time zone buckets the cohort at `month`
- **THEN** each customer's cohort is the month of its first order's wall-clock time in the query zone, by hand-computed executed values

#### Scenario: Ranking by an explicit key per cohort
- **WHEN** the cohort query selects `last(orders.amount, orders.ordered_at)`
- **THEN** each cohort month returns the amount of its latest order, by hand-computed executed values

#### Scenario: Default ranking key the ranked home does not determine
- **WHEN** the cohort query selects `last(customers.spend)` with no ranking argument, the cohort value's grain member `orders.customer_id` being one the `customers` home does not determine
- **THEN** the cohort value is no default-key candidate and the key resolves to the `customers` home's own default time dimension, exactly as for a row-level time dimension the home does not determine

#### Scenario: Time-ordered transform as its own axis
- **WHEN** the only time dimension is `time_shift(min(orders.ordered_at, partition_by=orders.customer_id), 1)` at `month`
- **THEN** planning fails with the time-axis typed error, and no SQL is generated

#### Scenario: A ranked cohort is no default ranking key of itself
- **WHEN** a query on `orders` has `time_dimensions=[{"field": "first(orders.ordered_at, partition_by=orders.customer_id)", "granularity": "month", "alias": "cohort"}]` and the measure `sum(orders.amount)`
- **THEN** it returns the rows of the cohort-month query (› Cohort month), by executed values on SQLite and DuckDB
