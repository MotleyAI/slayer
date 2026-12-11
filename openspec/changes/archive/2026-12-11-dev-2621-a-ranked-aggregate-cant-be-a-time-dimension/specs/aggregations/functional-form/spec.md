## MODIFIED Requirements

### Requirement: Default ranking key
A ranked `first` / `last` aggregation over rows without an explicit ranking key SHALL
rank its home's rows by,
in order: the first entry of the query's `dimensions` (in projection order) that is
row-level and types DATE or TIMESTAMP — a column or a computed dimension, never a
granularity bucket, which ties every row of a cell; else the first time dimension's un-truncated source, column or
expression; else the model's default time dimension; else it SHALL fail with the
existing ranking-key resolution error. The query is the one the aggregation is a
measure of — each stage its own — whatever the aggregation's `partition_by=`,
`window=`, `time_shift` or nesting inside another aggregation. A cross-model
aggregation SHALL read each candidate in its home's coordinates, skipping one its home
does not determine, and fall back to its home model's default time dimension. A default
candidate whose value contains the ranked aggregation itself, at any depth, is no
candidate — it would rank the aggregation by its own value — and the next one is tried;
an explicit ranking key stays governed by › Positional parameters fold onto declared
parameter order. A ranked
aggregation over an aggregate operand without an explicit ranking key SHALL rank the
operand's cells by the query's active time bucket (each stage its own); when that bucket
is not a member of the operand's grain, or the query has no time dimension, it SHALL
fail at plan time with a `TimeAxisError`. A defaulted key is dropped from the grain like
an explicit one (`queries/semantics` › A ranked aggregation's grain drops its ranking
key).

#### Scenario: A temporal computed dimension is the default ranking key
- **WHEN** a query groups by the computed dimension `coalesce(shipped_at, created_at)`
  (typed TIMESTAMP) and a month time dimension on `created_at`, and selects
  `last(amount)`
- **THEN** the key is a query dimension and is dropped from the grain: each month's
  value is the `amount` of its row latest by the coalesced timestamp, broadcast onto
  every coalesced-timestamp row of that month with no warning, by executed values on
  SQLite and DuckDB

#### Scenario: An expression time dimension's source is the default ranking key
- **WHEN** a query's only temporal dimension is the time dimension
  `coalesce(shipped_at, created_at)` at `month` and it selects `last(amount)`
- **THEN** each month's value is the `amount` of its row latest by the un-truncated
  coalesced timestamp

#### Scenario: A partition coarser than the query reads the query's temporal dimension
- **WHEN** a query on `orders` groups by `region` and the computed dimension
  `e = coalesce(shipped_at, created_at)` with a month time dimension on `created_at`,
  and selects `last(amount, partition_by=region)`
- **THEN** US is 60 and EU is 50 (the rows latest by `e`, the non-temporal `region`
  listed first notwithstanding), never US 40 by the model default `created_at`, by
  executed values on SQLite and DuckDB

#### Scenario: A partition coarser than the query reads the time dimension's source
- **WHEN** a query on `orders` (default time dimension `created_at`) groups by `region`
  with a month time dimension on `shipped_at`, and selects
  `last(amount, partition_by=region)`
- **THEN** the bucket is skipped and its source ranks: US is 60 and EU is 50 by
  `shipped_at`, never US 40 by `created_at`

#### Scenario: No model default with a partition coarser than the query
- **WHEN** `orders` declares no default time dimension and a query groups by `region`
  with a month time dimension on `created_at`, selecting
  `last(amount, partition_by=region)`
- **THEN** it ranks by `created_at`: US is 40 and EU is 50, instead of failing with the
  ranking-key resolution error

#### Scenario: A ranked aggregation nested in a second-order aggregation
- **WHEN** the query of the coarser-partition scenario selects
  `avg(last(amount, partition_by=[region, product]), partition_by=region)`
- **THEN** the inner `last` ranks by `e`: US is 45 and EU is 35, never US 35 by
  `created_at`

#### Scenario: A windowed partitioned ranked aggregation
- **WHEN** the query of the coarser-partition scenario selects
  `last(amount, window='90d', partition_by=region)`
- **THEN** each interval's rows rank by `e`: the US February cells are 60, never 40 by
  the window axis `created_at`

#### Scenario: A shifted partitioned ranked aggregation
- **WHEN** `orders` declares the default time dimension `shipped_at` and a query groups
  by `region` with a year time dimension on `created_at`, selecting
  `time_shift(first(amount, partition_by=[region, created_at]), 1)`
- **THEN** the US 2024 cell is 30 — the US 2025 value ranked by `created_at` — never 40 by
  the model default `shipped_at`

#### Scenario: Each stage reads its own dimensions
- **WHEN** a first stage on `orders` groups by `id`, `region`, `e` and `created_at` and
  selects `last(amount, partition_by=region)`, and a second stage over it groups by its
  `region` and `created_at` and selects `last(id, partition_by=region)`
- **THEN** the first stage's US value is 60 (by `e`) and the second stage's US value is
  4 (by its own `created_at`), never 6 by the first stage's `e`

#### Scenario: A cross-model aggregation reads a query dimension its home determines
- **WHEN** a query on `orders` groups by `customers.region` with a month time dimension
  on `customers.updated_at`, and selects
  `last(customers.spend, partition_by=customers.region)` (`customers` declares no
  default time dimension)
- **THEN** North is 100 and South is 200, ranked by `customers.updated_at`, instead of
  failing with the ranking-key resolution error

#### Scenario: A cross-model aggregation reads a computed query dimension
- **WHEN** a query on `orders` groups by `customers.region` and the computed dimension
  `coalesce(customers.updated_at, customers.signup_ts)`, selecting
  `last(customers.spend, partition_by=customers.region)`
- **THEN** North is 300 and South is 200, ranked by the coalesced timestamp

#### Scenario: A cross-model aggregation skips a query dimension its home does not determine
- **WHEN** `customers` declares the default time dimension `signup_ts`, and a query on
  `orders` groups by `customers.region`, `orders.created_at` and `customers.updated_at`
  in that order, selecting `last(customers.spend, partition_by=customers.region)`
- **THEN** `orders.created_at` is skipped and `customers.updated_at` ranks: North is
  100 and South is 200, never North 300 by the default `signup_ts`

#### Scenario: A cross-model aggregation falls back to its home's default
- **WHEN** `customers` declares the default time dimension `signup_ts`, and a query on
  `orders` groups by `customers.region` with a month time dimension on
  `orders.created_at`, selecting `last(customers.spend, partition_by=customers.region)`
- **THEN** North is 300 and South is NULL, ranked by `signup_ts`

#### Scenario: A defaulted query dimension crossing a fanning hop fails closed
- **WHEN** a query on `accounts` (`accounts → orders` one-to-many) groups by
  `accounts.id` and `orders.created_at`, selecting
  `last(accounts.spend, partition_by=accounts.id)`
- **THEN** it fails at plan time with the ranked-input safety error naming `created_at`
  and the hop to `orders`, as the same query without `partition_by=` does

#### Scenario: An aggregate operand ranks by the active time bucket
- **WHEN** on the snapshot fixture of `queries/partitioned-aggregates` › Re-aggregation over
  ranked and windowed operands, a query by `customer_id` with a month time dimension on
  `snapshot_date` selects `last(sum(balance))`
- **THEN** every row of customer 100 reads 160 and every row of customer 200 reads NULL —
  its February cell, whose value is NULL, is picked — never 70, by executed values on
  SQLite and DuckDB, with no broadcast warning

#### Scenario: An operand without the active time bucket fails
- **WHEN** the same query selects `last(sum(balance, partition_by=customer_id))`, and a
  query by `customer_id` with no time dimension selects `last(sum(balance))`
- **THEN** each fails at plan time with a `TimeAxisError`, never a value

#### Scenario: A ranked aggregation is no default candidate for its own ranking key
- **WHEN** on `customer` ← `orders` ← `lineitem` with declared foreign keys (`orders.order_date` the only
  temporal column, `lineitem.revenue = sum(extended_price * (1 - discount))`), a query on `orders` has
  the year time dimension `first(orders.order_date, partition_by=orders.customer_key)` and the measure
  `lineitem.revenue`, and separately the computed dimension
  `date_trunc('year', first(orders.order_date, partition_by=orders.customer_key))`
- **THEN** the time dimension's source, the `first` itself, is skipped and `first` ranks by the default
  time dimension `order_date`: each query returns the rows of the same query with `min` in place of
  `first`, by executed values on SQLite and DuckDB

#### Scenario: A last cohort equals the max cohort
- **WHEN** a query on `orders` has the month time dimension
  `last(orders.ordered_at, partition_by=orders.customer_id)` and the measure `sum(orders.amount)`
- **THEN** it returns the rows of the same query with `max` in place of `last`, by executed values on
  SQLite and DuckDB

#### Scenario: A ranked aggregation nested in the time dimension is skipped
- **WHEN** the month time dimension is
  `max(first(orders.ordered_at, partition_by=orders.customer_id), partition_by=orders.customer_id)`, and
  separately `date_add(first(orders.ordered_at, partition_by=orders.customer_id), 1, 'day')`, with the
  measure `sum(orders.amount)`
- **THEN** each candidate contains the inner `first`, which ranks by the default time dimension: each
  query returns the rows of the same query with `min` in place of `first`, by executed values on SQLite
  and DuckDB

#### Scenario: A ranked cohort ranks another ranked aggregation
- **WHEN** a query on `orders` has the month time dimension
  `first(orders.ordered_at, partition_by=orders.customer_id)` and the measure `last(orders.amount)`
- **THEN** the cohort `first` ranks by the default time dimension and `last(orders.amount)` ranks by the
  cohort value: the rows equal those of the same query with `min` in place of `first`, by executed values
  on SQLite and DuckDB

#### Scenario: A target-rooted ranked cohort
- **WHEN** `lineitem` also carries the date `ship_date` and is its only temporal column, and a query on
  `orders` has the year time dimension `first(lineitem.ship_date, partition_by=orders.customer_key)` and
  the measure `lineitem.revenue`
- **THEN** the `first`, homed on `lineitem`, ranks by `lineitem`'s default time dimension `ship_date`:
  the rows equal those of the same query with `min` in place of `first`, by executed values on SQLite
  and DuckDB

#### Scenario: An earlier candidate still wins over the skipped one
- **WHEN** a query on `orders` groups by `orders.ordered_at` and has the month time dimension
  `first(orders.ordered_at, partition_by=orders.customer_id)` with the measure `sum(orders.amount)`
- **THEN** the `first` ranks by the query dimension `orders.ordered_at`, and each (order timestamp,
  cohort month) row equals the same query's with `min` in place of `first`, by executed values on SQLite
  and DuckDB

#### Scenario: No candidate left after the skip
- **WHEN** a dataset has two temporal columns and no declared default time dimension, and a query on it
  has the month time dimension `first(<one of them>, partition_by=<a key>)`
- **THEN** it fails at plan time with the existing ranking-key resolution error, never a
  `NotImplementedError`

#### Scenario: A ranked aggregate operand as its own time axis
- **WHEN** a query on `orders` has the month time dimension
  `last(max(orders.ordered_at, partition_by=[orders.customer_id, orders.ordered_at]), partition_by=orders.customer_id)`
  and the measure `sum(orders.amount)`
- **THEN** it fails at plan time with a `TimeAxisError` — the defaulted key, the active time bucket, is
  not in the operand's grain — never a `NotImplementedError`

### Requirement: Positional parameters fold onto declared parameter order
An aggregation call MAY pass declared parameters positionally after its source
(or, for a re-aggregation, after its operand): positional values SHALL bind to
the aggregation's declared parameter order — the built-in registry
(`percentile`, `percentile_disc` and `percentile_approx` → `p`; `weighted_avg` → `weight`;
`corr`/`covar_samp`/`covar_pop` → `other`) or a custom aggregation's `params` declaration order — yielding the
identical aggregation identity, SQL, results, and result keys as the named
spelling. Passing a parameter both positionally and by name, or more positional
values than declared parameters — any positional value at all on an aggregation
that declares none — SHALL fail with a clear error naming the rule. Ranked
`first`/`last` declare no parameters — they take at most one positional value,
their ranking key (resolved per › Default ranking key when omitted), which, when
given, SHALL be determined by the aggregation's home per › An expression ranking key is
judged by its leaves — never a literal-only expression. The ranking key is not a parameter:
after binding, an attached (aggregate- or transform-valued) parameter is always a named
parameter.

#### Scenario: Positional percentile equals named
- **WHEN** a measure is written `percentile(price, 0.9)`, `percentile_disc(price, 0.9)` or `percentile_approx(price, 0.9)`
- **THEN** SQL, results, and result keys are identical to the `p=0.9` spelling of the same aggregation

#### Scenario: Positional parameter on a re-aggregation outer
- **WHEN** a measure is written
  `percentile(sum(amount, partition_by=[city, region]), 0.9)`
- **THEN** it equals the `p=0.9` spelling by executed values

#### Scenario: Custom aggregation binds positionals by declared order
- **WHEN** a model declares `wavg(weight)` and a measure is written `wavg(amount, id)`
- **THEN** it equals `wavg(amount, weight=id)` by executed values

#### Scenario: Duplicate and excess positional parameters error
- **WHEN** `percentile(price, 0.9, p=0.5)` or `percentile(price, 0.9, 0.5)` is submitted
- **THEN** each fails with a clear error naming the duplicated parameter or the
  declared-parameter count

#### Scenario: Positional value on a parameterless aggregation errors
- **WHEN** `sum(amount, 1)` or `sum(customers.spend, sum(customers.spend, partition_by=status))`
  is submitted, under any `to_many_handling` mode
- **THEN** each fails at bind with a clear error naming the aggregation and that it
  takes no parameters — never an executed value

#### Scenario: Invalid first/last ranking key errors
- **WHEN** `last(amount, 1)`, `last(sum(amount), 1)` or `last(amount, id, amount)` is
  submitted
- **THEN** each fails at bind with a clear error naming the ranking-key rule

#### Scenario: Expression ranking key
- **WHEN** a measure is written `last(balance, coalesce(updated_at, created_at))`
- **THEN** it is the `balance` of the row latest by the coalesced timestamp, by
  executed values on SQLite and DuckDB

#### Scenario: Positional transform parameter equals named
- **WHEN** a measure is written
  `weighted_avg(customers.spend, rank(sum(amount, partition_by=customers.regions.name), direction='desc'))`
  rooted at `orders`
- **THEN** it binds to the identical aggregation identity as the `weight=rank(..., direction='desc')`
  spelling and returns identical result keys and values

