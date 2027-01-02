# queries/carried-instants Specification

## Purpose
Defines the instant an interval hop binds and how it travels along a join path: the `as_of()` term a later
relationship's condition reads it with, when a path carries none, and how time dimensions, transforms, filters and
the time spine relate to it.

## Requirements

### Requirement: as_of() reads the nearest earlier instant on the path

Inside a relationship's condition, `as_of()` SHALL be the instant of the nearest earlier interval hop on the join
path that reaches the hop, counted from the dataset reading the path. Hops that bind no instant SHALL pass an earlier
one through unchanged. `as_of()` MAY be used inside a larger expression. A hop whose own instant is an expression
over `as_of()` SHALL bind that expression as the instant for later hops.

#### Scenario: Two versioned hops at the order's time

- **WHEN** `orders.plan_at_sale` joins `plan_history` at `order_date`, `plan_history.plan` joins `plans` (versioned on
  `plan_id`) with a condition testing `as_of()` against its range, and a query groups `sum(orders.amount)` by
  `orders.plan_at_sale.plan.name`
- **THEN** each order is counted under the `plans` version valid at its `order_date`

#### Scenario: An unversioned dataset in the middle

- **WHEN** the path is `orders.tier_at_sale.customer.region_at`, where `tier_history.customer` is a plain hop to
  `customers` and `customers.region_at` tests `as_of()` against `region_history`'s range
- **THEN** `region_history` is resolved at the order's `order_date`

#### Scenario: A transformed instant

- **WHEN** `plan_history.plan_before` tests `as_of() - interval '1 day'` against `plans`' range
- **THEN** `orders.plan_at_sale.plan_before` resolves `plans` one day before each order's `order_date`, and a hop
  after it using `as_of()` reads that shifted instant

#### Scenario: A constant carried

- **WHEN** the first hop's instant is `current_date()`
- **THEN** a later hop's `as_of()` is the query's current date

### Requirement: A path with no instant is refused

A reference crossing a relationship whose condition uses `as_of()` SHALL be refused with a typed error naming the
relationship when no earlier hop on its path is an interval hop: when the declaring dataset is the dataset reading the
path, or was reached by hops binding no instant, or by an interval hop traversed against its declared direction. No
instant SHALL be supplied implicitly, and a relationship with no condition into a versioned dataset SHALL relate all
versions on every path.

#### Scenario: The versioned dataset is the root

- **WHEN** a query rooted at `plan_history` reads `plan_history.plan.name`
- **THEN** it is refused with a typed error naming `plan` and saying the path carries no instant

#### Scenario: Reached by a plain hop

- **WHEN** `orders.customer.region_at` is read, `orders.customer` being a plain hop
- **THEN** it is refused with the same error

#### Scenario: A plain relationship reads all versions

- **WHEN** `plan_history` also declares a plain relationship `plan_versions` to `plans` on `plan_id`, and a query
  reads it after `orders.plan_at_sale`
- **THEN** the hop relates every version of the plan, by association, whatever instant the path carries

### Requirement: The instant is a value of the row

An interval hop's instant SHALL be evaluated for each source row, before any aggregation. A time dimension's
granularity, a time-ordered transform, a window and a filter on the source's time SHALL NOT change which version a
row joins. The time spine SHALL NOT bind an instant.

#### Scenario: Grouping by month

- **WHEN** a query groups `sum(orders.amount)` by month of `orders.order_date` and by `orders.tier_at_sale.tier`
- **THEN** each order is counted under the tier valid at its own `order_date`, not at its month's start or end

#### Scenario: A shifted measure

- **WHEN** a query measures `time_shift(sum(orders.amount), -1)` by month and `orders.tier_at_sale.tier`
- **THEN** each cell holds the previous month's orders, each counted under the tier valid at its own `order_date`

#### Scenario: A time filter

- **WHEN** the query adds the filter `orders.order_date >= '2025-01-01'`
- **THEN** the remaining orders join the same versions as without the filter

#### Scenario: Spine dimensions

- **WHEN** a query groups `sum(orders.amount)` by a time-spine month and `orders.tier_at_sale.tier`
- **THEN** `orders` joins the spine by its own time field as before, and each order's tier is the one valid at its
  `order_date`

### Requirement: as_of(n) reads one value of the instant

Inside a relationship's condition, `as_of(n)` SHALL be the n-th value of the instant that `as_of()` reads, counting
from 1: `as_of(1)` the first value, `as_of(2)` the second. `as_of()` SHALL be `as_of(1)`. `as_of(n)` SHALL be valid
wherever `as_of()` is and refused wherever `as_of()` is. `n` SHALL be a positive integer literal: saving SHALL refuse
`as_of(0)`, a negative or fractional `n`, and any `n` that is not a literal, with a typed error saying that the index
counts from 1. A reference crossing a relationship whose condition reads `as_of(n)` with `n` greater than the number
of values of the instant its path carries SHALL be refused with a typed error naming the relationship, the index and
that number, and saying that the index counts from 1. A hop whose own instant is built from `as_of(…)` values SHALL
bind that instant for later hops. The help topics and the documentation of conditions SHALL state that the index
counts from 1.

#### Scenario: A date-ranged table after a hop on date and sequence

- **WHEN** a stage `k(account, line, day, seq)` reaches `levels` by the interval hop `cur` on the instant
  `(day, seq)`, `levels.at` joins `price` on `[product, tier]` with condition
  `as_of() >= at.valid_from and (at.valid_to is null or as_of() < at.valid_to)`, and a query reads `price.fee` across
  `cur` and `at`
- **THEN** each step reads the `price` version in effect on its `day`

#### Scenario: The second value

- **WHEN** `levels.other` joins `other_log`, whose range key is on `[date, seq]`, with condition
  `(as_of(1) > other.date or (as_of(1) = other.date and as_of(2) >= other.seq)) and (other.next_date is null or as_of(1) < other.next_date or (as_of(1) = other.next_date and as_of(2) < other.next_seq))`
- **THEN** the hop is an interval hop, each step reads the `other_log` row in effect at its `(day, seq)`, and a hop
  after it reading `as_of(2)` reads the step's `seq`

#### Scenario: as_of() and as_of(1) are one value

- **WHEN** two relationships differ only in writing `as_of()` and `as_of(1)`
- **THEN** a query across either returns the same rows

#### Scenario: An index beyond the instant

- **WHEN** a path's nearest earlier interval hop has the instant `order_date`, and a later relationship `r` on it
  reads `as_of(2)`
- **THEN** the reference is refused with a typed error naming `r`, the index 2 and the instant's one value, and
  saying that the index counts from 1

#### Scenario: A zero index

- **WHEN** a relationship's condition reads `as_of(0)`
- **THEN** the save is refused with a typed error naming the relationship and saying that the index counts from 1

#### Scenario: An index that is not a literal

- **WHEN** a relationship's condition reads `as_of(n_versions)`, `n_versions` a field
- **THEN** the save is refused with a typed error naming the relationship

#### Scenario: A shorter instant carries fewer values

- **WHEN** a path reaches `levels` by a hop testing the one value `last_day` against the range key on `[date, seq]`,
  and a later relationship reads `as_of(2)`
- **THEN** the reference is refused as an index beyond the instant

### Requirement: An interval hop into a query-backed dataset carries its instant

An interval hop whose target is a query-backed dataset SHALL carry its instant as an interval hop into a table-backed
dataset does: a later relationship on the path whose condition uses `as_of()` SHALL read it, and the reference SHALL
return the rows it returns when the hop's target is a table-backed dataset holding the same rows.

#### Scenario: as_of() after a hop into a query-backed dataset

- **WHEN** `ph_qb` is backed by a query over `plan_history` showing `customer_id`, `plan_id`, `valid_from` and
  `valid_to`, declares the range key on `customer_id` and a relationship `plan_in_effect` to `plans` on `plan_id` with
  condition `as_of() >= plan_in_effect.valid_from and (plan_in_effect.valid_to is null or as_of() <
  plan_in_effect.valid_to)`, `orders.plan_at_sale` joins `ph_qb` with the interval condition on `order_date`, and a
  query groups `sum(orders.amount)` by `orders.plan_at_sale.plan_in_effect.name`
- **THEN** it returns Basic 140, Basic+ 50, Pro 500 and 60 under no plan, as the same path through `plan_history` does

#### Scenario: A filter through the carried instant

- **WHEN** the same query instead filters `orders.plan_at_sale.plan_in_effect.name = 'Pro'` with no dimension
- **THEN** it returns 500

#### Scenario: However the query-backed dataset is stored

- **WHEN** `ph_qb` is stored with its output columns, or without them
- **THEN** both scenarios above return the same rows
