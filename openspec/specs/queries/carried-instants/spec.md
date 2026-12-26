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
