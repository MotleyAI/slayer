## MODIFIED Requirements

### Requirement: Revisits are frame-local
A revisit SHALL be judged within one definition alone — a derived column's `sql` or `filter`, a model
filter, a saved measure's formula — from its declaring model. A path typed in a query SHALL never be judged:
it is taken as written (`queries/references` › A written route is taken as written). Composing a definition onto a path SHALL never be a revisit: each occurrence of a model on
a composed path is a dataset of its own, identified by its path from the query root, and SHALL keep its own
join, type, format, home and time-dimension ownership. A definition whose own path revisits a model SHALL
still be refused with the circular error. A definition's references SHALL be read from its declaring model
whatever the spelling of the path it is composed onto, including a path whose last hop is spelled like a
relationship the definition names.

#### Scenario: A derived column composes across a cycle
- **WHEN** `orders` joins `customers` by the many-to-one edge `customer`, `customers` joins `orders` by the
  many-to-one edge `last_order`, `customers.last_amount` has `sql` `last_order.amount`, and a query rooted at
  `orders` selects the dimensions `id` and `customer.last_amount` over orders `11` and `12` of a customer whose
  latest order is `12` (amount `20`) and order `21` (amount `5`) of a customer whose latest order is `21`
- **THEN** the rows are `(11, 20)`, `(12, 20)` and `(21, 5)`, the latest order is joined as its own occurrence
  of `orders`, and `customer.last_amount` carries the type and format of `customers.last_amount`

#### Scenario: The same chain typed in one frame is refused
- **WHEN** the same query selects `customer.last_order.amount` instead
- **THEN** it runs and returns the same rows `(11, 20)`, `(12, 20)` and `(21, 5)` as `customer.last_amount`, the latest order joined as its own occurrence of `orders`

#### Scenario: Aggregating a composed derived column keeps its home
- **WHEN** the query aggregates `max(customer.last_amount)` grouped by `customer.name`
- **THEN** the aggregate is homed on `customers` and attributed per customer (`20` and `5`) with no broadcast
  warning

#### Scenario: Occurrences reached through different edges stay distinct
- **WHEN** `customers` also joins `orders` by a many-to-one edge `first_order` with
  `customers.first_amount` defined as `first_order.amount`, and a query rooted at `orders` selects the
  dimensions `amount`, `customer.first_amount` and `customer.last_amount`
- **THEN** the root, `customer.first_order` and `customer.last_order` are three occurrences of `orders`,
  each with its own join, and each value is read from its own occurrence

#### Scenario: A definition reads back into the population over the reverse hop
- **WHEN** `orders` joins `customers` by the many-to-one edge `customer`, customers `1`, `2` and `3` have
  credits `10`, `20` and `40`, customer `1` has three orders, customer `2` one and customer `3` none,
  `orders.ccred` is defined as `customer.credit`, and a query of population `customers` with
  `to_many_handling` `associate` aggregates `sum(customers.credit)` and, separately, `count(customers.*)` by
  `orders.ccred`
- **THEN** the sums are `(10, 10)`, `(20, 20)` and `(NULL, 40)`, the counts `(10, 1)`, `(20, 1)` and
  `(NULL, 1)`, and `customers` is joined a second time as its own occurrence behind the `orders` occurrence

#### Scenario: Reading back stays refused under error
- **WHEN** the same query sets `to_many_handling` to `error`
- **THEN** it fails with the association error, as before

#### Scenario: A same-named column of the owner is never read instead
- **WHEN** both datasets have a column `tier` — customers `gold`, `silver`, `bronze`, every order `o` — and
  `orders.ctier` is defined as `customer.tier`, and the query counts `count(customers.*)` by `orders.ctier`
  under `associate`
- **THEN** the rows are `(gold, 1)`, `(silver, 1)` and `(NULL, 1)`, never a row for `o`

#### Scenario: A derived field read back expands at its own occurrence
- **WHEN** `customers.utier` is defined as `upper(tier)`, `orders.cutier` as `customer.utier`, and the query
  counts `count(customers.*)` by `orders.cutier` under `associate`
- **THEN** the rows are `(GOLD, 1)`, `(SILVER, 1)` and `(NULL, 1)`

#### Scenario: A field filter reads back into the population
- **WHEN** `orders.rich` is the column `status` (every order `ok`) with the filter `customer.credit >= 20`, and
  the query counts `count(customers.*)` by `orders.rich` under `associate`
- **THEN** the rows are `(ok, 1)` and `(NULL, 2)`

#### Scenario: A definition naming its own dataset still reads its own row
- **WHEN** `orders.ustatus` is defined as `upper(orders.status)` and the query counts `count(customers.*)` by
  `orders.ustatus` under `associate`
- **THEN** the rows are `(OK, 2)` and `(NULL, 1)`

#### Scenario: The same field from its own dataset is unchanged
- **WHEN** a query of population `orders` counts `count(*)` by `ccred`
- **THEN** the rows are `(10, 3)` and `(20, 1)`
