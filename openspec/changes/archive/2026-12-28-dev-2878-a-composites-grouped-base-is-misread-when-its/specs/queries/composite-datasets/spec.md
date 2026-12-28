## MODIFIED Requirements

### Requirement: A base composite's rows are its base's rows

A `base` composite's rows SHALL be its base member's rows. An `inner` member SHALL restrict them to the rows it
matches and SHALL never multiply them; a `left` member SHALL never restrict them. Every aggregate SHALL be counted
over its member's rows once, an aggregate over fields included. This SHALL hold whatever dataset the base and each
member are, a composite included, and when a member is a dataset the composite's joins already reach.

#### Scenario: An inner member
- **WHEN** `order_desk` is queried for `sum(order_desk.orders.amount)` by `order_desk.customers.tier`
- **THEN** it returns `(gold, 150)`, `(silver, 70)`, and `count(order_desk.*)` returns 3

#### Scenario: The same member joined left
- **WHEN** `customers` is declared `left` instead
- **THEN** the same query also returns `(NULL, 5)`, and `count(order_desk.*)` returns 4

#### Scenario: A second hop
- **WHEN** `order_desk` is queried for `sum(order_desk.orders.amount)` by `order_desk.regions.name`
- **THEN** it returns `(North, 150)`, `(South, 70)`

#### Scenario: Two aliases of one dataset
- **WHEN** a `base` composite over `orders` lists `customers` as `buyer` on `customer_id` and as `payer` on `payer_id`
  and is queried for `sum` of the order amount by `payer.name`, and by `buyer.name`
- **THEN** it returns `(Ann, 50)`, `(Bob, 170)`, `(Cy, 5)`, and `(Ann, 150)`, `(Bob, 70)`, `(NULL, 5)`

#### Scenario: Adding a measure changes no row
- **WHEN** the tier query above is run with `count(order_desk.regions.*)` added
- **THEN** it returns the same two tiers with the same sums

#### Scenario: Members' fields with no population
- **WHEN** a query without `population` selects `sum(order_desk.orders.amount)` by `order_desk.orders.customer_id`,
  and again `count(order_desk.customers.*)` by `order_desk.customers.tier`
- **THEN** the first returns `(1, 150)`, `(2, 70)` and the second `(gold, 1)`, `(silver, 1)`

#### Scenario: A composite as the base and as an inner member
- **WHEN** `people`, a `base` composite over `customers` that flattens it and declares `primary_key: [id]`, is the base
  of a composite that lists `people` again as an `inner` member `referrer` on `region_id` = `id`, and the composite is
  queried by `people.name` and `referrer.name`
- **THEN** it returns `(Ann, Ann)`, `(Bob, Bob)`, `(Cy, Ann)`

## ADDED Requirements

### Requirement: A composite's reading takes no declared name

A read through a composite SHALL read every name its members and the datasource declare as that name, whatever its
spelling. No name SLayer generates to read a composite SHALL equal a declared name it can meet, and no dataset SHALL
be taken for a member's private reading because of its name.

#### Scenario: A flattened field named like an internal column
- **WHEN** a `base` composite flattens a grouped base that groups `orders` by `customer_id` and has `sum` of `amount`
  as `_slayer_reached`, as `_slayer_row_0` and as `__slayer_reached`, and is queried for those three by `customer_id`
- **THEN** it returns `(1, 150, 150, 150)`, `(2, 70, 70, 70)`, `(NULL, 5, 5, 5)`

#### Scenario: A dataset named like a member's private reading
- **WHEN** the datasource holds a dataset `_slayer_member__10_order_desk__customers` over `customers`, and a query
  reads `count` of it while another queries `order_desk` for `sum(order_desk.orders.amount)` by
  `order_desk.customers.tier`
- **THEN** the first returns 3 and the second `(gold, 150)`, `(silver, 70)`
