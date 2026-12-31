## ADDED Requirements

### Requirement: A composite's own fields are fields of the dataset it is read as

A composite's own and flattened fields SHALL be read as any dataset's derived fields are
(`models/field-expressions` › A query-backed dataset declares derived fields): in a query, in the composite's own
filters and metrics, in another definition, and through a relationship onto the composite, each with the same value
for the same row. A field over a member SHALL read the member row the composite's row is related to. A field of an
inner composite read by an outer one SHALL evaluate as the inner one defines it. A bare own field under a composite
population SHALL follow the rule every bare name follows (`queries/references` › A bare name is a metric). Its type, label,
description, format and `hidden` flag SHALL be those the composite resolves for it.

#### Scenario: A relationship onto a base composite's own key
- **WHEN** `order_desk` declares `id` = `orders.id` and `primary_key: [id]`, `orders` relates to it on `id` → `id`,
  and a query with population `orders` selects `sum(orders.amount)` by `order_desk.customers.tier`
- **THEN** it returns `(gold, 150)`, `(silver, 70)`, `(NULL, 5)`

#### Scenario: An own field in the composite's filter
- **WHEN** `order_desk` declares `doubled` = `orders.amount * 2` and the filter `doubled > 160`, and is queried for
  `count(order_desk.*)`, `sum(order_desk.orders.amount)` and `count(order_desk.customers.*)`
- **THEN** it returns `(1, 100, 1)`, as it does under the filter `orders.amount > 80`

#### Scenario: An own field over a joined member in the filter
- **WHEN** `order_desk` declares `tier` = `customers.tier` and the filter `tier = 'silver'`
- **THEN** the same query returns `(1, 70, 1)`

#### Scenario: An own field in an own metric
- **WHEN** `order_desk` declares `doubled` and the metric `doubled_total` = `sum(doubled)`
- **THEN** `order_desk.doubled_total` returns 440

#### Scenario: An own field over another own field
- **WHEN** `customer` declares `plan_tag` = `plan || '!'`
- **THEN** `customer.id` and `customer.plan_tag` return `(1, pro!)`, `(2, free!)`, `(3, pro!)`, `(4, NULL)`,
  `(5, NULL)`

#### Scenario: An inner composite's own field
- **WHEN** a `key` composite `account` lists `customer` as its one member on `id` and declares `p` = `customer.plan`
- **THEN** `account.id` and `account.p` return the five rows `customer.id` and `customer.plan` return

#### Scenario: An own field and its member read together
- **WHEN** `order_desk` declares `tier` = `customers.tier` and is queried for `count(order_desk.customers.*)` by
  `order_desk.tier`
- **THEN** it returns `(gold, 1)`, `(silver, 1)`

#### Scenario: Each spelling keeps its result key
- **WHEN** `customer` is queried for `customer.plan`; for `customer.plan` aliased `p`; for `customer.id` ordered by
  `customer.plan`, which it does not select; as operand `c` of a joined relation selecting `c.plan`; and, with
  population `orders` related to `customer` on `customer_id`, for `customer.plan`
- **THEN** the result keys are `customer.plan`, `p`, `customer.id`, `c.plan` and `customer.plan`

#### Scenario: A bare own field
- **WHEN** a query with population `customer` selects `plan`
- **THEN** its result key is `customer.plan`, and it carries the deprecation warning a bare key part `id` gets

## MODIFIED Requirements

### Requirement: A read through a composite is an ordinary query

A query that reads through a composite SHALL be checked against the composite's boundary before stage ordering,
population inference and binding, and SHALL then be read as written, the composite as the query-backed dataset it
stands for, and run as any query: under the caller's session policies, with every guarantee of `queries/semantics`.
No reference of the query SHALL be respelled. No composite SHALL reach type inference, planning or SQL generation.
`dry_run` and `explain` SHALL show the plan and SQL, as for any query. A saved query or query-backed dataset reading
a composite SHALL be stored as written and read through the composite each time it is read.

#### Scenario: A dry run
- **WHEN** the `customer` union-of-keys query is run with `dry_run`
- **THEN** it returns SQL that reads `profiles`, `acquisition` and `delivery`, and no error

#### Scenario: A saved query through a composite
- **WHEN** a query-backed dataset is saved from a query over `sales`, `orders.revenue` is then edited, and the saved
  dataset is run
- **THEN** it returns the values of the edited metric
