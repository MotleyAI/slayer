# queries/composite-datasets Specification

## Purpose
Reading through a composite dataset: which names a query may write, what the composite's rows are under each row
definition, which rows a member holds when read through it, and how it behaves as a population, a relationship target,
a member and a joined-relation operand.

Scenarios use the composite shop and the composites `customer`, `sales` and `order_desk` of
`models/composite-datasets`.

## Requirements

### Requirement: Names through a composite

With `C` a composite, a query SHALL read `C.<name>` as a key part, a shared value, or a field or metric of the
composite; `C.<alias>.<name>` as a field or metric member `<alias>` exposes; `C.<shared>.<name>` as a name the target
of a shared relationship exposes; `C.*` as the composite's rows and `C.<alias>.*` as that member's rows read through
it. A composite SHALL be usable wherever a dataset is: as `population`, as a relationship's target, as a joined
relation's operand, as a member of another composite, and as a table in SLayer SQL. Result keys SHALL be named
from the references as written, by the rule every query's keys follow.

#### Scenario: Each kind of name
- **WHEN** a query with population `sales` selects `sales.date`, `sales.customer.tier`, `sales.orders.revenue` and
  `count(sales.*)`
- **THEN** it runs, and its result keys are `sales.date`, `sales.customer.tier`, `sales.orders.revenue` and
  `sales._count`

#### Scenario: A table in SLayer SQL
- **WHEN** `SELECT id, plan FROM customer ORDER BY id` is run
- **THEN** it returns `(1, pro)`, `(2, free)`, `(3, pro)`, `(4, NULL)`, `(5, NULL)`

#### Scenario: A star over a composite with no fields of its own
- **WHEN** `SELECT * FROM order_desk` is run
- **THEN** it is refused with a typed error saying `order_desk` has no fields of its own and naming a member field it
  can select, such as `customers.name`

### Requirement: A composite is a boundary

A query through a composite SHALL reach only what the composite declares: its members, the fields and metrics they
expose, its own fields, metrics and shared relationships with what their targets expose, and the stored relationships
declared on the composite itself. A path SHALL stop at a member and at a shared relationship's target. A reference
past the boundary, or to a field or metric a member does not expose, SHALL fail with a typed error naming the
composite and the segment and listing what is reachable there, before any database is read. The member datasets SHALL
stay queryable directly. The boundary SHALL bound what a query spells, never what a member's own definitions read: an
exposed field or metric SHALL evaluate as its member defines it, whatever fields, metrics and relationships of the
member that definition reads.

#### Scenario: A stored relationship the composite does not declare
- **WHEN** `order_desk` is saved without `regions` and a query selects `order_desk.customers.regions.name`
- **THEN** it fails with the typed error naming `order_desk` and `regions`, listing the fields `customers` exposes

#### Scenario: A field left out
- **WHEN** `order_desk` lists `customers` with `fields: ['*', '!tier']`
- **THEN** `order_desk.customers.tier` fails with that error, and `customers.tier` in a query of its own returns the
  three tiers

#### Scenario: A metric built on what is not exposed
- **WHEN** `orders` declares `aov` = `revenue / count(*)` and a composite exposes only `aov` from `orders`
- **THEN** `aov` through the composite returns 56.25

#### Scenario: A derived field that crosses its member's own relationship
- **WHEN** `customers` declares `region_name` = `regions.name` and `order_desk`, saved without `regions`, is queried
  for `sum(order_desk.orders.amount)` by `order_desk.customers.region_name`
- **THEN** it returns `(North, 150)`, `(South, 70)`

### Requirement: A key composite's rows are its members' keys

A `key` composite's rows SHALL be the distinct key tuples with no NULL part that its members hold, and with a
`complete` member that member's tuples alone. A field read from a member SHALL be NULL where the member holds no row
for the key. An aggregate over a to-many member SHALL count that member's rows once.

#### Scenario: The union of keys
- **WHEN** `customer` is queried for `customer.id`, `customer.plan`, `customer.channel` and `customer.zone`
- **THEN** it returns `(1, pro, NULL, north)`, `(2, free, ads, NULL)`, `(3, pro, seo, NULL)`,
  `(4, NULL, ads, NULL)`, `(5, NULL, NULL, south)`

#### Scenario: Counting its rows
- **WHEN** `count(customer.*)` is queried
- **THEN** it returns 5

#### Scenario: A complete member
- **WHEN** `customer` marks `profiles` complete and is queried for `customer.id` and `count(customer.*)`
- **THEN** the ids are 1, 2 and 3 and the count is 3

#### Scenario: A NULL key
- **WHEN** `acquisition` gains a row `(NULL, mail)`
- **THEN** `count(customer.*)` still returns 5

#### Scenario: A to-many member
- **WHEN** `customer` gains member `orders` on `customer_id` and is queried for `customer.id` and
  `sum(customer.orders.amount)`
- **THEN** it returns `(1, 150)`, `(2, 70)` and NULL for ids 3, 4 and 5

#### Scenario: A member's rows with no population
- **WHEN** a query without `population` selects `count(customer.acquisition.*)` by `customer.acquisition.channel`,
  and again `count(customer.profiles.*)` by `customer.plan`
- **THEN** the first returns `(ads, 2)`, `(seo, 1)` and the second `(free, 1)`, `(pro, 2)`

### Requirement: A shared composite's rows are its members' rows stacked

A `shared` composite's rows SHALL be every row of every member, each carrying the shared relationships its member
binds and NULL for the rest. A shared relationship with `to` SHALL lead from each row to the target row its member's
binding names. A member's aggregate SHALL count that member's rows once. Named as `population`, the composite SHALL
supply all those rows whatever the query reads; with no `population`, the rows SHALL be inferred as for any query
(`queries/population`).

#### Scenario: Every member on one date
- **WHEN** a query with population `sales` groups by month of `sales.date` and selects `sum(sales.orders.amount)`,
  `sum(sales.returns.amount)` and `count(sales.events.*)`
- **THEN** it returns `(2025-01, 100, NULL, 1)`, `(2025-02, 120, 30, 0)`, `(2025-03, 5, NULL, 0)`,
  `(2025-04, NULL, 10, 0)`, `(2025-05, NULL, NULL, 1)`

#### Scenario: Counting its rows
- **WHEN** `count(sales.*)` is queried
- **THEN** it returns 8

#### Scenario: The metrics choose the rows when no population is named
- **WHEN** a query without `population` groups by month of `sales.date` and selects `sum(sales.orders.amount)`, and
  again with `sum(sales.returns.amount)` added
- **THEN** the first returns January, February and March, and the second adds `(2025-04, NULL, 10)` and leaves the
  other rows' order sums unchanged

#### Scenario: A member field with no population
- **WHEN** a query without `population` selects `sum(sales.orders.amount)` by `sales.orders.customer_id`, again with
  the filter `sales.orders.customer_id = 1` and no dimension, and again ordered by `sales.orders.customer_id`
  descending
- **THEN** the first returns `(1, 150)`, `(2, 70)`, `(NULL, 5)`, the second `150`, the third `(2, 70)`, `(1, 150)`,
  `(NULL, 5)`

#### Scenario: A member that binds no customer
- **WHEN** a query with population `sales` groups by `sales.customer.tier` and selects `sum(sales.orders.amount)` and
  `count(sales.events.*)`
- **THEN** it returns `(gold, 150, 0)`, `(silver, 70, 0)`, `(NULL, 5, 2)`

#### Scenario: Two aliases of one dataset
- **WHEN** a `shared` composite lists `returns` as `returned` on `return_date` and as `processed` on `processed_at`,
  and is grouped by month of its date with `sum` of each alias's `amount`
- **THEN** it returns `(2025-01, 30, NULL)`, `(2025-02, NULL, 30)`, `(2025-04, 10, 10)`

#### Scenario: A metric across members
- **WHEN** `sales` declares `net` = `AGG(orders.revenue) - AGG(returns.return_amount)` and is grouped by month of
  `sales.date`
- **THEN** February's `net` is 90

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

### Requirement: A relation composite reads as its joined relation

A `relation` composite SHALL return, for every query, the rows and values the same query returns over the joined
relation written in its `population`, its aliases addressed through the composite (`queries/joined-relations`).

#### Scenario: A range join
- **WHEN** the composite `emp_grades` (scott: `emp e` `inner`-joined to `salgrade s` on
  `e.sal BETWEEN s.losal AND s.hisal`) is queried for `emp_grades.e.emp_count` and `emp_grades.s.grade_count` by
  `emp_grades.e.deptno`
- **THEN** it returns `(10, 3, 3)`, `(20, 5, 2)`, `(30, 6, 4)`

#### Scenario: A full join
- **WHEN** a composite declares the `full` self-join of `emp e` and `emp m` on `e.mgr = m.empno` and is queried for
  `e.emp_count` and `m.emp_count` with no dimensions
- **THEN** it returns `(14, 14)`

### Requirement: A member read through a composite holds the rows its rows reach

A member read through a composite SHALL hold the member rows the composite's rows reach, after the composite's
filters; an aggregate through it SHALL count those rows, each once. The same dataset read directly in the same query
SHALL hold all its rows.

A member read through a composite SHALL be reached only by a path spelled through the composite: population
inference SHALL NOT offer it as a population, no route the engine finds unaided SHALL pass through it, and no
error SHALL name it.

#### Scenario: A base that does not reach every row
- **WHEN** `count(order_desk.customers.*)` and `count(customers.*)` are queried together with no dimensions
- **THEN** they return 2 and 3

#### Scenario: A complete member that lacks a key
- **WHEN** `customer` marks `profiles` complete and `count(customer.acquisition.*)` is queried
- **THEN** it returns 2

#### Scenario: Only the composite is a candidate
- **WHEN** a query without `population` selects `customer.plan`
- **THEN** it returns `(free)`, `(pro)`, `(NULL)`

#### Scenario: A member adds no route
- **WHEN** a query with population `customers` selects `sum(sales.orders.amount)` by `customers.name`
- **THEN** it returns `(Ann, 150)`, `(Bob, 70)`, `(Cy, NULL)`, read over `sales`'s shared relationship `customer`

### Requirement: A composite's filters decide its rows

A composite's `filters` SHALL be row-level Mode B predicates over what every row of the composite has: key parts and
to-one members for `key`, shared relationships for `shared`, any member for `base` and `relation`. The composite's
rows SHALL be those that pass them, in every read: as a population, a relationship target, a member and an operand. A
relationship onto a composite SHALL find no row where the matching row does not pass.

#### Scenario: A filter on the base
- **WHEN** `order_desk` carries the filter `orders.amount > 80` and is queried for `count(order_desk.*)`,
  `sum(order_desk.orders.amount)` and `count(order_desk.customers.*)`
- **THEN** it returns `(1, 100, 1)`

#### Scenario: A filter on a shared relationship
- **WHEN** `sales` carries the filter `date >= '2025-02-01'` and `count(sales.*)` is queried
- **THEN** it returns 6

#### Scenario: A filtered composite as a relationship target
- **WHEN** `customer` carries the filter `plan = 'pro'`, `orders` relates to it on `customer_id`, and a query with
  population `orders` selects `sum(orders.amount)` by `customer.plan`
- **THEN** it returns `(pro, 150)`, `(NULL, 75)`

### Requirement: A composite's rows never depend on what a query reads

Reading more or fewer of a composite's fields, metrics or members SHALL NOT change the rows it supplies. A member that
cannot change a row and is not read SHALL be absent from the generated SQL.

#### Scenario: One member read
- **WHEN** `customer`, with `profiles` complete, is queried for `customer.id` and `customer.plan` with `dry_run`
- **THEN** the SQL names the `profiles` table and neither `acquisition` nor `delivery`

#### Scenario: The same rows whichever field is read
- **WHEN** `customer` is queried for `customer.id` with `customer.plan`, and for `customer.id` with `customer.zone`
- **THEN** both return ids 1 to 5

### Requirement: A composite is used as any dataset

A stored relationship of any dataset MAY target a composite on its fields, proven to-one by the composite's keys. A
composite MAY be a member of another composite and the target of a shared relationship; through the outer composite
a query SHALL reach the fields and metrics the inner one exposes, and, as at any member, no path past it. A composite
MAY be an operand of a joined relation.

#### Scenario: A relationship onto a key composite
- **WHEN** `orders` relates to `customer` on `customer_id` and a query with population `orders` selects
  `sum(orders.amount)` by `customer.channel`
- **THEN** it returns `(ads, 70)`, `(NULL, 155)`

#### Scenario: A relationship declared on a composite
- **WHEN** `customer` declares a relationship to `regions` from its key part `id` and a query with population
  `customer` selects `count(customer.*)` by `customer.regions.name`
- **THEN** it returns `(North, 1)`, `(South, 1)`, `(NULL, 3)`

#### Scenario: A composite as a shared relationship's target
- **WHEN** `sales`'s `customer` shared relationship targets `customer` and a query with population `sales` selects
  `sum(sales.orders.amount)` by `sales.customer.channel`
- **THEN** it returns `(ads, 70)`, `(NULL, 155)`, `(seo, NULL)`

#### Scenario: A path stops at a nested composite
- **WHEN** `outer`'s member `customer` (the `key` composite) lists `fields: [plan]`, and a query selects
  `outer.customer.zone`, then `outer.customer.delivery.zone`
- **THEN** both fail with the typed boundary error naming `outer`, and `outer.customer.plan` returns rows

#### Scenario: A composite as an operand
- **WHEN** a query's population joins `orders o` `left` to `customer c` on `o.customer_id = c.id` and selects
  `count(o.*)` by `c.plan`
- **THEN** it returns `(pro, 2)`, `(free, 1)`, `(NULL, 1)`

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

### Requirement: Composites run on every Tier-1 database

Every reading scenario of this capability SHALL return the same rows on every Tier-1 database
(`docs/database-support.md`).

#### Scenario: The shop scenarios across databases
- **WHEN** the key, shared, base and filter scenarios above run on each Tier-1 database
- **THEN** each returns the rows stated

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
