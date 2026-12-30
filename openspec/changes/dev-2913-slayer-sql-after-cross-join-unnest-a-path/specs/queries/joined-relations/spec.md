## MODIFIED Requirements

### Requirement: References into a joined relation
A reference whose first segment names an alias of the joined population SHALL be anchored at the joined relation,
the alias its first hop; the rest of its path SHALL follow the alias's operand's relationships as from that operand:
each relationship from either of its ends, whichever dataset declares it, under the names it has from that operand.
This SHALL hold alike for an alias named as its operand's dataset, for an operand with no `primary_key`, for a stage
operand, and for an alias a raw-row stage carries. A relationship an alias follows SHALL keep its condition. A
reference whose first segment names a dataset that is no alias SHALL be reached from the joined relation as from any
population; where several aliases' paths reach it and no rule chooses one, the reference SHALL fail, as a dimension,
a filter and an aggregation's source alike, with a typed error naming each alias's path as the query writes it
(`c.orders.amount`) and no name SLayer minted. A bare metric name SHALL resolve to the metric of the one alias whose
operand has it, and SHALL fail with a typed error naming the aliases when several have it or none does.

#### Scenario: A path beyond an alias
- **WHEN** the `inner` self-join `emp e` to `emp m` on `e.mgr = m.empno` selects `m.dept.dname` and `e.emp_count` by `m.dept.dname`
- **THEN** each manager's department name groups the employees reporting to that manager, and the counts sum to 13

#### Scenario: An ambiguous bare metric
- **WHEN** the self-join selects the bare metric `sum_sal`
- **THEN** it fails with the typed error naming `e` and `m`

#### Scenario: A relationship declared on the other dataset
- **WHEN** customers 1, 2 and 3 hold `tags` `[a, b]`, `[b]` and none, orders are `(1, customer 1, 10.0)`, `(2, customer 2, 20.0)` and `(3, customer 1, 5.0)`, the only relationship is declared on `orders` (to `customers`, many-to-one on `customer_id = id`), and a query whose population joins `customers c` to the unnest operand `c.tags` aliased `e` selects `sum(c.orders.amount)` and `count(*)` by `e.e`; and the same runs with the only relationship declared on `customers` (to `orders`, one-to-many)
- **THEN** each returns `(a, 15.0, 1)`, `(b, 35.0, 2)` with one `associated` warning

#### Scenario: A to-one path declared on the other dataset
- **WHEN** the only relationship is declared on `customers` (to `orders`, one-to-many), and `orders o` is `inner`-joined to `products p` on `p.id = 1`, selecting `count(*)` and `sum(o.amount)` by `o.customers.name`
- **THEN** it returns `(Ann, 2, 15.0)`, `(Bob, 1, 20.0)`

#### Scenario: A filter through the path
- **WHEN** the relationship is declared on `orders` and the population of Scenario: A relationship declared on the other dataset selects `count(*)` by `e.e` with the filter `c.orders.amount > 6`
- **THEN** it returns `(a, 1)`, `(b, 2)`

#### Scenario: A dataset one alias reaches
- **WHEN** the same population selects `sum(orders.amount)` by `e.e`, under each declaration
- **THEN** it returns `(a, 15.0)`, `(b, 35.0)` with no `unrelated_dataset` warning

#### Scenario: An alias named as its dataset
- **WHEN** the population is `customers` with no alias, joined to the unnest operand `customers.tags` aliased `e`, selecting `sum(customers.orders.amount)` and `count(*)` by `e.e`, under each declaration
- **THEN** it returns `(a, 15.0, 1)`, `(b, 35.0, 2)`

#### Scenario: An operand with no primary key
- **WHEN** `customers` declares no `primary_key`, the relationship is declared on `orders`, and the query of Scenario: A relationship declared on the other dataset runs
- **THEN** it returns `(a, 15.0, 1)`, `(b, 35.0, 2)`

#### Scenario: A named relationship from both ends
- **WHEN** the only relationship is declared on `customers`, named `placed`, and the population of Scenario: A relationship declared on the other dataset selects `sum(c.placed.amount)` by `e.e`, and `orders o` joined to `products p` on `p.id = 1` selects `count(*)` by `o.customers.name`
- **THEN** the first returns `(a, 15.0)`, `(b, 35.0)` and the second `(Ann, 2)`, `(Bob, 1)`

#### Scenario: Through a raw-row stage
- **WHEN** stage `s` lists raw rows of `c.id` and `e.e` (as `tag`) of the population of Scenario: A relationship declared on the other dataset, and the next query selects `sum(s.c.orders.amount)` and `count(s.*)` by `s.tag`, under each declaration
- **THEN** it returns `(a, 15.0, 1)`, `(b, 35.0, 2)`

#### Scenario: Repeated elements and a NULL key
- **WHEN** customer 3 holds `tags` `[b, b]`, a fourth order `(4, NULL, 7.0)` names no customer, and the query of Scenario: A relationship declared on the other dataset runs
- **THEN** it returns `(a, 15.0, 1)`, `(b, 35.0, 4)`: each order of a group's customers once, each element a joined row

#### Scenario: A dataset several aliases reach
- **WHEN** `customers c` is `inner`-joined to `customers d` on `c.id < d.id`, and one query selects the metric `sum(orders.amount)` by `c.name`, and another the dimension `orders.amount` with `count(*)`
- **THEN** each fails with the typed error naming `c.orders.amount` and `d.orders.amount`, and neither names a relation SLayer minted
