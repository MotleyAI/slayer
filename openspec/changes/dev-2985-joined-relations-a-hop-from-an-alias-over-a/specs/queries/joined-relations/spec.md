## MODIFIED Requirements

### Requirement: References into a joined relation
A reference whose first segment names an alias of the joined population SHALL be anchored at the joined relation,
the alias its first hop; the rest of its path SHALL follow the alias's operand's relationships as from that operand:
each relationship from either of its ends, whichever dataset declares it, under the names it has from that operand.
This SHALL hold alike for an alias named as its operand's dataset, for an operand with no `primary_key`, for a stage
operand, and for an alias a raw-row stage carries. A relationship an alias follows SHALL keep its condition. The
dataset a relationship reaches MAY be query-backed, stored with or without declared fields: the reference SHALL return
what it returns when that dataset is a table holding the same rows, as a dimension, a filter and an aggregation's
source, along a longer path past that dataset, over a relationship that dataset declares, and for an alias a raw-row
stage carries; a query-backed dataset no reference of the query walks SHALL NOT be read. A reference whose path no
relationship continues past an alias SHALL fail with a typed error naming the alias as the path's start and the rest
of the path as the query wrote it, as a dimension, a filter and an aggregation's source alike. A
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

#### Scenario: A relationship walked backwards past an alias
- **WHEN** `dept d` is `inner`-joined to `emp e` on `e.deptno = d.deptno AND e.job = 'PRESIDENT'`, selecting `d.emp.emp_count`, `count(d.emp.empno)`, `d.emp.sum_sal` and `d.dept_count`
- **THEN** it returns `(3, 3, 8750.00, 1)`: the three employees of `KING`'s department, the only one the join reaches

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

#### Scenario: A path from an alias into a query-backed dataset
- **WHEN** `orders` holds `(id, customer_id, order_date, amount)` rows `(1, 7, 2024-06-01, 100)`, `(2, 7, 2025-01-01, 200)`, `(3, 7, 2025-03-01, 300)`, `(4, 8, 2024-01-01, 40)`, `(5, 8, 2024-07-01, 50)`, `(6, 9, 2024-07-01, 60)`; `customers` holds `(7, Ann)`, `(8, Bob)`, `(9, Cy)`; `tier_history` holds `(customer_id, tier, valid_from, valid_to)` rows `(7, silver, 2023-01-01, 2025-01-01)`, `(7, gold, 2025-01-01, NULL)`, `(8, bronze, 2024-06-01, NULL)`; `tier_qb` is the query-backed dataset whose one stage lists `tier_history`'s four fields as dimensions, stored without fields, declaring `holder` to `customers` on `customer_id = id`; `orders` declares `tier_at_sale` to `tier_qb` on `customer_id = customer_id`; the population joins `orders o` `left` to `customers c` on `o.customer_id = c.id`, and a query selects `sum(o.amount)` by `o.tier_at_sale.tier`; and the same runs with `tier_qb` saved through the engine, with its generated fields and keys
- **THEN** each returns `(bronze, 90)`, `(gold, 600)`, `(silver, 600)`, `(NULL, 60)`, the rows it returns when `tier_at_sale` reaches the table `tier_history`

#### Scenario: A filter through a query-backed dataset
- **WHEN** the population of Scenario: A path from an alias into a query-backed dataset selects `sum(o.amount)` by `c.name` with the filter `o.tier_at_sale.tier = 'gold'`
- **THEN** it returns `(Ann, 600)`

#### Scenario: A path past a query-backed dataset
- **WHEN** the same population selects `sum(o.amount)` by `o.tier_at_sale.holder.name`
- **THEN** it returns `(Ann, 600)`, `(Bob, 90)`, `(NULL, 60)`

#### Scenario: An interval relationship into a query-backed dataset
- **WHEN** `tier_at_sale` also carries the condition `order_date >= tier_at_sale.valid_from and (tier_at_sale.valid_to is null or order_date < tier_at_sale.valid_to)`, and the same population selects `sum(o.amount)` by `o.tier_at_sale.tier`, and `sum(o.amount)` by `c.name` with the filter `o.tier_at_sale.tier = 'gold'`
- **THEN** the first returns `(bronze, 50)`, `(gold, 500)`, `(silver, 100)`, `(NULL, 100)` and the second `(Ann, 500)`

#### Scenario: An aggregation over a query-backed dataset
- **WHEN** `tier_qb`'s stage lists `customer_id`, `tier` and `valid_from` only, and the same population selects `count(o.tier_at_sale.tier)` and `max(o.tier_at_sale.tier)` by `c.name`
- **THEN** it returns `(Ann, 2, silver)`, `(Bob, 1, bronze)`, `(Cy, 0, NULL)`

#### Scenario: A relationship a query-backed dataset declares
- **WHEN** with that three-field `tier_qb`, the same population selects `count(c.tier_qb.tier)` by `c.name`, and `sum(o.amount)` by `c.tier_qb.tier`
- **THEN** the first returns `(Ann, 2)`, `(Bob, 1)`, `(Cy, 0)` and the second `(bronze, 90)`, `(gold, 600)`, `(silver, 600)`, `(NULL, 60)`

#### Scenario: A query-backed dataset through a raw-row stage
- **WHEN** with that three-field `tier_qb`, stage `s` lists raw rows of `o.id` and `c.name` of the same population, and the next query selects `count(s.o.tier_at_sale.tier)` and `sum(s.o.amount)` by `s.name`
- **THEN** it returns `(Ann, 2, 600)`, `(Bob, 1, 90)`, `(Cy, 0, 60)`

#### Scenario: A joined query over a query-backed dataset, stored
- **WHEN** the query of Scenario: A path from an alias into a query-backed dataset, its metric aliased `revenue`, is saved as a query-backed dataset, loaded, and a query selects `sum` of its `revenue` by its tier field
- **THEN** it saves, and returns `(bronze, 90)`, `(gold, 600)`, `(silver, 600)`, `(NULL, 60)`

#### Scenario: A query-backed dataset no reference walks
- **WHEN** the population of Scenario: A path from an alias into a query-backed dataset selects `sum(o.amount)` by `c.name`; and the same runs with `tier_qb`'s stage naming a field `tier_history` does not have
- **THEN** each returns `(Ann, 600)`, `(Bob, 90)`, `(Cy, 60)`, its SQL reads `tier_history` nowhere, and neither fails nor warns about `tier_qb`; with that broken `tier_qb`, selecting by `o.tier_at_sale.tier` fails with `tier_qb`'s own error

#### Scenario: A path no relationship continues
- **WHEN** the same population selects `sum(o.amount)` by `o.nothing.tier`, then by `c.name` with the filter `o.nothing.tier = 'x'`, then `count(o.nothing.tier)` by `c.name`, then `sum(o.amount)` by `o.tier_at_sale.nothing.x`
- **THEN** the first three fail with `UnresolvableDimensionRelationshipError` reading `Cannot resolve dimension 'o.nothing.tier': not a valid relationship path from 'o'. 'nothing' is not a valid relationship chain: hop 'nothing' does not resolve from dataset 'o'`, the fourth with the same error naming `'o.tier_at_sale.nothing.x'`, the start `'o'` and the chain `'tier_at_sale.nothing'`, and none names a relation SLayer minted

### Requirement: An unnest operand reads a path's rows per row of an earlier alias
For each row of the alias its path begins at, an unnest operand SHALL read the rows that path reaches: the rows of the
dataset a relationship path reaches, filtered by that dataset's filters and row-level policy, or one row per non-NULL
element of a list field, repeats kept (`queries/list-children`), its value the operand's one column, named by
`column`, else by the operand's alias. A relationship path MAY reach or cross a query-backed dataset, and SHALL
then read the rows it reads when that dataset is a table holding the same rows. A `cross` join SHALL keep each pairing of a row and a row its path reaches, an
`inner` join with `on` those its `on` holds for, and a `left` join every row of the left side, null-padded where none
remains. A measure through the unnest alias SHALL count each of its rows once per cell; one through another alias each
of that alias's rows once per cell (Axiom 16).

#### Scenario: A relationship path
- **WHEN** the shop model declares a one-to-many relationship `orders` from `customers` to `orders`, and runs `{"population": {"dataset": "customers", "alias": "c", "joins": [{"type": "cross", "unnest": "c.orders", "alias": "o"}]}, "dimensions": ["c.region"], "metrics": ["o.revenue", "c.customer_count"], "order": [{"field": "c.region", "direction": "asc"}]}`
- **THEN** it returns `(APAC, 210.0, 1)`, `(EU, 247.5, 2)`, `(US, 68.0, 1)`

#### Scenario: A list field under a left join
- **WHEN** customers hold `tags` `[a, b]`, `[b, b, NULL]`, `[]` and `NULL`, and a query joins `{"type": "left", "unnest": "c.tags", "alias": "u", "column": "tag", "on": "true"}`, selecting the joined-row count and `c.customer_count` by `u.tag`
- **THEN** it returns `(a, 1, 1)`, `(b, 3, 2)` and `(NULL, 2, 2)`

#### Scenario: A relationship path into a query-backed dataset
- **WHEN** over the data of `References into a joined relation` › Scenario: A path from an alias into a query-backed dataset, `orders` also declaring `customer` to `customers` on `customer_id = id`, queries whose population adds the join `{"type": "cross", "unnest": "o.tier_at_sale", "alias": "t"}`, then `{"type": "cross", "unnest": "c.orders.tier_at_sale", "alias": "t"}`, then `{"type": "left", "unnest": "o.tier_at_sale", "alias": "t", "on": "true"}`, each select `sum(o.amount)` by `t.tier`
- **THEN** the first two return `(bronze, 90)`, `(gold, 600)`, `(silver, 600)` and the third those and `(NULL, 60)`

#### Scenario: An interval relationship path into a query-backed dataset
- **WHEN** `tier_at_sale` carries the interval condition of `References into a joined relation` › Scenario: An interval relationship into a query-backed dataset, and the `cross` join of `o.tier_at_sale` aliased `t` selects `sum(o.amount)` by `t.tier`
- **THEN** it returns `(bronze, 50)`, `(gold, 500)`, `(silver, 100)`
