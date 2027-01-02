# queries/joined-relations Specification

## Purpose
A query's population as a joined relation: aliased datasets and stages under any SQL join, whose rows are SQL's rows,
whose aggregations count the rows of the aliases they read once, and whose aliases' measures each count their own source rows once.

## Requirements

### Requirement: A population may be a joined relation
A query's `population` SHALL accept a joined-relation object: `dataset` (a stored dataset or a sibling stage, named as
a string `population` names one), an optional `alias`, and `joins`, a list of joins applied left to right. Each join
SHALL carry `type` (`inner`, `left`, `right`, `full` or `cross`) and either an operand (`dataset` with an optional
`alias`), an unnest operand (`unnest`, a path from an alias to its left, with a required `alias` and, for a list, an
optional `column`), or a nested joined-relation object in `relation`, which stands for a parenthesised join. An
`inner`, `left`, `right` or `full` join SHALL carry exactly one of `on` (a Mode B boolean expression), `using` (a
non-empty list of field names present on both sides) or `natural: true` (every field name both sides share); a `cross`
join SHALL carry none of them; an unnest operand's join SHALL be `cross`, `inner` or `left`, and an `inner` or `left`
one SHALL carry `on`. An alias SHALL default to its operand's name, and aliases SHALL be unique within the population,
nested joins included. Each of these SHALL be refused at construction with a typed error naming the join or the alias:
a duplicate alias; a join with a missing, extra or malformed key; an `on` that reads an aggregate, a metric or an alias
that is neither its own nor to its left; a `using` field missing on one side; an unnest path whose first segment is no
alias to its left, an unnest operand without `alias`, or under a `right` or `full` join. An operand naming no stored
dataset or sibling stage, an unnest path that reaches neither a dataset nor a list field, a `column` on a path that
reaches a dataset, and a `using` or `natural` key that is a metric on either side, SHALL fail before any database is
read, and when the query is saved. A query whose population is a joined relation SHALL be saved, stored and loaded as
written.

#### Scenario: A self-join
- **WHEN** the scott model runs `{"population": {"dataset": "emp", "alias": "e", "joins": [{"type": "inner", "dataset": "emp", "alias": "m", "on": "e.mgr = m.empno"}]}, "dimensions": ["e.job"], "metrics": ["e.emp_count", "m.emp_count", "m.sum_sal"], "order": [{"field": "e.job", "direction": "asc"}]}`
- **THEN** it returns `(ANALYST, 2, 1, 2975.00)`, `(CLERK, 4, 4, 11300.00)`, `(MANAGER, 3, 1, 5000.00)`, `(SALESMAN, 4, 1, 2850.00)`

#### Scenario: Construction refusals
- **WHEN** joined populations are constructed with two operands aliased `e`; an `inner` join with neither `on`, `using` nor `natural`; a `cross` join with an `on`; an `on` of `e.sal > m.sal` on the join that introduces `e`'s left neighbour; an `on` of `sum(e.sal) > 0`; an unnest operand `x.tags` with no alias `x` to its left; an unnest operand with no `alias`; and an unnest operand under a `full` join
- **THEN** each fails at construction with the typed error naming the alias or the join, and nothing executes

#### Scenario: A metric as a join key
- **WHEN** a join's `using` names `sum_sal`, a metric of `emp`
- **THEN** the query fails with the typed error naming `sum_sal`, before any database is read

#### Scenario: A parenthesised join
- **WHEN** `emp e` is `left`-joined to the nested relation `pet p` `inner`-joined to `emp o` on `p.empno = o.empno`, on `e.empno = o.empno`, and the query selects `e.emp_count` and `p.pet_count`
- **THEN** it returns `(14, 7)`: every employee, and the seven pets that have an owner

#### Scenario: A saved unnest operand
- **WHEN** a query whose population joins `{"type": "cross", "unnest": "c.tags", "alias": "u", "column": "tag"}` is saved as a query-backed dataset, loaded and run, and another whose unnest path `c.nothing` reaches nothing is saved
- **THEN** the first returns the rows the unsaved query returns, and the second is refused when saved with the typed error naming `c.nothing`

### Requirement: A joined relation's rows are SQL's rows
A joined relation's rows SHALL be the rows standard SQL returns for its joins: an inner join's matched pairs, an outer
join's null-padded rows, a cross join's product, a row repeated for each of its matches. A query listing raw rows SHALL
return one row per joined row passing the field filters. An aggregated query SHALL return one row per distinct
combination of its dimensions among the joined rows passing the field filters, NULL being a value like any other, or
one row with no dimensions. `using` SHALL join on the equality of each named field of the two sides, and `natural` on
every field name both sides share; the columns stay alias-qualified.

#### Scenario: Raw rows of each join type
- **WHEN** the self-join `emp e` to `emp m` on `e.mgr = m.empno` lists raw rows of `e.ename` and `m.ename` as `inner`, `left`, `right`, `full` and `cross`
- **THEN** they hold 13, 14, 21, 22 and 196 rows

#### Scenario: A join reading only fields
- **WHEN** `emp` is `left`-joined to `dept` on `emp.deptno = dept.deptno`, filtered by `emp.sal > 2900`, with dimensions `emp.ename` and `dept.dname` ordered by `emp.ename`
- **THEN** it returns `(FORD, RESEARCH)`, `(JONES, RESEARCH)`, `(KING, ACCOUNTING)`, `(SCOTT, RESEARCH)`

#### Scenario: USING
- **WHEN** `emp e` is `inner`-joined to `dept d` with `using: ["deptno"]` and the query selects `d.dname` and `e.emp_count` by `d.dname`
- **THEN** it returns `(ACCOUNTING, 3)`, `(RESEARCH, 5)`, `(SALES, 6)`

### Requirement: An alias's measures count their own source rows once
A metric reached through an alias SHALL be evaluated over its alias's source rows: in each result row, the rows of
the alias's operand from which at least one joined row of that result row derives, among the joined rows passing every
field filter, each counted once. A joined row null-padded on the alias's side SHALL derive from none of them. A result
row with no such source row SHALL be kept and take the metric's empty value. Each metric in a query SHALL be evaluated
this way on its own, and a field filter SHALL restrict through the joined rows it keeps, never one conjunct at a time.

#### Scenario: Each join type of a self-join
- **WHEN** the self-join `emp e` to `emp m` on `e.mgr = m.empno` selects `e.emp_count`, `e.sum_sal`, `m.emp_count` and `m.sum_sal` with no dimensions, as `inner`, `left`, `right`, `full` and `cross`
- **THEN** they return `(13, 24025.00, 6, 19275.00)`, `(14, 29025.00, 6, 19275.00)`, `(13, 24025.00, 14, 29025.00)`, `(14, 29025.00, 14, 29025.00)` and `(14, 29025.00, 14, 29025.00)`

#### Scenario: A many-to-many join on both sides
- **WHEN** `bonus b` is `inner`-joined to `emp e` on `b.ename = e.ename` and `left`-joined to `pet p` on `p.empno = e.empno`, selecting `e.sum_sal`, `b.bonus_count`, `b.sum_bonus` and `p.pet_count` by `e.ename`
- **THEN** it returns `(JONES, 2975.00, 2, 500.00, 3)` and `(KING, 5000.00, 1, 1000.00, 0)`

#### Scenario: A range join
- **WHEN** `emp e` is `inner`-joined to `salgrade s` on `e.sal BETWEEN s.losal AND s.hisal`, selecting `e.emp_count` and `s.grade_count` by `e.deptno`
- **THEN** it returns `(10, 3, 3)`, `(20, 5, 2)`, `(30, 6, 4)`

#### Scenario: An empty group keeps the empty value
- **WHEN** `dept d` is `left`-joined to `emp e` on `e.deptno = d.deptno`, selecting `e.emp_count`, `e.sum_sal` and `e.avg_sal` by `d.dname`
- **THEN** the `OPERATIONS` row is `(OPERATIONS, 0, NULL, NULL)`, beside `(ACCOUNTING, 3, 8750.00, 2916.67)`, `(RESEARCH, 5, 10875.00, 2175.00)` and `(SALES, 6, 9400.00, 1566.67)`

#### Scenario: A filter on another alias restricts the measure
- **WHEN** `emp e` is `inner`-joined to `dept d` on `e.deptno = d.deptno`, filtered by `d.loc = 'NEW YORK'`, selecting `e.sum_sal` and `e.emp_count` by `e.job`
- **THEN** it returns `(CLERK, 1300.00, 1)`, `(MANAGER, 2450.00, 1)`, `(PRESIDENT, 5000.00, 1)`

#### Scenario: Filters restrict jointly
- **WHEN** the `inner` self-join `emp e` to `emp m` on `e.mgr = m.empno` is filtered by `e.deptno = 30` and `e.sal > 2900` and selects `m.emp_count`
- **THEN** it returns `0`: no single employee of department 30 earns more than 2900, though `BLAKE` (department 30) and `JONES` (2975) both report to `KING`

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

### Requirement: An alias's row identity
An alias's source row SHALL be identified by its operand's `primary_key`, compared so that a key with a NULL component
still identifies its row, and SHALL be told apart from a row null-padded on its side whatever its key holds. An
operand with no `primary_key` SHALL identify its rows by one row number per statement, the same for every reader of
those rows. A grouped stage operand SHALL be identified by its grain, and a raw-row stage operand by one row number per
statement. An unnest operand over a relationship path SHALL be identified as an operand of the dataset it reaches, and
one over a list field by one row number per statement, each element row its own.

#### Scenario: A key with a NULL component
- **WHEN** a dataset `bonus2` whose `primary_key` is all of `ename`, `job`, `sal` and `comm` holds `(JONES, MANAGER, 2975, 200)`, `(JONES, MANAGER, 2975, 300)` and `(JONES, MANAGER, 2975, NULL)`, and `emp e` is `left`-joined to it as `b` on `b.ename = e.ename`, selecting `b.bonus_count` by `e.ename` filtered by `e.ename = 'JONES'`
- **THEN** it returns `(JONES, 3)`

#### Scenario: A keyless operand under a self-join
- **WHEN** a dataset with no `primary_key` holding two equal rows is `full`-joined to itself on a predicate that matches every pair, and the query selects its `count(*)` metric through each alias
- **THEN** each alias counts `2`, on every run

#### Scenario: Repeated list elements are rows of their own
- **WHEN** a customer's `tags` list is `[b, b]`, and a query joins `customers c` to the unnest operand `c.tags` aliased `u` with `column` `tag`, counting the joined rows by `u.tag`
- **THEN** it counts `2` for `b`

### Requirement: Measures never change a joined query's rows
Adding a metric to, or removing one from, a query whose population is a joined relation SHALL NOT change its rows
or any other column's values, before measure-typed filters, order and limit.

#### Scenario: Same groups with different measures
- **WHEN** the `left` join of `dept d` to `emp e` on `e.deptno = d.deptno` selects `d.dname` with `e.emp_count`, with `d.dept_count`, and with no metric
- **THEN** all three return the four department names and the shared columns agree

### Requirement: Dataset filters and row-level policy apply to every alias
Every alias of a dataset SHALL read only the rows its dataset's `filters` and the session's row-level policy admit,
before any join; a stage operand SHALL read the stage's rows.

#### Scenario: A policy under a self-join
- **WHEN** a session policy admits only `emp` rows of department 20 and the `left` self-join `emp e` to `emp m` on `e.mgr = m.empno` selects `e.emp_count` and `m.emp_count`
- **THEN** it returns `(5, 3)`: department 20's five employees, and their managers within department 20, `JONES`, `SCOTT` and `FORD`; `JONES`'s manager `KING` is not admitted, so `JONES`'s row is null-padded

### Requirement: Stages as operands
A sibling stage SHALL be an operand like a dataset, its columns its fields; a grouped stage SHALL contribute its rows
once each, and a raw-row stage its rows with duplicates.

#### Scenario: A top-N stage as a filter
- **WHEN** a stage `t` groups `emp` by `deptno`, ordered by `sum_sal` descending with limit 2, and `emp e` is `inner`-joined to `t` on `e.deptno = t.deptno`, selecting `e.sum_sal` by `e.job`
- **THEN** it returns `(ANALYST, 6000.00)`, `(CLERK, 2850.00)`, `(MANAGER, 5825.00)`, `(SALESMAN, 5600.00)`

#### Scenario: A stage with repeated rows does not inflate a measure
- **WHEN** a raw-row stage `t` lists `deptno` of the salesmen (four rows of `30`) and `emp e` is `inner`-joined to `t` on `e.deptno = t.deptno`, selecting `e.sum_sal` by `e.job`
- **THEN** it returns `(CLERK, 950.00)`, `(MANAGER, 2850.00)`, `(SALESMAN, 5600.00)`

### Requirement: An extension applies to every alias of its dataset
An extension of a dataset SHALL apply to every alias whose operand is that dataset.

#### Scenario: An extension metric through two aliases
- **WHEN** a query extends `emp` with a metric `max_sal` defined as `max(sal)` and the `inner` self-join `emp e` to `emp m` on `e.mgr = m.empno` selects `e.max_sal` and `m.max_sal`
- **THEN** it returns `(3000.00, 5000.00)`

### Requirement: Joined relations run on every Tier-1 database
Every join type, a non-equality `on`, `using` and `natural` SHALL return the same rows on every Tier-1 database. A
construct a database lacks SHALL be emulated with the same rows. Where emulation is impossible, the query SHALL fail on
that database with a typed error naming the construct and the database, before any SQL executes, and the construct
SHALL be listed on the compliance page.

#### Scenario: FULL JOIN where the database lacks it
- **WHEN** the `full` self-join scenario runs on MySQL
- **THEN** it returns `(14, 29025.00, 14, 29025.00)`, as on every other Tier-1 database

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

### Requirement: An aggregation counts the rows of the aliases it reads once
A joined relation SHALL have no fields of its own: a field read through an alias, in an aggregation's source, a
dimension, a filter or an order key, SHALL be that alias's field, read over the alias's to-one hop. An aggregation
whose source reads fields of one alias SHALL be evaluated as a metric reached through that alias is (An alias's
measures count their own source rows once): over the alias's source rows from which at least one joined row of the
result row derives, each counted once. One whose source reads fields of several aliases SHALL be evaluated over their
**joint rows**: the distinct combinations of those aliases' source rows from which at least one joined row of the
result row derives, each counted once; a combination MAY be null-padded on some of those aliases, never on all, and
reads NULL for a padded alias's fields. One whose source reads no alias (`count(*)`) SHALL be counted over the joined
rows. A join's `on` SHALL be read against its operands as before.

#### Scenario: A plain sum beside a metric
- **WHEN** the self-join `emp e` to `emp m` on `e.mgr = m.empno` selects `count(e.empno)`, `sum(e.sal)`, `count(m.empno)` and `sum(m.sal)` with no dimensions, as `inner`, `left`, `right`, `full` and `cross`
- **THEN** they return `(13, 24025.00, 6, 19275.00)`, `(14, 29025.00, 6, 19275.00)`, `(13, 24025.00, 14, 29025.00)`, `(14, 29025.00, 14, 29025.00)` and `(14, 29025.00, 14, 29025.00)`: the figures `e.emp_count`, `e.sum_sal`, `m.emp_count` and `m.sum_sal` return

#### Scenario: Grouped by another alias's field
- **WHEN** the `inner` self-join selects `sum(m.sal)` and `avg(m.sal)` by `e.job`, ordered by `e.job`
- **THEN** it returns `(ANALYST, 2975.00, 2975.00)`, `(CLERK, 11300.00, 2825.00)`, `(MANAGER, 5000.00, 5000.00)`, `(SALESMAN, 2850.00, 2850.00)`

#### Scenario: Joint rows
- **WHEN** `emp e` is `inner`-joined to `emp m` on `e.mgr = m.empno` and `cross`-joined to `dept d`, selecting `sum(m.sal + 0 * e.sal)`, `sum(m.sal)` and `count(*)`
- **THEN** it returns `(43650.00, 19275.00, 52)`: the thirteen employee-manager pairs once each, the six managers once each, and the joined rows

#### Scenario: A null-padded combination
- **WHEN** the `left` self-join selects `count(e.empno + m.empno)` and `count(e.empno)`
- **THEN** it returns `(13, 14)`: `KING`'s combination is null-padded on `m`, so its sum is NULL and is not counted

#### Scenario: A value merged from two aliases
- **WHEN** `emp e` is `full`-joined to `dept d` on `e.deptno = d.deptno`, selecting `count(coalesce(e.deptno, d.deptno))`, `count_distinct(coalesce(e.deptno, d.deptno))`, `count(e.empno)` and `count(d.deptno)`
- **THEN** it returns `(15, 4, 14, 4)`: fourteen employee-department pairs and department 40 alone

#### Scenario: Compared with a one-row stage's value
- **WHEN** stage `t` selects `min(emp.sal)` as `lo`, and the `inner` self-join selects `max(m.sal)` by `e.job` with the filter `max(m.sal) > t.lo`, ordered by `e.job`
- **THEN** it returns `(ANALYST, 2975.00)`, `(CLERK, 3000.00)`, `(MANAGER, 5000.00)`, `(SALESMAN, 2850.00)`

#### Scenario: A stored query changes its figure
- **WHEN** a query saved under v2.6.0 whose population is the `inner` self-join and whose metric is `sum(m.sal)` is loaded and run
- **THEN** it returns `19275.00`

### Requirement: A field of an alias is determined by that alias
A dimension, filter or order key reading fields of one alias SHALL be determined by that alias: a metric or
aggregation through the same alias SHALL be attributed to it with no `associated` warning, its result rows adding up
to the ungrouped value, and SHALL run under `to_many_handling: "error"`.

A set of aliases SHALL **pin** an alias `b` when the joined relation provably holds at most one row of `b` per
combination of their rows: when a join condition equates, as a top-level conjunct, every field of a primary key,
unique key or key unique by construction of `b` with a value of those aliases; when `b` is a stage of at most one
row by construction; or when one of them is an unnest operand of a list of `b`. Pinning SHALL be transitive: aliases
pin what the aliases they pin, together with them, pin. A condition under `or`, a comparison other than equality and
an equality that leaves a field of the key unequated SHALL pin nothing. This SHALL be the proof by which the
`repeated_rows` warning decides that a join repeats no row of an alias (An aggregation over rows a join may have
repeated is warned).

A dimension, filter or order key reading fields of an alias that the aliases an aggregation reads pin SHALL be
determined by those aliases' rows: the aggregation SHALL carry no `associated` warning for it, SHALL run under
`to_many_handling: "error"`, and SHALL be typed, wherever its home's determination of a key is asked (its grain, its
default ranking key, a partition key, a nested aggregation's grain), as the same aggregation is over a field reached
by a declared to-one relationship. Its rows SHALL be those association returns: each of its home rows counted once in
each result row it is associated with, whatever other alias repeats them. One reading fields of an alias they do not
pin SHALL keep associating, with its warning, and SHALL be refused under `"error"`.

#### Scenario: A metric by its own alias's field
- **WHEN** the `inner` self-join selects `m.sum_sal`, `m.emp_count` and `sum(m.sal)` by `m.job`, ordered by `m.job`, under the default mode and under `to_many_handling: "error"`
- **THEN** each returns `(ANALYST, 6000.00, 2, 6000.00)`, `(MANAGER, 8275.00, 3, 8275.00)`, `(PRESIDENT, 5000.00, 1, 5000.00)` with no warning

#### Scenario: A metric by another alias's field
- **WHEN** the `inner` self-join selects `m.sum_sal` by `e.job`
- **THEN** under the default mode it returns its rows with an `associated` warning naming `e.job`, and under `to_many_handling: "error"` it fails with the typed error naming `e.job`: `e.mgr = m.empno` equates no key of `e`, so `m` does not pin `e`

#### Scenario: A stage keyed by the join key
- **WHEN** the shop statement `WITH f AS (SELECT customer_id, MIN(created_at) AS fd FROM orders WHERE customer_id IS NOT NULL GROUP BY customer_id) SELECT DATE_TRUNC('quarter', f.fd) AS q, AGG(SUM(o.amount)) AS revenue FROM orders o JOIN f ON o.customer_id = f.customer_id GROUP BY 1` runs, and the same statement with `SUM(o.amount)`
- **THEN** each returns `(2024-01-01, 315.50)`, `(2024-04-01, 210.00)` with no warning, and the first runs under `to_many_handling: "error"`

#### Scenario: A dataset pinned by its primary key
- **WHEN** `orders o` is `left`-joined to `customers c` on `o.customer_id = c.id`, selecting `AGG(SUM(o.amount))` and `AGG(o.revenue)` by `c.region`, ordered by `c.region`, under the default mode and under `to_many_handling: "error"`, as a SLayer SQL statement and as a query object
- **THEN** each returns `(APAC, 210.00, 210.00)`, `(EU, 247.50, 247.50)`, `(US, 68.00, 68.00)`, `(NULL, 33.00, 33.00)` with no warning: the rows `orders` grouped by `customers.region` returns

#### Scenario: Right and full joins
- **WHEN** the join of `A dataset pinned by its primary key` is written `right` and `full`, selecting `AGG(SUM(o.amount))` by `c.region`
- **THEN** each returns its rows with no `associated` warning

#### Scenario: An unmatched home row
- **WHEN** `orders o` is `left`-joined to the stage `f` of `A stage keyed by the join key`, selecting `AGG(SUM(o.amount))` by `f.fd`
- **THEN** it returns one row per customer's first order date and `(NULL, 33.00)` for the order with no customer, with no warning

#### Scenario: Another alias repeats the home's rows
- **WHEN** `orders o` is joined to `f` as in `A stage keyed by the join key` and to `orders o2` on `o2.customer_id = o.customer_id`, selecting `AGG(SUM(o.amount))` by `f.fd`, and separately `SUM(o.amount)` by `f.fd`
- **THEN** the first returns `115.50`, `132.00`, `68.00` and `210.00` in date order with no `associated` warning, each order counted once, and the second carries a `repeated_rows` warning naming alias `o`

#### Scenario: Pinned through another alias
- **WHEN** `emp e` is `inner`-joined to `emp m` on `e.mgr = m.empno` and to `dept d` on `m.deptno = d.deptno`, selecting `AGG(SUM(e.sal))` by `d.dname`
- **THEN** its rows add up to `24025.00` with no warning: `e` pins `m`, and `m` pins `d`

#### Scenario: Joint rows pin an alias
- **WHEN** the join of `Pinned through another alias` selects `AGG(SUM(e.sal + 0 * m.sal))` by `d.dname`
- **THEN** its rows add up to `24025.00` with no warning

#### Scenario: A further condition beside the key equality
- **WHEN** `orders o` is `left`-joined to `customers c` on `o.customer_id = c.id AND c.tier = 'gold'`, selecting `AGG(SUM(o.amount))` by `c.region`
- **THEN** it returns its rows, adding up to `558.50`, with no warning

#### Scenario: A filter on the joined relation
- **WHEN** the statement of `A dataset pinned by its primary key` adds `WHERE c.region = 'EU'`, under `to_many_handling: "error"`
- **THEN** it returns `(EU, 247.50, 247.50)` with no warning

#### Scenario: Conditions that pin nothing
- **WHEN** `orders o` is joined to `customers c` on `o.customer_id = c.id OR c.tier = 'gold'`, and separately to `orders o2` on `o2.customer_id = o.customer_id`, each selecting `AGG(SUM(o.amount))` by a field of the other alias
- **THEN** each returns its rows with an `associated` warning naming that field, and fails under `to_many_handling: "error"`

#### Scenario: A one-row stage and an unnested list
- **WHEN** a stage of one row by construction is `cross`-joined to `orders o` and `AGG(SUM(o.amount))` is grouped by the stage's column; and a list field of a dataset alias `d` is unnested as `u` and an aggregation over `u.value` is grouped by a field of `d`
- **THEN** each returns its rows with no `associated` warning

#### Scenario: Ranked, nested and partitioned aggregations
- **WHEN** the join of `A dataset pinned by its primary key` selects, by `c.region`, each of `AGG(LAST(o.amount))`, `AGG(LAST(o.amount, o.created_at))` and `AGG(AVG(SUM(o.amount) PER (o.status)))`, by `o.status` `AGG(SUM(SUM(o.amount) PER (c.region)))`, and by `o.status` and `c.region` `AGG(SUM(o.amount, partition_by=c.region))`, under the default mode and under `to_many_handling: "error"`
- **THEN** each returns the rows and warnings of the same aggregation over `orders` reading `customers.region` through the declared relationship: `(APAC, 210.00)`, `(EU, 120.00)`, `(US, 8.00)`, `(NULL, 33.00)` for each `LAST`, and `(APAC, 210.00)`, `(EU, 123.75)`, `(US, 34.00)`, `(NULL, 33.00)` for the nested average, with no `associated` warning

### Requirement: An aggregation over rows a join may have repeated is warned
A column of a raw-row stage SHALL remember the alias whose rows it reads, when the stage's population is a joined
relation whose joins may repeat that alias's rows: when the other aliases are not each reached from it over a join
that provably matches at most one of their rows — a join whose condition equates, for every field of a primary key or
unique key of the other operand, that field with a value of the aliases already joined. A column of a stage reading
such a column unchanged SHALL remember the same, through any number of raw-row stages, a row limit or offset, a
`union all` any of whose branches remembers it, an `intersect all` any of whose inputs remembers it and none of
whose inputs is a grouped stage or a stage keeping distinct rows, and an `except all` whose first input remembers
it; a grouped stage, a stage keeping distinct rows, and a `union`,
`intersect` or `except` without `all` SHALL forget it, and so SHALL a stored query-backed dataset. A duplicate-sensitive
aggregation whose source reads such a column SHALL keep its value over the stage's rows and SHALL put one
`repeated_rows` warning on the response, naming the aggregation as the query wrote it, its place, the alias and the
join that may repeat its rows, and the fix in the query's language: for a query object, the same aggregation in the
query whose population is the joined relation. Every aggregation SHALL be duplicate-sensitive except `min`, `max`,
`count_distinct`, `count_distinct_approx`, `sum_distinct`, `avg_distinct`, `first`, `last` and `collect`; a custom
aggregation SHALL be duplicate-sensitive. An aggregation whose source reads no such column (`count(*)` included) SHALL
carry no such warning.

#### Scenario: A plain sum over a joined stage
- **WHEN** stage `s` lists raw rows of `e.ename` and `m.sal` (as `m_sal`) of the `inner` self-join `emp e` to `emp m` on `e.mgr = m.empno`, and the next query object selects `sum(s.m_sal)`, `s.m.sum_sal` and `count(*)`
- **THEN** it returns `(43650.00, 19275.00, 13)` with one `repeated_rows` warning naming `sum(s.m_sal)`, alias `m` and the join on `e.mgr = m.empno`

#### Scenario: Through a further stage, a limit and a union
- **WHEN** a raw-row stage `t` reads `s.m_sal` unchanged with limit 100, a stage `u` is `t` `union all` `t`, and query objects select `sum(t.m_sal)` and `sum(u.m_sal)`
- **THEN** they return `43650.00` and `87300.00`, each with the warning

#### Scenario: A stage that forgets
- **WHEN** a stage groups `s` by `s.m_sal`, another keeps the distinct rows of `s.m_sal`, and query objects sum each stage's `m_sal`
- **THEN** each returns its figure with no `repeated_rows` warning

#### Scenario: A join that repeats nothing the aggregation reads
- **WHEN** a raw-row stage lists `e.sal` and `d.deptno` of `emp e` `inner`-joined to `dept d` on `e.deptno = d.deptno`, and the next query object selects the sum of each
- **THEN** it returns `(29025.00, 310)` with one warning, for the sum of `d.deptno`: `deptno` is `dept`'s primary key, so the join repeats no row of `e`

#### Scenario: Aggregations a repeated row cannot change
- **WHEN** the query object of `A plain sum over a joined stage` selects `min`, `max`, `count_distinct`, `count_distinct_approx`, `sum_distinct`, `avg_distinct`, `first`, `last` and `collect` of `s.m_sal`, and `array_agg(s.m_sal)`
- **THEN** each of the first nine returns the value it returns over the six managers' own rows, with no warning, and `array_agg` returns thirteen elements with the warning

#### Scenario: A stored query-backed dataset
- **WHEN** stage `s` is saved as a query-backed dataset `pairs` and a query selects `sum(pairs.m_sal)`
- **THEN** it returns `43650.00` with no `repeated_rows` warning

### Requirement: A measure past an alias counts the rows its alias reaches
A dataset read through an alias — over a relationship of the alias's operand in either direction, an alias a stage
operand carries, or a relationship a metric's own definition crosses — SHALL hold only the rows the alias's rows reach
there, the alias's rows being those the joined rows passing every field filter derive from. An aggregation homed on
such a dataset SHALL count those rows, each once, in each result row: with no dimension and no filter it SHALL NOT
count a row no row of the alias reaches. It SHALL reach every other alias back along its own written path, through the
joined rows: a dimension or a filter reading another alias groups or restricts it through the joined rows of its own
alias, never through another route between the datasets, and field filters restrict it jointly. A saved metric and the
same aggregation written by hand SHALL return the same figure, in a metric, a filter, an order key and a
re-aggregation alike. The restriction SHALL carry no warning, SHALL hold under every `to_many_handling` mode, and
SHALL read each dataset after its own dataset filters and row-level policy. A dimension the home determines SHALL be
attributed with no warning; one it does not SHALL associate with its warning. A query whose figure this changes SHALL
carry no read-path notice.

In the scenarios, the self-join is `emp e` joined to `emp m` on `e.mgr = m.empno`, `inner` unless stated; stage `s1`
lists the raw rows of `x.empno` over `emp x` `inner`-joined to `dept d` on `x.deptno = d.deptno`, and the stage join is
`emp e` `inner`-joined to `s1 m` on `e.mgr = m.empno`.

#### Scenario: A stored relationship past an alias
- **WHEN** the self-join selects `m.emp_to_dept.dept_count` and `count(m.emp_to_dept.deptno)` with no dimensions
- **THEN** it returns `(3, 3)`: the departments of the six managers, department 40 not among them

#### Scenario: A condition in the join restricts it
- **WHEN** the self-join's `on` is `e.mgr = m.empno AND e.ename = 'SMITH'` and it selects the same two metrics
- **THEN** it returns `(1, 1)`: `SMITH`'s manager `FORD`'s department

#### Scenario: A stage operand that itself joins
- **WHEN** the stage join selects `m.x.sum_sal`, `m.x.emp_count`, `sum(m.x.sal)` and `m.d.dept_count`
- **THEN** it returns `(19275.00, 6, 19275.00, 3)`; with `AND e.ename = 'SMITH'` in its `on`, `(3000.00, 1, 3000.00, 1)`

#### Scenario: Grouped by another alias's field
- **WHEN** the self-join selects `m.emp_to_dept.dept_count` by `e.job`, ordered by `e.job`
- **THEN** it returns `(ANALYST, 1)`, `(CLERK, 3)`, `(MANAGER, 1)`, `(SALESMAN, 1)` with an `associated` warning naming `e.job`: each job's employees' managers' departments

#### Scenario: A stage operand grouped by another alias's field
- **WHEN** the stage join selects `m.x.sum_sal` and `m.x.emp_count` by `e.job`, ordered by `e.job`
- **THEN** it returns `(ANALYST, 2975.00, 1)`, `(CLERK, 11300.00, 4)`, `(MANAGER, 5000.00, 1)`, `(SALESMAN, 2850.00, 1)`; filtered by `e.job = 'CLERK'` with no dimension, `(11300.00, 4)`

#### Scenario: Filters on another alias restrict jointly
- **WHEN** the self-join selects `m.emp_to_dept.dept_count` filtered by `e.ename = 'SMITH'`, and filtered by `e.deptno = 30` and `e.sal > 2900`
- **THEN** they return `1` and `0`

#### Scenario: A plain stage's relationship past its alias
- **WHEN** stage `s` lists the raw rows of `emp.empno` and `emp.deptno` of the clerks, and `s x` is `inner`-joined to `dept d` on `x.deptno = d.deptno`, filtered by `d.dname = 'SALES'`, selecting `x.dept.dept_count` and `x.emp_count`
- **THEN** it returns `(1, 1)`; without the filter, `(3, 4)`

#### Scenario: A null-padded alias reaches nothing
- **WHEN** the `left` self-join selects `m.emp_to_dept.dept_count` by `e.job`
- **THEN** the `PRESIDENT` row is `(PRESIDENT, 0)`, beside `(ANALYST, 1)`, `(CLERK, 3)`, `(MANAGER, 1)`, `(SALESMAN, 1)`

#### Scenario: A left join padded by its condition
- **WHEN** `dept d` is `left`-joined to `emp e` on `e.deptno = d.deptno AND e.job = 'CLERK'`, selecting `e.emp_to_manager.emp_count` by `d.dname`
- **THEN** it returns `(ACCOUNTING, 1)`, `(OPERATIONS, 0)`, `(RESEARCH, 2)`, `(SALES, 1)`: the clerks' managers `CLARK`; `FORD` and `SCOTT`; `BLAKE`

#### Scenario: A full join
- **WHEN** `emp e` is `full`-joined to `dept d` on `e.deptno = d.deptno`, selecting `e.emp_to_dept.dept_count` and `d.dept_count`
- **THEN** it returns `(3, 4)`: department 40 is a row of `d`, and no row of `e` reaches it

#### Scenario: A metric whose definition reads another dataset
- **WHEN** a query extension of `emp` defines `dept_n` as `count(dept.deptno)` and `max_dname` as `max(dept.dname)`, and the self-join selects `m.dept_n` and `m.max_dname`
- **THEN** it returns `(3, SALES)`; with `AND e.ename = 'SMITH'` in its `on`, `(1, RESEARCH)`

#### Scenario: Attributed by a field on its own path
- **WHEN** the self-join selects `m.emp_to_dept.dept_count` by `m.emp_to_dept.dname`, ordered by it, under the default mode and under `to_many_handling: "error"`
- **THEN** each returns `(ACCOUNTING, 1)`, `(RESEARCH, 1)`, `(SALES, 1)` with no warning

#### Scenario: Associated by its alias's own field
- **WHEN** the self-join selects `m.emp_to_dept.dept_count` by `m.job`, ordered by `m.job`
- **THEN** it returns `(ANALYST, 1)`, `(MANAGER, 3)`, `(PRESIDENT, 1)` with an `associated` warning naming `m.job`

#### Scenario: Ungrouped under the error mode
- **WHEN** the self-join selects `m.emp_to_dept.dept_count` with no dimensions under `to_many_handling: "error"`
- **THEN** it returns `3` with no warning

#### Scenario: As a filter and an order key
- **WHEN** the self-join selects `m.emp_to_dept.dept_count` by `e.job` with the filter `m.emp_to_dept.dept_count > 1`, and, without the filter, ordered by that metric descending with limit 1
- **THEN** each returns `(CLERK, 3)`

#### Scenario: Re-aggregated
- **WHEN** the self-join selects the greatest `m.emp_to_dept.dept_count` over the cells of `e.job`, with no dimensions
- **THEN** it returns `3`

#### Scenario: A keyless carried alias
- **WHEN** stage `t` lists the raw rows of `x.k` over `dup x` `inner`-joined to `ids i` on `i.id = x.k`, and `ids e` is `inner`-joined to `t m` on `e.id = m.k`, selecting `m.x.n`
- **THEN** it returns `2`: `dup`'s two equal rows, each once; with `AND e.id = 2` in the outer `on`, `0`

#### Scenario: Under a row-level policy
- **WHEN** a session policy admits only `emp` rows of department 20 and the `left` self-join selects `e.emp_to_dept.dept_count` and `m.emp_to_dept.dept_count`
- **THEN** it returns `(1, 1)`

#### Scenario: A statement and its query objects agree
- **WHEN** the statement `SELECT AGG(m.rev) FROM scott_model.emp e JOIN (SELECT x.empno, x.sum_sal AS rev FROM scott_model.emp x JOIN scott_model.dept d ON x.deptno = d.deptno) m ON e.mgr = m.empno` is run, then with `AND e.ename = 'SMITH'` in the outer `ON`, then with `e.job` selected and grouped by
- **THEN** they return `19275.00`, `3000.00`, and `(ANALYST, 2975.00)`, `(CLERK, 11300.00)`, `(MANAGER, 5000.00)`, `(SALESMAN, 2850.00)`, as the query objects each converts to do

#### Scenario: No read-path notice
- **WHEN** any query of this requirement is run
- **THEN** its response carries no read-path notice
