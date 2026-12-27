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

### Requirement: A plain aggregate over a joined relation counts its rows
An aggregation whose source reads only fields of the joined relation, reached through its aliases, SHALL be homed on
the joined relation and counted over its rows passing the field filters, a row repeated by a join counted each time.

#### Scenario: A plain sum beside a metric
- **WHEN** the `inner` self-join `emp e` to `emp m` on `e.mgr = m.empno` selects `sum(m.sal)` and `m.sum_sal`
- **THEN** it returns `(43650.00, 19275.00)`

#### Scenario: A cross join
- **WHEN** the `cross` self-join of `emp e` and `emp m` selects `sum(e.sal)` and `e.sum_sal`
- **THEN** it returns `(406350.00, 29025.00)`

### Requirement: References into a joined relation
A reference whose first segment names an alias of the joined population SHALL be anchored at the joined relation,
the alias its first hop; the rest of its path SHALL follow the alias's operand's relationships as from that operand. A
bare metric name SHALL resolve to the metric of the one alias whose operand has it, and SHALL fail with a typed error
naming the aliases when several have it or none does.

#### Scenario: A path beyond an alias
- **WHEN** the `inner` self-join `emp e` to `emp m` on `e.mgr = m.empno` selects `m.dept.dname` and `e.emp_count` by `m.dept.dname`
- **THEN** each manager's department name groups the employees reporting to that manager, and the counts sum to 13

#### Scenario: An ambiguous bare metric
- **WHEN** the self-join selects the bare metric `sum_sal`
- **THEN** it fails with the typed error naming `e` and `m`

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
`column`, else by the operand's alias. A `cross` join SHALL keep each pairing of a row and a row its path reaches, an
`inner` join with `on` those its `on` holds for, and a `left` join every row of the left side, null-padded where none
remains. A measure through the unnest alias SHALL count each of its rows once per cell; one through another alias each
of that alias's rows once per cell (Axiom 16).

#### Scenario: A relationship path
- **WHEN** the shop model declares a one-to-many relationship `orders` from `customers` to `orders`, and runs `{"population": {"dataset": "customers", "alias": "c", "joins": [{"type": "cross", "unnest": "c.orders", "alias": "o"}]}, "dimensions": ["c.region"], "metrics": ["o.revenue", "c.customer_count"], "order": [{"field": "c.region", "direction": "asc"}]}`
- **THEN** it returns `(APAC, 210.0, 1)`, `(EU, 247.5, 2)`, `(US, 68.0, 1)`

#### Scenario: A list field under a left join
- **WHEN** customers hold `tags` `[a, b]`, `[b, b, NULL]`, `[]` and `NULL`, and a query joins `{"type": "left", "unnest": "c.tags", "alias": "u", "column": "tag", "on": "true"}`, selecting the joined-row count and `c.customer_count` by `u.tag`
- **THEN** it returns `(a, 1, 1)`, `(b, 3, 2)` and `(NULL, 2, 2)`
