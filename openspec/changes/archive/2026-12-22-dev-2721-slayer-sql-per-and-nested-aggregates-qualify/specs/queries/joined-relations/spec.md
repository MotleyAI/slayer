## MODIFIED Requirements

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

## ADDED Requirements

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
