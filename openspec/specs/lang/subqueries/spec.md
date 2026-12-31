# lang/subqueries Specification

## Purpose
Subqueries inside expressions in SLayer SQL: scalar, `EXISTS`, `IN`, `NOT IN` and quantified comparisons, uncorrelated
or correlated, with standard SQL's three-valued results and Ossie Layer 2's `AGG` evaluation inside them (§7.3).

## Requirements

### Requirement: A subquery is accepted in every expression position
A parenthesised query SHALL be accepted, under every conformance, as a scalar subquery wherever an expression is —
the select list, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, and inside another subquery — and as the operand of
`EXISTS`, `IN`, `NOT IN` and a comparison quantified by `ANY`, `SOME` or `ALL`. Its relation, filters, grouping and
measures SHALL be its own: an `AGG` inside it SHALL be evaluated over the rows of its own `FROM` that pass its own
`WHERE`, never filtered by the enclosing statement's clauses. A subquery in `WHERE` SHALL NOT make the enclosing
statement aggregated. In an aggregated statement an uncorrelated scalar subquery SHALL be a constant: accepted in the
select list, `HAVING` and `ORDER BY`, alone or combined with aggregates, whether or not it aggregates, reading the same
value in every group and NULL when it returns no row, and never adding or removing a group.

#### Scenario: AGG in an uncorrelated subquery in WHERE
- **WHEN** upstream case `a11_agg_in_where_subquery` — `SELECT deptno, AGG(emp_count) AS emp_count FROM scott_model.emp WHERE sal > (SELECT AGG(avg_sal) FROM scott_model.emp) GROUP BY deptno ORDER BY deptno` — runs under each conformance
- **THEN** it returns `(10, 2)`, `(20, 3)`, `(30, 1)`

#### Scenario: The enclosing WHERE does not reach the subquery
- **WHEN** `SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp WHERE job <> 'PRESIDENT' AND sal > (SELECT AGG(avg_sal) FROM scott_model.emp WHERE job = 'CLERK') GROUP BY deptno ORDER BY deptno` runs
- **THEN** it returns `(10, 2)`, `(20, 4)`, `(30, 5)`: the clerks' average is `1037.50`

#### Scenario: A scalar subquery in a raw-row select list
- **WHEN** `SELECT ename, sal - (SELECT AGG(avg_sal) FROM scott_model.emp) AS diff FROM scott_model.emp WHERE deptno = 10 ORDER BY ename` runs
- **THEN** it returns `(CLARK, 376.79)`, `(KING, 2926.79)`, `(MILLER, -773.21)` to two places

#### Scenario: A share of an uncorrelated total in an aggregated select list
- **WHEN** `SELECT deptno, SUM(sal) / (SELECT SUM(sal) FROM scott_model.emp) AS share FROM scott_model.emp GROUP BY 1 ORDER BY 1` runs under each conformance
- **THEN** it returns `(10, 0.3015)`, `(20, 0.3747)`, `(30, 0.3239)` to four places

#### Scenario: The share with AGG measures
- **WHEN** `SELECT deptno, AGG(sum_sal) / (SELECT AGG(sum_sal) FROM scott_model.emp) AS share FROM scott_model.emp GROUP BY 1 ORDER BY 1` runs under each conformance
- **THEN** it returns `(10, 0.3015)`, `(20, 0.3747)`, `(30, 0.3239)` to four places

#### Scenario: The share of a filtered total
- **WHEN** `SELECT deptno, SUM(sal) / (SELECT SUM(sal) FROM scott_model.emp WHERE job <> 'CLERK') AS share FROM scott_model.emp GROUP BY 1 ORDER BY 1` runs under each conformance
- **THEN** it returns `(10, 0.3518)`, `(20, 0.4372)`, `(30, 0.3779)` to four places: the enclosing statement's rows are not filtered

#### Scenario: An unaggregated subquery in an aggregated select list
- **WHEN** `SELECT deptno, SUM(sal) / (SELECT sal FROM scott_model.emp WHERE empno = 7839) AS share FROM scott_model.emp GROUP BY 1 ORDER BY 1` runs under each conformance
- **THEN** it returns `(10, 1.75)`, `(20, 2.175)`, `(30, 1.88)`

#### Scenario: A subquery combined with an aggregate in ORDER BY
- **WHEN** `SELECT deptno, SUM(sal) AS x FROM scott_model.emp GROUP BY 1 ORDER BY SUM(sal) / (SELECT SUM(sal) FROM scott_model.emp) DESC` runs under each conformance
- **THEN** it returns departments `20`, `30`, `10` in that order

#### Scenario: A share with no GROUP BY
- **WHEN** `SELECT SUM(sal) / (SELECT SUM(sal) FROM scott_model.emp) AS share FROM scott_model.emp` runs under each conformance
- **THEN** it returns the one row `(1)`

#### Scenario: A subquery beside an aggregate over no rows
- **WHEN** `SELECT (SELECT SUM(sal) FROM scott_model.emp) AS t, COUNT(*) AS n FROM scott_model.emp WHERE deptno = 99` runs under each conformance
- **THEN** it returns the one row `(29025, 0)`; with `GROUP BY deptno` added and `deptno` selected, it returns no row

#### Scenario: A share over a joined relation
- **WHEN** `SELECT d.dname, SUM(e.sal) / (SELECT SUM(sal) FROM scott_model.emp) AS share FROM scott_model.emp e JOIN scott_model.dept d ON e.deptno = d.deptno GROUP BY 1 ORDER BY 1` runs under each conformance
- **THEN** it returns `(ACCOUNTING, 0.3015)`, `(RESEARCH, 0.3747)`, `(SALES, 0.3239)` to four places

#### Scenario: A subquery as a window's partition key
- **WHEN** `SELECT deptno, RANK() OVER (PARTITION BY (SELECT SUM(sal) FROM scott_model.emp) ORDER BY SUM(sal) DESC) AS r FROM scott_model.emp GROUP BY deptno ORDER BY deptno` runs under each conformance
- **THEN** it returns `(10, 3)`, `(20, 1)`, `(30, 2)`

### Requirement: A correlated subquery is evaluated per outer row
A subquery whose `WHERE` holds, as top-level conjuncts, equalities `<inner expression> = <outer column>` — an outer
column being a column of a relation of an enclosing query's `FROM` — SHALL return, for each outer row, what it
returns over the inner rows satisfying those equalities with the outer row's values, SQL's `=` deciding: an outer
NULL matches no inner row. Where no inner row matches, an aggregated subquery SHALL return its select expression's
empty-input value (`0` for a count, NULL for a sum), and an unaggregated one NULL. `ORDER BY`, `LIMIT` and `OFFSET`
inside a correlated subquery SHALL apply per outer row.

In an aggregated statement, a subquery of any kind — scalar, `EXISTS`, `IN`, `NOT IN` or quantified — whose outer
columns are all grouping keys SHALL be accepted under every conformance in the select list, `HAVING` and `ORDER BY`,
alone or combined with aggregates: one value per group, read once per group, never adding, removing or splitting a
group. Whether an outer column is a grouping key SHALL be judged on the column as the statement wrote it, however the
`GROUP BY` names it (by name, qualified or not, or by ordinal). A subquery with an outer column that the query grain
does not determine SHALL be refused under every conformance, the refusal naming each such column as the statement
wrote it (`e.job`) and never a name the front end generated. In a grouping set that does not group an outer column,
that column SHALL read NULL, so the subquery reads no inner row.

#### Scenario: AGG in a correlated subquery
- **WHEN** upstream case `a14_agg_in_correlated_subquery` — `SELECT deptno, AGG(emp_count) AS emp_count FROM scott_model.emp AS e WHERE sal > (SELECT AGG(avg_sal) FROM scott_model.emp AS x WHERE x.deptno = e.deptno) GROUP BY deptno ORDER BY deptno` — runs under each conformance
- **THEN** it returns `(10, 1)`, `(20, 3)`, `(30, 2)`

#### Scenario: A count over no matching rows is zero
- **WHEN** `SELECT dname, (SELECT AGG(emp_count) FROM scott_model.emp e WHERE e.deptno = d.deptno) AS n FROM scott_model.dept d ORDER BY deptno` runs
- **THEN** it returns `(ACCOUNTING, 3)`, `(RESEARCH, 5)`, `(SALES, 6)`, `(OPERATIONS, 0)`

#### Scenario: A NULL outer key matches nothing
- **WHEN** `SELECT ename, (SELECT AGG(emp_count) FROM scott_model.emp x WHERE x.mgr = e.mgr) AS peers FROM scott_model.emp e WHERE empno = 7839` runs
- **THEN** it returns `(KING, 0)`

#### Scenario: A limit per outer row
- **WHEN** `SELECT dname, (SELECT ename FROM scott_model.emp e WHERE e.deptno = d.deptno ORDER BY sal DESC, ename LIMIT 1) AS top FROM scott_model.dept d ORDER BY deptno` runs
- **THEN** it returns `(ACCOUNTING, KING)`, `(RESEARCH, FORD)`, `(SALES, BLAKE)`, `(OPERATIONS, NULL)`

#### Scenario: A share over a subquery correlated on the grouping key
- **WHEN** `SELECT deptno, SUM(sal) / (SELECT SUM(sal) FROM scott_model.emp x WHERE x.deptno = e.deptno) AS share FROM scott_model.emp e GROUP BY deptno ORDER BY deptno` runs under each conformance, and again with `GROUP BY 1`, and with `e.deptno` in the select list and `GROUP BY e.deptno`
- **THEN** each returns `(10, 1.0)`, `(20, 1.0)`, `(30, 1.0)`

#### Scenario: A subquery correlated on the grouping key orders the groups
- **WHEN** `SELECT deptno, SUM(sal) AS s FROM scott_model.emp e GROUP BY deptno ORDER BY SUM(sal) / (SELECT COUNT(*) FROM scott_model.emp x WHERE x.deptno = e.deptno)` runs under each conformance
- **THEN** it returns departments 30, 20, 10 in that order: average salaries `1566.67`, `2175`, `2916.67`

#### Scenario: Each kind of correlated subquery as a select item
- **WHEN** `GROUP BY deptno` statements over `scott_model.emp e` select, beside `deptno`, the bare item `(SELECT SUM(sal) FROM scott_model.emp x WHERE x.deptno = e.deptno)`, the item `EXISTS (SELECT 1 FROM scott_model.emp x WHERE x.deptno = e.deptno AND x.job = 'PRESIDENT')`, and the item `'MANAGER' IN (SELECT job FROM scott_model.emp x WHERE x.deptno = e.deptno)`, each run under each conformance
- **THEN** they return `8750`, `10875`, `9400`; true, false, false; and true, true, true for departments 10, 20 and 30

#### Scenario: A correlated subquery matching no inner row in a group
- **WHEN** `SELECT deptno, SUM(sal) / (SELECT SUM(sal) FROM scott_model.emp x WHERE x.deptno = e.deptno AND x.job = 'PRESIDENT') AS r FROM scott_model.emp e GROUP BY deptno ORDER BY deptno` runs under each conformance
- **THEN** it returns `(10, 1.75)`, `(20, NULL)`, `(30, NULL)`

#### Scenario: An unaggregated correlated lookup beside an aggregate
- **WHEN** `SELECT deptno, LENGTH((SELECT dname FROM scott_model.dept d WHERE d.deptno = e.deptno)) * COUNT(*) AS x FROM scott_model.emp e GROUP BY deptno ORDER BY deptno` runs under each conformance
- **THEN** it returns `(10, 30)`, `(20, 40)`, `(30, 30)`

#### Scenario: A correlated lookup returning several rows per group fails
- **WHEN** `(SELECT sal FROM scott_model.emp x WHERE x.deptno = e.deptno)` is read beside `SUM(sal)` in the select list, in `HAVING` and in `ORDER BY` of a `GROUP BY deptno` statement over `scott_model.emp e`, under each conformance
- **THEN** each fails with the typed error that a scalar subquery returned more than one row

#### Scenario: A correlation on a column that is not a grouping key is refused by its written name
- **WHEN** a `GROUP BY deptno` statement over `scott_model.emp e` selects `SUM(sal) / (SELECT SUM(sal) FROM scott_model.emp x WHERE x.job = e.job)`; or the same with the correlation `x.deptno = e.deptno AND x.job = e.job`; or selects both `SUM(sal) / (SELECT SUM(sal) FROM scott_model.emp x WHERE x.deptno = e.deptno)` and `SUM(sal) / (SELECT SUM(sal) FROM scott_model.emp x WHERE x.job = e.job)`; each under each conformance
- **THEN** each is refused before any database is read, the refusal naming `e.job` and not `e.deptno`, and containing no `sql_rel_`, `sql_stage_` or `_<number>` name

#### Scenario: A correlated subquery in a grand total reads no inner row
- **WHEN** `GROUP BY ROLLUP(deptno)` statements over `scott_model.emp e`, ordered by `deptno` with NULL last, select `deptno`, `(SELECT SUM(sal) FROM scott_model.emp x WHERE x.deptno = e.deptno) AS t` and `COUNT(*) AS n`; select `deptno` and `SUM(sal) / (SELECT SUM(sal) FROM scott_model.emp x WHERE x.deptno = e.deptno) AS share`; and select `deptno` and `COUNT(*) AS n` with `HAVING SUM(sal) / (SELECT SUM(sal) FROM scott_model.emp x WHERE x.deptno = e.deptno) = 1`; each under each conformance
- **THEN** the first returns `(10, 8750, 3)`, `(20, 10875, 5)`, `(30, 9400, 6)`, `(NULL, NULL, 14)`; the second `(10, 1.0)`, `(20, 1.0)`, `(30, 1.0)`, `(NULL, NULL)`; and the third `(10, 3)`, `(20, 5)`, `(30, 6)` with no grand-total row

### Requirement: A scalar subquery returns at most one row
A scalar subquery SHALL return one column. For an outer row it SHALL read NULL when it returns no row, and its value
when it returns one. A statement in which a scalar subquery returns more than one row for an outer row that passes
the enclosing statement's other row filters SHALL fail with a typed error naming the subquery, as SQL's runtime
error does; a statement in which it never does SHALL run, whether or not the subquery is unique by construction.

#### Scenario: A lookup on a primary key
- **WHEN** `SELECT ename, (SELECT dname FROM scott_model.dept d WHERE d.deptno = e.deptno) AS dname FROM scott_model.emp e WHERE empno = 7839` runs
- **THEN** it returns `(KING, ACCOUNTING)`

#### Scenario: Unique in the data, not by construction
- **WHEN** `SELECT ename, (SELECT x.job FROM scott_model.emp x WHERE x.ename = e.ename) AS job FROM scott_model.emp e WHERE deptno = 10 ORDER BY ename` runs
- **THEN** it returns `(CLARK, MANAGER)`, `(KING, PRESIDENT)`, `(MILLER, CLERK)`

#### Scenario: More than one row
- **WHEN** `SELECT ename, (SELECT x.ename FROM scott_model.emp x WHERE x.deptno = e.deptno) AS other FROM scott_model.emp e` runs
- **THEN** it fails with the typed error naming the subquery

#### Scenario: Two columns
- **WHEN** `SELECT ename FROM scott_model.emp WHERE sal > (SELECT AGG(avg_sal), AGG(sum_sal) FROM scott_model.emp)` runs
- **THEN** it fails with a typed error naming the subquery, before any database is read

### Requirement: EXISTS, IN, NOT IN and quantified comparisons follow SQL's three-valued logic
`EXISTS (q)` SHALL be true when `q` returns a row for the outer row and false otherwise. `x IN (q)` SHALL be true when
some row of `q` equals `x`, false when `q` returns no row or `x` is not NULL and every row is non-NULL and unequal,
and NULL otherwise; `x NOT IN (q)` SHALL be its negation. `x <op> ANY (q)` (and `SOME`) SHALL be true when the
comparison is true for some row, false when it is false for every row or `q` returns none, and NULL otherwise;
`x <op> ALL (q)` SHALL be true when the comparison is true for every row or `q` returns none, false when it is false
for some row, and NULL otherwise; for every comparison operator `=`, `<>`, `<`, `<=`, `>`, `>=`. A row-valued
`(a, b, …) IN (q)` SHALL be accepted as a top-level conjunct of `WHERE` or `HAVING` that is not negated, where its
NULL reads as false.

#### Scenario: NOT IN over a NULL
- **WHEN** `SELECT ename FROM scott_model.emp WHERE empno NOT IN (SELECT mgr FROM scott_model.emp)` and the same with `WHERE mgr IS NOT NULL` inside the subquery run
- **THEN** the first returns no row; the second returns `ADAMS`, `ALLEN`, `JAMES`, `MARTIN`, `MILLER`, `SMITH`, `TURNER`, `WARD`

#### Scenario: Correlated NOT EXISTS
- **WHEN** `SELECT dname FROM scott_model.dept d WHERE NOT EXISTS (SELECT 1 FROM scott_model.emp e WHERE e.deptno = d.deptno)` runs
- **THEN** it returns `OPERATIONS`

#### Scenario: Correlated IN and NOT IN
- **WHEN** `SELECT dname FROM scott_model.dept d WHERE 'ANALYST' IN (SELECT job FROM scott_model.emp e WHERE e.deptno = d.deptno)` and the same with `'CLERK' NOT IN` run
- **THEN** the first returns `RESEARCH`; the second returns `OPERATIONS`, whose subquery returns no row

#### Scenario: Quantified comparisons
- **WHEN** `SELECT ename FROM scott_model.emp WHERE sal > ALL (SELECT sal FROM scott_model.emp WHERE deptno = 30) ORDER BY ename`, `SELECT dname FROM scott_model.dept d WHERE 'CLERK' = ALL (SELECT job FROM scott_model.emp e WHERE e.deptno = d.deptno)` and `SELECT dname FROM scott_model.dept d WHERE 'CLERK' <> ANY (SELECT job FROM scott_model.emp e WHERE e.deptno = d.deptno) ORDER BY dname` run
- **THEN** the first returns `FORD`, `JONES`, `KING`, `SCOTT`; the second `OPERATIONS`; the third `ACCOUNTING`, `RESEARCH`, `SALES`
