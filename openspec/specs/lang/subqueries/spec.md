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
statement aggregated.

#### Scenario: AGG in an uncorrelated subquery in WHERE
- **WHEN** upstream case `a11_agg_in_where_subquery` — `SELECT deptno, AGG(emp_count) AS emp_count FROM scott_model.emp WHERE sal > (SELECT AGG(avg_sal) FROM scott_model.emp) GROUP BY deptno ORDER BY deptno` — runs under each conformance
- **THEN** it returns `(10, 2)`, `(20, 3)`, `(30, 1)`

#### Scenario: The enclosing WHERE does not reach the subquery
- **WHEN** `SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp WHERE job <> 'PRESIDENT' AND sal > (SELECT AGG(avg_sal) FROM scott_model.emp WHERE job = 'CLERK') GROUP BY deptno ORDER BY deptno` runs
- **THEN** it returns `(10, 2)`, `(20, 4)`, `(30, 5)`: the clerks' average is `1037.50`

#### Scenario: A scalar subquery in a raw-row select list
- **WHEN** `SELECT ename, sal - (SELECT AGG(avg_sal) FROM scott_model.emp) AS diff FROM scott_model.emp WHERE deptno = 10 ORDER BY ename` runs
- **THEN** it returns `(CLARK, 376.79)`, `(KING, 2926.79)`, `(MILLER, -773.21)` to two places

### Requirement: A correlated subquery is evaluated per outer row
A subquery whose `WHERE` holds, as top-level conjuncts, equalities `<inner expression> = <outer column>` — an outer
column being a column of a relation of an enclosing query's `FROM` — SHALL return, for each outer row, what it
returns over the inner rows satisfying those equalities with the outer row's values, SQL's `=` deciding: an outer
NULL matches no inner row. Where no inner row matches, an aggregated subquery SHALL return its select expression's
empty-input value (`0` for a count, NULL for a sum), and an unaggregated one NULL. `ORDER BY`, `LIMIT` and `OFFSET`
inside a correlated subquery SHALL apply per outer row.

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

### Requirement: A correlation that is not an equality is refused
A correlated subquery whose correlation is not a top-level conjunct `<inner expression> = <outer column>` of its
`WHERE` SHALL fail, under every conformance and before any database is read, with one typed error naming the
construct and stating that SLayer SQL does not support it yet: a correlation by any other comparison, inside `OR` or
`NOT`, on an expression of outer columns, an outer column in the subquery's select list, `GROUP BY`, `HAVING` or
`ORDER BY`, a reference to a query more than one level out, a row-valued `IN` or `NOT IN` anywhere other than a
non-negated top-level conjunct of `WHERE` or `HAVING`, and an operand of `IN`, `NOT IN` or a quantified comparison
that reads the enclosing query other than as one of its fields.

#### Scenario: A range correlation
- **WHEN** `SELECT ename FROM scott_model.emp e WHERE 2 < (SELECT AGG(emp_count) FROM scott_model.emp x WHERE x.hiredate < e.hiredate)` runs
- **THEN** it fails with the typed error naming `x.hiredate < e.hiredate`

#### Scenario: Other forms
- **WHEN** statements correlate by `x.deptno = e.deptno OR x.mgr = e.empno`, by `x.deptno = e.deptno AND x.empno <> e.empno`, by `x.deptno = e.deptno + 0`, by `SELECT e.sal - AGG(avg_sal)`, by a reference two levels out, and by `(e.deptno, e.job) NOT IN (SELECT …)`
- **THEN** each fails with the typed error naming its construct

#### Scenario: A computed operand of IN
- **WHEN** `SELECT empno FROM scott_model.emp WHERE sal + 0 IN (SELECT sal FROM scott_model.emp)` runs
- **THEN** it fails with the typed error naming `sal + 0 IN (SELECT sal FROM scott_model.emp)`
