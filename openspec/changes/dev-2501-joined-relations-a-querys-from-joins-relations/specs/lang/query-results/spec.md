## ADDED Requirements

### Requirement: A statement over a join returns SQL's rows
A statement whose `FROM` joins relations SHALL return the rows standard SQL returns for it, whatever measures it
evaluates: with no aggregation, one row per joined row passing `WHERE`, duplicates kept; aggregated, one row per
group of those rows. A join condition in `ON` SHALL restrict the join, keeping an outer join's unmatched rows, while
the same condition in `WHERE` SHALL remove them.

#### Scenario: A join reading only fields
- **WHEN** `SELECT emp.ename, dept.dname FROM scott_model.emp LEFT JOIN scott_model.dept ON emp.deptno = dept.deptno WHERE emp.sal > 2900 GROUP BY emp.ename, dept.dname ORDER BY emp.ename` runs
- **THEN** it returns `(FORD, RESEARCH)`, `(JONES, RESEARCH)`, `(KING, ACCOUNTING)`, `(SCOTT, RESEARCH)`

#### Scenario: Raw joined rows
- **WHEN** `SELECT e.ename, m.ename AS manager FROM scott_model.emp e RIGHT JOIN scott_model.emp m ON e.mgr = m.empno` runs
- **THEN** it returns 21 rows: the 13 matched pairs and the 8 employees who manage nobody, each with a NULL `ename`

#### Scenario: ON keeps what WHERE removes
- **WHEN** `SELECT AGG(d.dept_count) AS n FROM scott_model.dept d LEFT JOIN scott_model.emp e ON e.deptno = d.deptno AND e.job = 'CLERK'` and the same with `e.job = 'CLERK'` moved to `WHERE` run
- **THEN** the first returns `4` and the second `3`

### Requirement: A correlated subquery of any correlation is evaluated
A subquery correlated with its enclosing statement by any predicate — an inequality, a correlation inside `OR`, an
outer expression, or an outer reference in the subquery's select list — SHALL return, for each row of the enclosing
statement, what SQL returns for that row: the subquery evaluated over the inner rows that satisfy its correlation
with that row's values, an aggregate over no such row taking its empty value, and a NULL outer value matching only
what SQL's three-valued logic lets it match. Every subquery form the statement grammar reads after an equality
correlation SHALL be read after any other correlation, with the same cardinality rules.

#### Scenario: An inequality, with a row matching nothing
- **WHEN** `SELECT e.ename, (SELECT AGG(x.emp_count) FROM scott_model.emp x WHERE x.hiredate < e.hiredate) AS earlier FROM scott_model.emp e WHERE e.deptno = 20 ORDER BY e.ename` runs
- **THEN** it returns `(ADAMS, 13)`, `(FORD, 9)`, `(JONES, 2)`, `(SCOTT, 12)`, `(SMITH, 0)`

#### Scenario: A correlation inside OR, with a NULL outer value
- **WHEN** `SELECT e.ename, (SELECT AGG(x.emp_count) FROM scott_model.emp x WHERE x.mgr = e.empno OR x.empno = e.mgr) AS linked FROM scott_model.emp e WHERE e.deptno = 10 ORDER BY e.ename` runs
- **THEN** it returns `(CLARK, 2)`, `(KING, 3)`, `(MILLER, 1)`: `KING`'s NULL `mgr` matches no manager

#### Scenario: An outer expression
- **WHEN** `SELECT d.deptno, (SELECT AGG(x.emp_count) FROM scott_model.emp x WHERE x.deptno = d.deptno + 10) AS next_dept FROM scott_model.dept d ORDER BY d.deptno` runs
- **THEN** it returns `(10, 5)`, `(20, 6)`, `(30, 0)`, `(40, 0)`

#### Scenario: An outer reference in the select list
- **WHEN** `SELECT e.ename, (SELECT AGG(x.sum_sal) - e.sal FROM scott_model.emp x WHERE x.deptno = e.deptno) AS others FROM scott_model.emp e WHERE e.deptno = 10 ORDER BY e.ename` runs
- **THEN** it returns `(CLARK, 6300.00)`, `(KING, 3750.00)`, `(MILLER, 7450.00)`

#### Scenario: EXISTS and IN with an inequality
- **WHEN** `SELECT AGG(e.emp_count) AS n FROM scott_model.emp e WHERE EXISTS (SELECT 1 FROM scott_model.emp x WHERE x.sal > e.sal * 2)` and `SELECT AGG(e.emp_count) AS n FROM scott_model.emp e WHERE e.deptno IN (SELECT x.deptno FROM scott_model.emp x WHERE x.sal > e.sal)` run
- **THEN** the first returns `9` and the second `10`
