## MODIFIED Requirements

### Requirement: A subquery or CTE is the relation its statement returns
A subquery in `FROM` or a CTE SHALL stand for the rows and columns its own statement returns by these
requirements, and the enclosing statement SHALL read it as it reads a dataset relation. A CTE SHALL be
readable by every later CTE and by the final statement. An `ORDER BY` in a subquery or CTE with no `LIMIT`
or `OFFSET` SHALL have no effect. A window function in a subquery's select list SHALL be computed over that
subquery's rows before the enclosing statement filters them.

#### Scenario: An aggregated subquery under an aggregated statement
- **WHEN** `SELECT job, COUNT(*) AS n, SUM(total) AS t FROM (SELECT deptno, job, AGG(sum_sal) AS total FROM scott_model.emp GROUP BY deptno, job) x GROUP BY job ORDER BY job` runs
- **THEN** it returns `(ANALYST, 1, 6000.00)`, `(CLERK, 3, 4150.00)`, `(MANAGER, 3, 8275.00)`, `(PRESIDENT, 1, 5000.00)`, `(SALESMAN, 1, 5600.00)`

#### Scenario: An outer filter on a subquery's computed column
- **WHEN** `SELECT ename FROM (SELECT ename, sal * 2 AS dbl FROM scott_model.emp) t WHERE dbl > 5900 ORDER BY ename` runs
- **THEN** it returns `FORD`, `JONES`, `KING`, `SCOTT`

#### Scenario: A window computed before the outer filter
- **WHEN** `SELECT ename, r FROM (SELECT ename, deptno, RANK() OVER (ORDER BY sal DESC) AS r FROM scott_model.emp) t WHERE deptno = 30 ORDER BY r` runs
- **THEN** its first row is `(BLAKE, 5)`: the rank is over all fourteen employees

#### Scenario: An inner alias shadowing a field
- **WHEN** `SELECT job FROM (SELECT ename AS job, job AS title FROM scott_model.emp WHERE job = 'PRESIDENT') t` runs
- **THEN** it returns `KING`: the inner `WHERE` reads the field, the outer select the alias

#### Scenario: A CTE over a join read through its name
- **WHEN** `WITH x AS (SELECT e.ename, d.dname FROM scott_model.emp e JOIN scott_model.dept d ON e.deptno = d.deptno) SELECT x.dname FROM x WHERE x.ename = 'KING'` runs
- **THEN** it returns `ACCOUNTING`

#### Scenario: A CTE over a join read through an alias
- **WHEN** `WITH x AS (SELECT e.ename, d.dname FROM scott_model.emp e JOIN scott_model.dept d ON e.deptno = d.deptno) SELECT y.ename, y.dname FROM x y WHERE y.dname = 'ACCOUNTING' ORDER BY y.ename` runs
- **THEN** it returns `(CLARK, ACCOUNTING)`, `(KING, ACCOUNTING)`, `(MILLER, ACCOUNTING)`

#### Scenario: A CTE over a join read bare
- **WHEN** `WITH x AS (SELECT e.ename, d.dname FROM scott_model.emp e JOIN scott_model.dept d ON e.deptno = d.deptno) SELECT dname FROM x WHERE ename = 'SMITH'` runs
- **THEN** it returns `RESEARCH`

#### Scenario: A grouped CTE over a join
- **WHEN** `WITH x AS (SELECT d.dname, COUNT(*) AS n FROM scott_model.emp e JOIN scott_model.dept d ON e.deptno = d.deptno GROUP BY d.dname) SELECT x.dname, x.n FROM x ORDER BY x.dname` runs
- **THEN** it returns `(ACCOUNTING, 3)`, `(RESEARCH, 5)`, `(SALES, 6)`

#### Scenario: Two aliases' same-named field in a CTE
- **WHEN** `WITH x AS (SELECT e.deptno, d.deptno FROM scott_model.emp e JOIN scott_model.dept d ON e.deptno = d.deptno) SELECT * FROM x ORDER BY 1 LIMIT 1` runs
- **THEN** it returns the columns `deptno` and `deptno_1` and the row `(10, 10)`, as a CTE selecting one field twice over one relation does
