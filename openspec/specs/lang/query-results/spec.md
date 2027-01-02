# lang/query-results Specification

## Purpose
Which rows a SLayer SQL statement over one relation returns: raw or aggregated rows, what subqueries and
CTEs contribute, and how filters, ordering and limits apply — standard SQL's result for every statement
Layer 2 defines.

## Requirements

### Requirement: A statement with no aggregation returns the relation's rows
A statement with no `GROUP BY`, no `HAVING`, no aggregate and no evaluated measure SHALL return one row per
row of its relation that passes `WHERE`, duplicates kept, each select item evaluated per row. A window
function among its select items SHALL be evaluated over the rows that pass `WHERE`, as SQL evaluates it.
`SELECT DISTINCT` SHALL return each distinct row once.

#### Scenario: Raw rows keep duplicates
- **WHEN** `SELECT deptno FROM scott_model.emp` runs
- **THEN** it returns fourteen rows: `10` three times, `20` five times, `30` six times

#### Scenario: A computed column per row
- **WHEN** `SELECT deptno, sal * 2 AS dbl FROM scott_model.emp WHERE job = 'CLERK'` runs
- **THEN** it returns `(20, 1600.00)`, `(20, 2200.00)`, `(30, 1900.00)`, `(10, 2600.00)` as a multiset

#### Scenario: A window over the rows WHERE keeps
- **WHEN** `SELECT deptno, SUM(sal) OVER (PARTITION BY deptno) AS t FROM scott_model.emp WHERE job = 'CLERK'` runs, on every Tier-1 database, and so does the native query it converts to
- **THEN** each returns `(10, 1300.00)`, `(20, 1900.00)`, `(20, 1900.00)`, `(30, 950.00)` as a multiset

#### Scenario: DISTINCT
- **WHEN** `SELECT DISTINCT deptno FROM scott_model.emp ORDER BY deptno` runs
- **THEN** it returns `10`, `20`, `30`

### Requirement: An aggregated statement returns one row per group
A statement with `GROUP BY`, `HAVING`, an aggregate or an evaluated measure SHALL be aggregated: one row per
distinct value of its grouping keys among the rows passing `WHERE`, or exactly one row when it has no
grouping key. A grouping key SHALL be any row-level expression, and need not be selected; a row SHALL be
returned for each group even where two groups return equal rows. `HAVING` SHALL be applied after grouping,
with or without `GROUP BY` and whether or not its predicate holds an aggregate; the conjuncts of `HAVING` SHALL be
evaluated together over every group, a window among them included. A window over aggregates in the select list,
`ORDER BY` or `QUALIFY` SHALL be evaluated, as SQL evaluates it, over the statement's groups that `HAVING` keeps —
under grouping sets, over the groups of every set together.

#### Scenario: A grouping key that is not selected
- **WHEN** `SELECT AGG(emp_count) AS n FROM scott_model.emp GROUP BY job` runs
- **THEN** it returns five rows, the multiset `4, 4, 3, 2, 1`

#### Scenario: HAVING without GROUP BY
- **WHEN** `SELECT AGG(sum_sal) AS s FROM scott_model.emp HAVING COUNT(*) > 100` and the same with `> 1` run
- **THEN** the first returns no row and the second the one row `29025.00`

#### Scenario: HAVING with no aggregate in it
- **WHEN** `SELECT deptno FROM scott_model.emp GROUP BY deptno HAVING deptno > 10 ORDER BY deptno` runs
- **THEN** it returns `20`, `30`, one row each

#### Scenario: An expression as grouping key
- **WHEN** `SELECT AGG(emp_count) AS n FROM scott_model.emp GROUP BY EXTRACT(YEAR FROM hiredate) ORDER BY n` runs
- **THEN** it returns `1`, `1`, `2`, `10`

#### Scenario: A window over the groups HAVING keeps
- **WHEN** `SELECT deptno, AGG(sum_sal) AS s, RANK() OVER (ORDER BY AGG(sum_sal) DESC) AS r FROM scott_model.emp GROUP BY deptno HAVING AGG(sum_sal) < 10000 ORDER BY deptno` runs, on every Tier-1 database
- **THEN** it returns `(10, 8750.00, 2)`, `(30, 9400.00, 1)`

#### Scenario: A window ordering the groups HAVING keeps
- **WHEN** `SELECT deptno FROM scott_model.emp GROUP BY deptno HAVING AGG(sum_sal) < 10000 ORDER BY RANK() OVER (ORDER BY AGG(sum_sal) DESC) LIMIT 1` runs
- **THEN** it returns `30`

#### Scenario: A window in HAVING
- **WHEN** `SELECT deptno FROM scott_model.emp GROUP BY deptno HAVING AGG(sum_sal) < 10000 AND RANK() OVER (ORDER BY AGG(sum_sal) DESC) = 2 ORDER BY deptno` runs under `slayer`
- **THEN** it returns `30`: the rank is taken over every department, as the native filter takes it

#### Scenario: A window over every grouping set's rows
- **WHEN** `SELECT deptno, AGG(sum_sal) AS s, RANK() OVER (ORDER BY AGG(sum_sal) DESC) AS r FROM scott_model.emp GROUP BY ROLLUP (deptno) ORDER BY deptno NULLS LAST` runs, on every Tier-1 database
- **THEN** it returns `(10, 8750.00, 4)`, `(20, 10875.00, 2)`, `(30, 9400.00, 3)`, `(NULL, 29025.00, 1)`

#### Scenario: QUALIFY over every grouping set's rows
- **WHEN** `SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY ROLLUP (deptno) QUALIFY RANK() OVER (ORDER BY AGG(sum_sal) DESC) <= 2 ORDER BY deptno NULLS LAST` runs
- **THEN** it returns `(20, 10875.00)`, `(NULL, 29025.00)`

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

### Requirement: Ordering, limit and offset follow SQL, with NULL as the largest value
`ORDER BY` SHALL order the returned rows by its keys, each a select alias, an ordinal, or any expression the
statement could select, whether selected or not; `ASC` SHALL be the default. A name that two select items computing
different expressions both carry as their output name — an alias, or the name an unaliased column reference takes —
SHALL fail as ambiguous. An item with neither `NULLS
FIRST`, `NULLS LAST` nor `NULLS DEFAULT` SHALL place NULLs as the largest value — last for `ASC`, first for `DESC` — on
every database; `NULLS DEFAULT` SHALL place them as a native order entry with no `nulls` does (`lang/extensions`).
`LIMIT n` SHALL keep the first `n` rows after ordering, `LIMIT ALL` every row, and `OFFSET m` SHALL skip the first
`m`.

#### Scenario: Ordering by an expression that is not selected
- **WHEN** `SELECT ename FROM scott_model.emp ORDER BY sal DESC, ename LIMIT 3` and `SELECT deptno FROM scott_model.emp GROUP BY deptno ORDER BY AGG(sum_sal) DESC` run
- **THEN** the first returns `KING`, `FORD`, `SCOTT` and the second `20`, `30`, `10`, each with its one column

#### Scenario: A name two select items carry
- **WHEN** `SELECT deptno, sal AS deptno FROM scott_model.emp ORDER BY deptno` and the same with `ORDER BY 2` are read
- **THEN** the first fails as ambiguous, naming `deptno`, before any database is read; the second orders by `sal`

#### Scenario: Default and explicit NULL placement
- **WHEN** `SELECT deptno, AGG(sum_comm) AS c FROM scott_model.emp GROUP BY deptno ORDER BY c, deptno`, the same with `ORDER BY c DESC, deptno`, the same with `ORDER BY c DESC NULLS LAST, deptno`, and the same with `ORDER BY c DESC NULLS DEFAULT, deptno` run on SQLite and on DuckDB
- **THEN** on both the first returns department `30` then `10`, `20`; the second `10`, `20` then `30`; the third and the fourth `30` then `10`, `20`

#### Scenario: LIMIT and OFFSET
- **WHEN** `SELECT job, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY job ORDER BY s DESC LIMIT 2 OFFSET 1` runs
- **THEN** it returns `(ANALYST, 6000.00)`, `(SALESMAN, 5600.00)`

### Requirement: BETWEEN and date functions keep their SQL meaning
A `BETWEEN` predicate SHALL filter as the two comparisons it abbreviates and SHALL NOT restrict or trim any
time bucket. `date_trunc('<unit>', x)` as a select item or grouping key SHALL be a time bucket of `x`;
`EXTRACT`, `year(x)`, `month(x)` and the other date-part functions SHALL be integer extraction.

#### Scenario: BETWEEN on a date
- **WHEN** `SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE hiredate BETWEEN DATE '1981-01-01' AND DATE '1981-12-31'` runs
- **THEN** it returns `n = 10`

#### Scenario: A time bucket and an extraction
- **WHEN** `SELECT date_trunc('year', hiredate) AS y, EXTRACT(YEAR FROM hiredate) AS n, AGG(emp_count) AS c FROM scott_model.emp GROUP BY ALL ORDER BY n` runs
- **THEN** it returns four rows whose `y` is the first instant of 1980, 1981, 1982 and 1987, whose `n` is that year as an integer, and whose `c` is `1`, `10`, `1`, `2`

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
A subquery correlated with an enclosing statement in any way — an inequality, a correlation inside `OR` or `NOT`, an
outer expression, an outer reference in the subquery's select list, `GROUP BY`, `HAVING` or `ORDER BY`, or a reference
to a statement more than one level out — SHALL return, for each row of the enclosing
statement, what SQL returns for that row: the subquery evaluated over the inner rows that satisfy its correlation
with that row's values, an aggregate over no such row taking its empty value, and a NULL outer value matching only
what SQL's three-valued logic lets it match. Every subquery form the statement grammar reads after an equality
correlation SHALL be read after any other correlation, with the same cardinality rules. A row-valued `IN` or `NOT IN`
SHALL be evaluated in any position by SQL's three-valued logic.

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

#### Scenario: A correlation inside NOT
- **WHEN** `SELECT e.ename, (SELECT AGG(x.emp_count) FROM scott_model.emp x WHERE NOT (x.deptno = e.deptno)) AS others FROM scott_model.emp e WHERE e.deptno = 10 ORDER BY e.ename` runs
- **THEN** it returns `(CLARK, 11)`, `(KING, 11)`, `(MILLER, 11)`

#### Scenario: Outer references in GROUP BY, HAVING and ORDER BY
- **WHEN** the department-10 statement of the scenario above selects `(SELECT AGG(x.emp_count) FROM scott_model.emp x WHERE x.job = e.job GROUP BY e.deptno) AS n`, then `(SELECT AGG(x.emp_count) FROM scott_model.emp x WHERE x.deptno = e.deptno HAVING AGG(x.sum_sal) > e.sal * 3) AS n`, and `SELECT d.deptno, (SELECT x.ename FROM scott_model.emp x WHERE x.deptno = d.deptno ORDER BY ABS(x.sal - d.deptno * 100), x.ename LIMIT 1) AS closest FROM scott_model.dept d ORDER BY d.deptno` runs
- **THEN** they return `(CLARK, 3)`, `(KING, 1)`, `(MILLER, 4)`; then `(CLARK, 3)`, `(KING, NULL)`, `(MILLER, 3)`; then `(10, MILLER)`, `(20, ADAMS)`, `(30, BLAKE)`, `(40, NULL)`

#### Scenario: A reference two levels out
- **WHEN** `SELECT d.dname, (SELECT AGG(e.emp_count) FROM scott_model.emp e WHERE e.deptno = d.deptno AND EXISTS (SELECT 1 FROM scott_model.emp x WHERE x.mgr = e.empno AND x.deptno <> d.deptno)) AS n FROM scott_model.dept d ORDER BY d.dname` runs
- **THEN** it returns `(ACCOUNTING, 1)`, `(OPERATIONS, 0)`, `(RESEARCH, 0)`, `(SALES, 0)`

#### Scenario: Row-valued NOT IN and IN under OR
- **WHEN** `SELECT AGG(e.emp_count) AS n FROM scott_model.emp e WHERE (e.mgr, e.deptno) NOT IN (SELECT x.empno, x.deptno FROM scott_model.emp x WHERE x.job = 'MANAGER')` and the same with the predicate `e.sal > 4000 OR (e.mgr, e.deptno) IN (…)` run
- **THEN** the first returns `5`, `KING`'s NULL `mgr` making his row unknown, and the second `9`

### Requirement: A window GROUP BY names is a grouping key
A select item holding a window that `GROUP BY` names, by ordinal, by its alias or by an equal expression, SHALL be a
grouping key: its window SHALL be computed over the relation's rows after `WHERE` and before the grouping, and the
statement SHALL return one row per value of it and of the other keys. This SHALL hold whatever else the `SELECT`
holds: with `HAVING`, with `WHERE`, with `QUALIFY`, with a window over the groups beside it, and where the key stands
in `ROLLUP`, `CUBE` or `GROUPING SETS`. A window `GROUP BY` does not name SHALL be computed over the groups, as
before; under `GROUP BY ALL` a select item holding a window SHALL be no grouping key.

#### Scenario: Beside HAVING
- **WHEN** over orders `(region, ordered_at, amount)` whose rows numbered within each region by `ordered_at` sum to `120` for number `1`, under `80` for number `2` and `90` for number `3`, `SELECT ROW_NUMBER() OVER (PARTITION BY orders.region ORDER BY orders.ordered_at) AS d, sum(orders.amount) AS m FROM orders GROUP BY 1 HAVING sum(orders.amount) > 80` runs on SQLite and on DuckDB
- **THEN** it returns `(1, 120)`, `(3, 90)`, as the same statement does with `GROUP BY d` and with the window written out in `GROUP BY`

#### Scenario: The same key with and without HAVING
- **WHEN** that statement is converted with its `HAVING`, without it, and with `WHERE orders.amount > 0` in its place
- **THEN** each converts to one query whose dimension `d` is the window, the `HAVING` one holding the filter `sum(orders.amount) > 80`

#### Scenario: Beside a window over the groups
- **WHEN** `SELECT ROW_NUMBER() OVER (PARTITION BY orders.region ORDER BY orders.ordered_at) AS d, sum(orders.amount) AS m, RANK() OVER (ORDER BY sum(orders.amount) DESC) AS r FROM orders GROUP BY 1 HAVING sum(orders.amount) > 80` runs
- **THEN** it returns `(1, 120, 1)`, `(3, 90, 2)`

#### Scenario: In a grouping set
- **WHEN** the first statement runs with `GROUP BY ROLLUP (1)` and no `HAVING`
- **THEN** it returns one row per value of `d` and one total row whose `d` is NULL

#### Scenario: GROUP BY ALL
- **WHEN** `SELECT orders.region, RANK() OVER (ORDER BY sum(orders.amount) DESC) AS r, sum(orders.amount) AS m FROM orders GROUP BY ALL` runs
- **THEN** it returns one row per region, `r` ranking the regions by `m`

### Requirement: A written row limit converts as written
`LIMIT n` SHALL convert to the query's `limit` `n` and `OFFSET m` to its `offset` `m`, zero included; a statement
with neither SHALL convert to a query with neither.

#### Scenario: OFFSET 0 and LIMIT 0
- **WHEN** `SELECT ename FROM scott_model.emp ORDER BY ename LIMIT 2 OFFSET 0`, the same with `LIMIT 0`, and the same with no row limit are converted
- **THEN** the first holds `limit` `2` and `offset` `0`, the second `limit` `0` and no `offset`, the third neither
