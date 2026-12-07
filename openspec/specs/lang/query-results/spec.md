# lang/query-results Specification

## Purpose
Which rows a SLayer SQL statement over one relation returns: raw or aggregated rows, what subqueries and
CTEs contribute, and how filters, ordering and limits apply — standard SQL's result for every statement
Layer 2 defines.

## Requirements

### Requirement: A statement with no aggregation returns the relation's rows
A statement with no `GROUP BY`, no `HAVING`, no aggregate and no evaluated measure SHALL return one row per
row of its relation that passes `WHERE`, duplicates kept, each select item evaluated per row. `SELECT
DISTINCT` SHALL return each distinct row once.

#### Scenario: Raw rows keep duplicates
- **WHEN** `SELECT deptno FROM scott_model.emp` runs
- **THEN** it returns fourteen rows: `10` three times, `20` five times, `30` six times

#### Scenario: A computed column per row
- **WHEN** `SELECT deptno, sal * 2 AS dbl FROM scott_model.emp WHERE job = 'CLERK'` runs
- **THEN** it returns `(20, 1600.00)`, `(20, 2200.00)`, `(30, 1900.00)`, `(10, 2600.00)` as a multiset

#### Scenario: DISTINCT
- **WHEN** `SELECT DISTINCT deptno FROM scott_model.emp ORDER BY deptno` runs
- **THEN** it returns `10`, `20`, `30`

### Requirement: An aggregated statement returns one row per group
A statement with `GROUP BY`, `HAVING`, an aggregate or an evaluated measure SHALL be aggregated: one row per
distinct value of its grouping keys among the rows passing `WHERE`, or exactly one row when it has no
grouping key. A grouping key SHALL be any row-level expression, and need not be selected; a row SHALL be
returned for each group even where two groups return equal rows. `HAVING` SHALL be applied after grouping,
with or without `GROUP BY` and whether or not its predicate holds an aggregate.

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
