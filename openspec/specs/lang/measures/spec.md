# lang/measures Specification

## Purpose
The measure type of Ossie Layer 2 in SLayer SQL, as it holds under every conformance: how `AGG` evaluates a
measure, how a measure passes through and is defined in subqueries, and which uses of a measure are always
refused.

## Requirements

### Requirement: AGG evaluates a measure over the rows of its group
`AGG(m)`, `m` a measure column optionally qualified by its relation's alias or name, SHALL be an aggregate:
it SHALL make its statement aggregated, and SHALL be accepted in the select list, `HAVING` and `ORDER BY`,
alone or inside a scalar expression with other aggregates. Its value in a group SHALL be the metric's
expression evaluated over the relation's rows that pass every `WHERE` on the way to that group, each row
once. A group with no such row SHALL be kept and take the expression's empty-input value: `0` for a count,
NULL for a sum or an average. Each `AGG` in an expression SHALL be evaluated on its own before the scalar
expression is applied, so a NULL operand makes the result NULL as in SQL.

#### Scenario: Grand total
- **WHEN** `SELECT AGG(sum_sal) AS sum_sal, AGG(emp_count) AS emp_count FROM scott_model.emp` runs
- **THEN** it returns the one row `(29025.00, 14)`

#### Scenario: WHERE filters the measure's rows
- **WHEN** `SELECT AGG(emp_count) AS emp_count, AGG(sum_sal) AS sum_sal, AGG(avg_sal) AS avg_sal FROM scott_model.emp WHERE deptno = 40` runs
- **THEN** it returns the one row `(0, NULL, NULL)`

#### Scenario: HAVING and ORDER BY on a measure the statement does not select
- **WHEN** `SELECT job, AGG(sum_sal) AS sum_sal FROM scott_model.emp GROUP BY job HAVING AGG(emp_count) > 2 ORDER BY AGG(sum_sal) DESC LIMIT 3` runs
- **THEN** it returns `(MANAGER, 8275.00)`, `(SALESMAN, 5600.00)`, `(CLERK, 4150.00)` in that order

#### Scenario: Scalar operations on evaluated measures
- **WHEN** `SELECT deptno, AGG(sum_sal) + AGG(sum_comm) AS total_pay FROM scott_model.emp GROUP BY deptno ORDER BY deptno` runs
- **THEN** it returns `(10, NULL)`, `(20, NULL)`, `(30, 11600.00)`

#### Scenario: An ordinary aggregate beside a measure
- **WHEN** `SELECT deptno, MAX(hiredate) AS last_hire, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno ORDER BY deptno` runs
- **THEN** it returns `(10, 1982-01-23, 8750.00)`, `(20, 1987-05-23, 10875.00)`, `(30, 1981-12-03, 9400.00)`

### Requirement: GROUP BY ALL groups by the non-measure select items
`GROUP BY ALL` SHALL group by every select item that holds no aggregate, no `AGG` call and no measure.
`GROUP BY ()` SHALL be the grand total.

#### Scenario: GROUP BY ALL skips measures
- **WHEN** `SELECT EXTRACT(YEAR FROM hiredate) AS hire_year, AGG(emp_count) AS emp_count, AGG(sum_sal) AS sum_sal FROM scott_model.emp GROUP BY ALL ORDER BY hire_year` runs
- **THEN** it returns `(1980, 1, 800.00)`, `(1981, 10, 22825.00)`, `(1982, 1, 1300.00)`, `(1987, 2, 4100.00)`

#### Scenario: The empty grouping
- **WHEN** `SELECT AGG(emp_count) AS n FROM scott_model.emp GROUP BY ()` runs
- **THEN** it returns the one row `n = 14`

### Requirement: A measure passes through a subquery unevaluated
In a subquery or CTE with no aggregation, a measure column selected by name, under a new alias, or through
`*` SHALL stay a measure column of that subquery, in any number of nested levels. Evaluated by `AGG` in an
enclosing statement, it SHALL be evaluated over the rows of its dataset that pass the `WHERE` of every level
it passed through and of the evaluating statement, and, where a level has `LIMIT` or `OFFSET`, over exactly
the source rows the rows that level returns derive from, a row with a NULL in any column included, whatever datasets
its metric reads. A measure column a subquery does not select SHALL NOT be a column of it.

#### Scenario: A CTE renames measures and filters them
- **WHEN** `WITH staff AS (SELECT deptno, sum_sal AS payroll, emp_count AS headcount FROM scott_model.emp WHERE job IN ('CLERK', 'SALESMAN')) SELECT deptno, AGG(payroll) AS payroll, AGG(headcount) AS headcount FROM staff GROUP BY deptno ORDER BY deptno` runs
- **THEN** it returns `(10, 1300.00, 1)`, `(20, 1900.00, 2)`, `(30, 6550.00, 5)`

#### Scenario: Nested CTEs and star
- **WHEN** the same `staff` CTE is followed by `staff2 AS (SELECT deptno, payroll, headcount FROM staff)` and `staff3 AS (SELECT * FROM staff2)`, and the statement evaluates `AGG(payroll)` and `AGG(headcount)` from `staff3` by `deptno`
- **THEN** it returns the same three rows

#### Scenario: A derived table in FROM
- **WHEN** `SELECT deptno, AGG(sum_sal) AS s FROM (SELECT deptno, sum_sal FROM scott_model.emp WHERE job = 'CLERK') t GROUP BY deptno ORDER BY deptno` runs
- **THEN** it returns `(10, 1300.00)`, `(20, 1900.00)`, `(30, 950.00)`

#### Scenario: A row-limited subquery
- **WHEN** `SELECT deptno, AGG(sum_sal) AS s, AGG(emp_count) AS n FROM (SELECT * FROM scott_model.emp WHERE job IN ('CLERK', 'SALESMAN') ORDER BY sal DESC LIMIT 5) t GROUP BY deptno ORDER BY deptno` runs
- **THEN** it returns `(10, 1300.00, 1)`, `(30, 5600.00, 4)`: the measures see the five returned rows only

#### Scenario: A row-limited subquery keeps a row with a NULL key column
- **WHEN** a dataset `bonus` whose `primary_key` is every one of its fields holds a row with a NULL `comm` beside `(JONES, 200)`, `(JONES, 300)` and `(KING, 1000)`, and `SELECT AGG(bonus_count) AS n FROM (SELECT * FROM bonus ORDER BY comm ASC NULLS FIRST LIMIT 2) t` runs
- **THEN** it returns `n = 2`

#### Scenario: A row-limited subquery whose metric reads another dataset
- **WHEN** a metric `max_dname` of `emp` is `MAX(dept.dname)` and `SELECT deptno, AGG(max_dname) AS d FROM (SELECT * FROM scott_model.emp WHERE job IN ('CLERK', 'SALESMAN') ORDER BY sal DESC LIMIT 5) t GROUP BY deptno ORDER BY deptno` runs under `slayer`
- **THEN** it returns `(10, ACCOUNTING)` and `(30, SALES)`

#### Scenario: An unselected measure is not a column
- **WHEN** `SELECT AGG(sum_sal) AS s FROM (SELECT deptno FROM scott_model.emp) t` runs
- **THEN** it fails with a typed error naming `sum_sal` and listing `t`'s columns

### Requirement: METRIC defines a measure in a subquery
In the select list of a subquery or CTE that is not aggregated, `METRIC(<expr>) [AS] name` SHALL define a measure
column `name` of that subquery, where `<expr>` is an aggregate expression: a scalar expression every value of which
comes from an aggregate call or an `AGG` call, holding no `METRIC` call. Its source rows SHALL be the rows of the
subquery's `FROM`, a join included. Evaluated by `AGG(name)`, it SHALL return what `<expr>` returns over the rows
`lang/measures` › A measure passes through a subquery unevaluated gives a measure of that subquery, each inner `AGG`
evaluated over its own relation's source rows (`lang/measures` › AGG over a join counts each source row of its relation
once). `METRIC` SHALL NOT be an aggregate: the definition SHALL NOT make its subquery aggregated. `METRIC(…)` SHALL be
a whole select item of a `SELECT` that is not aggregated. `METRIC(…)` in the outermost select list SHALL be judged as
any select item returning an unevaluated measure is (`lang/conformance`). `<expr> TO MEASURE AS name` SHALL be read as
`METRIC(<expr>) AS name` under `slayer`, with a deprecation warning naming `METRIC` and its removal in 3.0, and refused
under `ossie` (`lang/conformance`).

#### Scenario: A base measure
- **WHEN** `WITH v AS (SELECT deptno, METRIC(SUM(sal)) AS payroll FROM scott_model.emp WHERE job = 'CLERK') SELECT deptno, AGG(payroll) AS payroll FROM v GROUP BY deptno ORDER BY deptno` runs
- **THEN** it returns `(10, 1300.00)`, `(20, 1900.00)`, `(30, 950.00)`

#### Scenario: A derived measure
- **WHEN** `WITH v AS (SELECT deptno, METRIC(AGG(sum_sal) / AGG(emp_count)) AS avg_pay FROM scott_model.emp) SELECT deptno, AGG(avg_pay) AS avg_pay FROM v GROUP BY deptno ORDER BY deptno` runs
- **THEN** it returns the departments' `sum_sal` divided by their `emp_count`: `2916.67`, `2175.00`, `1566.67` to two places

#### Scenario: The deprecated spelling
- **WHEN** the base-measure statement is written with `SUM(sal) TO MEASURE AS payroll` and runs under `slayer`
- **THEN** it returns the same rows with a deprecation warning naming `METRIC` and 3.0

#### Scenario: A derived measure over a join
- **WHEN** `WITH v AS (SELECT d.deptno, d.dname, METRIC(AGG(e.sum_sal) / AGG(d.dept_count)) AS sal_per_dept FROM scott_model.dept d LEFT JOIN scott_model.emp e ON e.deptno = d.deptno) SELECT dname, AGG(sal_per_dept) AS s FROM v GROUP BY dname ORDER BY dname` runs
- **THEN** it returns `(ACCOUNTING, 8750.00)`, `(OPERATIONS, NULL)`, `(RESEARCH, 10875.00)`, `(SALES, 9400.00)`

### Requirement: Uses of a measure with no meaning are refused under every conformance
Each of these SHALL fail, under every conformance and before any database is read, with a typed error
naming the construct and the clause it stands in:
- `AGG` whose argument is not a measure column — a field, an expression, another `AGG`;
- `METRIC(<expr>)` whose `<expr>` holds a value that comes from no aggregate, or holds `METRIC`;
- `METRIC` anywhere but as a whole select item of an unaggregated `SELECT`;
- `GROUP BY` a measure column or an expression holding an aggregate or `AGG` call;
- `DISTINCT` in a subquery or CTE whose select list returns an unevaluated measure;
- a measure column or an `AGG` call in a join's `ON`, a measure column named by `USING`, and a `NATURAL` join whose
  shared column names include a measure column of either side.

`AGG(m) FILTER (WHERE …)` has a meaning under `slayer` (`lang/conformance` › The default conformance accepts every
native expression) and is refused under `ossie` (`lang/conformance` › ossie accepts Layer 2 queries only).

#### Scenario: AGG of a field and of an expression
- **WHEN** `SELECT AGG(sal) FROM scott_model.emp` and `SELECT AGG(sum_sal + sum_comm) FROM scott_model.emp` run
- **THEN** each fails with the typed error naming the `AGG` argument; the second suggests `AGG(sum_sal) + AGG(sum_comm)`

#### Scenario: AGG with FILTER
- **WHEN** `SELECT deptno, AGG(sum_sal) FILTER (WHERE job = 'CLERK') FROM scott_model.emp GROUP BY deptno` runs under `ossie` and under `slayer`
- **THEN** under `ossie` it fails with the typed error naming the `FILTER` clause on `AGG`, and under `slayer` it returns `(10, 1300.00)`, `(20, 1900.00)`, `(30, 950.00)`

#### Scenario: METRIC over a non-aggregate
- **WHEN** `WITH v AS (SELECT deptno, METRIC(sal) AS m FROM scott_model.emp) SELECT AGG(m) FROM v` runs
- **THEN** it fails with the typed error naming `sal` as not an aggregate

#### Scenario: TO MEASURE over a non-aggregate
- **WHEN** `WITH v AS (SELECT deptno, sal TO MEASURE AS m FROM scott_model.emp) SELECT AGG(m) FROM v` runs under `slayer`
- **THEN** it fails with the typed error naming `sal` as not an aggregate

#### Scenario: METRIC out of place
- **WHEN** `WITH v AS (SELECT METRIC(SUM(sal)) + 1 AS m FROM scott_model.emp) SELECT AGG(m) FROM v`, `SELECT deptno, METRIC(SUM(sal)) AS m FROM scott_model.emp GROUP BY deptno` and `SELECT AGG(METRIC(SUM(sal))) FROM scott_model.emp` run
- **THEN** each fails with the typed error naming `METRIC` and its clause

#### Scenario: Grouping by a measure
- **WHEN** `SELECT deptno FROM scott_model.emp GROUP BY sum_sal` and `SELECT deptno FROM scott_model.emp GROUP BY AGG(sum_sal)` run
- **THEN** each fails with the typed error naming `GROUP BY`

#### Scenario: DISTINCT over an unevaluated measure in a subquery
- **WHEN** `SELECT deptno, AGG(sum_sal) FROM (SELECT DISTINCT deptno, sum_sal FROM scott_model.emp) t GROUP BY deptno` runs
- **THEN** it fails with the typed error naming `DISTINCT` and `sum_sal`

#### Scenario: A measure as a join key
- **WHEN** `SELECT 1 AS x FROM scott_model.emp e JOIN scott_model.emp m ON e.sum_sal = m.sum_sal`, `SELECT e.ename FROM scott_model.emp e JOIN (SELECT 1 AS sum_sal) t USING (sum_sal)` and `SELECT e.ename FROM scott_model.emp e NATURAL JOIN (SELECT 1 AS sum_sal) t` run
- **THEN** each fails with the typed error naming `sum_sal` and the join

### Requirement: An ordinary aggregate reads a subquery's evaluated values
An aggregate in a statement SHALL accept as its argument a field of a subquery or CTE whose value comes from `AGG` or
another aggregate there, and SHALL aggregate those values as SQL does, over the subquery's rows. A select item that
reads no column SHALL be the same constant in every row of an aggregated statement, under every conformance.

#### Scenario: An average of department payrolls
- **WHEN** `SELECT AVG(dept_sal) AS a FROM (SELECT deptno, AGG(sum_sal) AS dept_sal FROM scott_model.emp GROUP BY deptno) d` runs under each conformance
- **THEN** it returns the one row `a = 9675`

#### Scenario: A constant beside an aggregate over no rows
- **WHEN** `SELECT 'all' AS k, AGG(emp_count) AS n FROM scott_model.emp WHERE deptno = 40` runs under each conformance
- **THEN** it returns the one row `('all', 0)`

### Requirement: DISTINCT and row limits apply to evaluated rows
`DISTINCT` over a subquery's or CTE's evaluated values, and `ORDER BY`, `LIMIT` and `OFFSET` inside an aggregated
subquery or CTE, SHALL return SQL's rows under every conformance.

#### Scenario: DISTINCT over evaluated counts
- **WHEN** `SELECT DISTINCT n FROM (SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp GROUP BY deptno) t ORDER BY n` runs
- **THEN** it returns `3`, `5`, `6`

#### Scenario: The top departments
- **WHEN** `SELECT deptno, s FROM (SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno ORDER BY s DESC LIMIT 2) t ORDER BY deptno` runs
- **THEN** it returns `(20, 10875.00)`, `(30, 9400.00)`

### Requirement: AGG over a join counts each source row of its relation once
In a statement whose `FROM` joins relations, `AGG(a.m)` SHALL evaluate `m` over the source rows of relation `a` from
which at least one joined row of the group derives, among the joined rows passing every `WHERE` on the way, each
source row once, a row null-padded on `a`'s side deriving from none; a group with no such row SHALL take the empty
value. A measure carried through a subquery or CTE operand SHALL keep the source rows of the relation it was defined
over. An ordinary aggregate over fields, such as `SUM(a.x)` or `COUNT(*)`, SHALL be evaluated over the joined rows as
in SQL.

#### Scenario: A self-join counts each manager once
- **WHEN** `SELECT e.job, AGG(e.emp_count) AS emp_count, AGG(m.emp_count) AS managers, AGG(m.sum_sal) AS managers_sal FROM scott_model.emp AS e JOIN scott_model.emp AS m ON e.mgr = m.empno GROUP BY e.job ORDER BY e.job` runs
- **THEN** it returns `(ANALYST, 2, 1, 2975.00)`, `(CLERK, 4, 4, 11300.00)`, `(MANAGER, 3, 1, 5000.00)`, `(SALESMAN, 4, 1, 2850.00)`

#### Scenario: A one-side measure under fan-out, in HAVING
- **WHEN** `SELECT e.job, AGG(d.dept_count) AS dept_count FROM scott_model.emp AS e JOIN scott_model.dept AS d ON e.deptno = d.deptno GROUP BY e.job HAVING AGG(d.dept_count) > 1 ORDER BY e.job` runs
- **THEN** it returns `(CLERK, 3)` and `(MANAGER, 3)`

#### Scenario: A ratio of measures from two relations under LEFT JOIN
- **WHEN** `SELECT AGG(d.dept_count) AS dept_count, AGG(e.emp_count) AS emp_count, AGG(e.sum_sal) AS sum_sal, CAST(AGG(e.sum_sal) AS DOUBLE) / AGG(d.dept_count) AS sal_per_dept FROM scott_model.dept AS d LEFT JOIN scott_model.emp AS e ON e.deptno = d.deptno AND e.job = 'CLERK'` runs
- **THEN** it returns `(4, 4, 4150.00, 1037.50)`

#### Scenario: An ordinary aggregate counts the joined rows
- **WHEN** `SELECT SUM(m.sal) AS naive, AGG(m.sum_sal) AS m_sal FROM scott_model.emp AS e JOIN scott_model.emp AS m ON e.mgr = m.empno` runs
- **THEN** it returns `(43650.00, 19275.00)`

#### Scenario: A measure through a subquery operand
- **WHEN** `SELECT d.dname, AGG(t.payroll) AS payroll FROM scott_model.dept d LEFT JOIN (SELECT deptno, sum_sal AS payroll FROM scott_model.emp WHERE job = 'CLERK') t ON t.deptno = d.deptno GROUP BY d.dname ORDER BY d.dname` runs
- **THEN** it returns `(ACCOUNTING, 1300.00)`, `(OPERATIONS, NULL)`, `(RESEARCH, 1900.00)`, `(SALES, 950.00)`

### Requirement: An aggregate over aggregates reads as the native nested aggregation
Under `slayer`, an aggregate whose argument holds an aggregate, an `AGG` call or a bare measure column SHALL be
accepted wherever an aggregate is — the select list, `HAVING`, `ORDER BY`, `QUALIFY`, a window's arguments, and the
operand of `METRIC(…)` in a subquery — and SHALL mean what the native nested aggregation over the same tree means
(`queries/semantics`): `AVG(SUM(sal))` the native `avg(sum(emp.sal))`, `AVG(AGG(sum_sal))` the native aggregate over
`sum_sal`'s definition, `SUM(sum_sal)` the native `sum(emp.sum_sal)`, with the native query's rows and warnings.
Without `PER` (`lang/extensions`) each inner aggregate SHALL keep its native default grain. Under grouping sets it
SHALL be read per set. An aggregate over a measure carried through a subquery or CTE SHALL read that measure's
definition over the subquery's rows (`lang/measures` › A measure passes through a subquery unevaluated). In
`GROUP BY` it SHALL be refused as any aggregate is. Under `ossie` it SHALL be refused as `lang/conformance` › ossie
accepts Layer 2 queries only requires.

#### Scenario: Without PER
- **WHEN** `SELECT deptno, AVG(SUM(sal)) AS a FROM scott_model.emp GROUP BY deptno ORDER BY deptno` runs under `slayer`
- **THEN** it returns the rows and warnings of the native query with population `emp`, dimension `emp.deptno` and metric `avg(sum(emp.sal))`: `(10, 8750)`, `(20, 10875)`, `(30, 9400)`

#### Scenario: Over AGG and over a bare measure
- **WHEN** `SELECT AVG(AGG(sum_sal) PER (deptno)) AS a FROM scott_model.emp` and `SELECT AVG(sum_sal PER (deptno)) AS a FROM scott_model.emp` run under `slayer`
- **THEN** each returns the one row `9675`

#### Scenario: In HAVING, ORDER BY and a window
- **WHEN** `SELECT deptno FROM scott_model.emp GROUP BY deptno HAVING MAX(SUM(sal) PER (job)) > 5000 ORDER BY MAX(SUM(sal) PER (job)) DESC` runs under `slayer`
- **THEN** it returns `20`, `30`

#### Scenario: A metric defined over an aggregate of aggregates
- **WHEN** `WITH v AS (SELECT deptno, METRIC(AVG(SUM(sal) PER (job))) AS avg_job_pay FROM scott_model.emp) SELECT deptno, AGG(avg_job_pay) AS a FROM v GROUP BY deptno ORDER BY deptno` runs under `slayer`
- **THEN** it returns `(10, 2916.67)`, `(20, 3625)`, `(30, 3133.33)`, rounded to two places

#### Scenario: Over a measure carried through a CTE
- **WHEN** `WITH s AS (SELECT deptno, job, sum_sal AS payroll FROM scott_model.emp WHERE job <> 'PRESIDENT') SELECT MAX(AGG(payroll) PER (deptno)) AS m FROM s` runs under `slayer`
- **THEN** it returns the one row `10875`

#### Scenario: Every dataset-metric parity case
- **WHEN** each case of the dataset-metric name-parity suite (a dataset metric as an aggregation source, a filter, an order key and an aggregation parameter) runs as the SLayer SQL statement `to_slayer_sql` prints for it, grouping ordinals over such items included
- **THEN** each returns the rows of its native query

#### Scenario: In GROUP BY
- **WHEN** `SELECT 1 AS x FROM scott_model.emp GROUP BY AVG(SUM(sal))` runs
- **THEN** it fails with the typed error naming `GROUP BY`
