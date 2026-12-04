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
the rows that level returns, a row with a NULL in any column included. A measure column a subquery does not
select SHALL NOT be a column of it.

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

#### Scenario: An unselected measure is not a column
- **WHEN** `SELECT AGG(sum_sal) AS s FROM (SELECT deptno FROM scott_model.emp) t` runs
- **THEN** it fails with a typed error naming `sum_sal` and listing `t`'s columns

### Requirement: METRIC defines a measure in a subquery
In the select list of a subquery or CTE over one relation, `METRIC(<expr>) [AS] name` SHALL define a measure column
`name` of that subquery, where `<expr>` is an aggregate expression: a scalar expression every value of which comes
from an aggregate call or an `AGG` call, holding no `METRIC` call. Evaluated by `AGG(name)`, it SHALL return what
`<expr>` returns over the rows `lang/measures` › A measure passes through a subquery unevaluated gives a measure of
that subquery, each inner `AGG` evaluated on its own. `METRIC` SHALL NOT be an aggregate: the definition SHALL NOT
make its subquery aggregated. `METRIC(…)` SHALL be a whole select item of a `SELECT` that is not aggregated.
`METRIC(…)` in the outermost select list SHALL be judged as any select item returning an unevaluated measure is
(`lang/conformance`). `<expr> TO MEASURE AS name` SHALL be read as `METRIC(<expr>) AS name` under `slayer`, with a
deprecation warning naming `METRIC`, and refused under `ossie-l2` (`lang/conformance`).

#### Scenario: A base measure
- **WHEN** `WITH v AS (SELECT deptno, METRIC(SUM(sal)) AS payroll FROM scott_model.emp WHERE job = 'CLERK') SELECT deptno, AGG(payroll) AS payroll FROM v GROUP BY deptno ORDER BY deptno` runs
- **THEN** it returns `(10, 1300.00)`, `(20, 1900.00)`, `(30, 950.00)`

#### Scenario: A derived measure
- **WHEN** `WITH v AS (SELECT deptno, METRIC(AGG(sum_sal) / AGG(emp_count)) AS avg_pay FROM scott_model.emp) SELECT deptno, AGG(avg_pay) AS avg_pay FROM v GROUP BY deptno ORDER BY deptno` runs
- **THEN** it returns the departments' `sum_sal` divided by their `emp_count`: `2916.67`, `2175.00`, `1566.67` to two places

#### Scenario: The deprecated spelling
- **WHEN** the base-measure statement is written with `SUM(sal) TO MEASURE AS payroll` and runs under `slayer`
- **THEN** it returns the same rows with a deprecation warning naming `METRIC`

### Requirement: Uses of a measure with no meaning are refused under every conformance
Each of these SHALL fail, under every conformance and before any database is read, with a typed error
naming the construct and the clause it stands in:
- `AGG` whose argument is not a measure column — a field, an expression, another `AGG`, a `METRIC` call;
- `AGG(m) FILTER (WHERE …)`;
- `METRIC(<expr>)` whose `<expr>` holds a value that comes from no aggregate, or holds a `METRIC` call;
- `METRIC(…)` inside an expression, or as a select item of an aggregated `SELECT`;
- `GROUP BY` a measure column or an expression holding an aggregate or `AGG` call;
- `DISTINCT` in a subquery or CTE whose select list returns an unevaluated measure;
- a measure column of a subquery with `LIMIT` or `OFFSET` whose metric reads another dataset.

#### Scenario: AGG of a field and of an expression
- **WHEN** `SELECT AGG(sal) FROM scott_model.emp` and `SELECT AGG(sum_sal + sum_comm) FROM scott_model.emp` run
- **THEN** each fails with the typed error naming the `AGG` argument; the second suggests `AGG(sum_sal) + AGG(sum_comm)`

#### Scenario: AGG with FILTER
- **WHEN** `SELECT deptno, AGG(sum_sal) FILTER (WHERE job = 'CLERK') FROM scott_model.emp GROUP BY deptno` runs
- **THEN** it fails with the typed error naming the `FILTER` clause on `AGG`

#### Scenario: TO MEASURE over a non-aggregate
- **WHEN** `WITH v AS (SELECT deptno, METRIC(sal) AS m FROM scott_model.emp) SELECT AGG(m) FROM v` runs, and the same with `sal TO MEASURE AS m` under `slayer`
- **THEN** each fails with the typed error naming `sal` as not an aggregate

#### Scenario: METRIC out of place
- **WHEN** statements hold `METRIC(SUM(sal)) + 1` in a subquery's select list, `AGG(METRIC(SUM(sal)))`, `METRIC(SUM(sal) + METRIC(COUNT(*)))`, and `SELECT deptno, METRIC(SUM(sal)) AS m FROM scott_model.emp GROUP BY deptno` as a subquery
- **THEN** each fails with the typed error naming the `METRIC` call and its clause

#### Scenario: Grouping by a measure
- **WHEN** `SELECT deptno FROM scott_model.emp GROUP BY sum_sal` and `SELECT deptno FROM scott_model.emp GROUP BY AGG(sum_sal)` run
- **THEN** each fails with the typed error naming `GROUP BY`

#### Scenario: DISTINCT over an unevaluated measure in a subquery
- **WHEN** `SELECT deptno, AGG(sum_sal) FROM (SELECT DISTINCT deptno, sum_sal FROM scott_model.emp) t GROUP BY deptno` runs
- **THEN** it fails with the typed error naming `DISTINCT` and `sum_sal`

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
