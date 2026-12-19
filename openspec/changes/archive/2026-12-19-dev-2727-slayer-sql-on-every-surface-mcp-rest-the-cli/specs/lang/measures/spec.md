## MODIFIED Requirements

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
