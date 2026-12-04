## RENAMED Requirements

- FROM: `### Requirement: TO MEASURE defines a measure in a subquery`
- TO: `### Requirement: METRIC defines a measure in a subquery`

## MODIFIED Requirements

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

## ADDED Requirements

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
