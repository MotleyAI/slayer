## MODIFIED Requirements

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
native expression) and is refused under `ossie-l2` (`lang/conformance` › ossie-l2 accepts Layer 2 queries only).

#### Scenario: AGG of a field and of an expression
- **WHEN** `SELECT AGG(sal) FROM scott_model.emp` and `SELECT AGG(sum_sal + sum_comm) FROM scott_model.emp` run
- **THEN** each fails with the typed error naming the `AGG` argument; the second suggests `AGG(sum_sal) + AGG(sum_comm)`

#### Scenario: AGG with FILTER
- **WHEN** `SELECT deptno, AGG(sum_sal) FILTER (WHERE job = 'CLERK') FROM scott_model.emp GROUP BY deptno` runs under `ossie-l2` and under `slayer`
- **THEN** under `ossie-l2` it fails with the typed error naming the `FILTER` clause on `AGG`, and under `slayer` it returns `(10, 1300.00)`, `(20, 1900.00)`, `(30, 950.00)`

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
