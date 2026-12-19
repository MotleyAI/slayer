## MODIFIED Requirements

### Requirement: A set operation over an unevaluated measure is refused
A set operation SHALL fail, under every conformance and before any database is read, with a typed error naming the
operator and the measure when one of its inputs is a subquery or CTE body whose select list returns an unevaluated
measure (§7.8). In the outermost statement, a bare measure in an input's select list SHALL be judged as a bare
measure of any outermost select list (`lang/conformance`).

#### Scenario: Measures in a subquery's union
- **WHEN** `SELECT AGG(s) FROM (SELECT sum_sal AS s FROM scott_model.emp UNION ALL SELECT sum_sal FROM scott_model.emp) t` runs under each conformance
- **THEN** it fails with the typed error naming `UNION ALL` and `sum_sal`

#### Scenario: Evaluated or projected away
- **WHEN** `SELECT deptno FROM scott_model.emp UNION SELECT deptno FROM scott_model.dept ORDER BY deptno` runs under `ossie`
- **THEN** it returns `10`, `20`, `30`, `40`
