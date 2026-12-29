## MODIFIED Requirements

### Requirement: A subquery is accepted in every expression position
A parenthesised query SHALL be accepted, under every conformance, as a scalar subquery wherever an expression is —
the select list, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, and inside another subquery — and as the operand of
`EXISTS`, `IN`, `NOT IN` and a comparison quantified by `ANY`, `SOME` or `ALL`. Its relation, filters, grouping and
measures SHALL be its own: an `AGG` inside it SHALL be evaluated over the rows of its own `FROM` that pass its own
`WHERE`, never filtered by the enclosing statement's clauses. A subquery in `WHERE` SHALL NOT make the enclosing
statement aggregated. In an aggregated statement an uncorrelated scalar subquery SHALL be a constant: accepted in the
select list, `HAVING` and `ORDER BY`, alone or combined with aggregates, whether or not it aggregates, reading the same
value in every group and NULL when it returns no row, and never adding or removing a group.

#### Scenario: AGG in an uncorrelated subquery in WHERE
- **WHEN** upstream case `a11_agg_in_where_subquery` — `SELECT deptno, AGG(emp_count) AS emp_count FROM scott_model.emp WHERE sal > (SELECT AGG(avg_sal) FROM scott_model.emp) GROUP BY deptno ORDER BY deptno` — runs under each conformance
- **THEN** it returns `(10, 2)`, `(20, 3)`, `(30, 1)`

#### Scenario: The enclosing WHERE does not reach the subquery
- **WHEN** `SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp WHERE job <> 'PRESIDENT' AND sal > (SELECT AGG(avg_sal) FROM scott_model.emp WHERE job = 'CLERK') GROUP BY deptno ORDER BY deptno` runs
- **THEN** it returns `(10, 2)`, `(20, 4)`, `(30, 5)`: the clerks' average is `1037.50`

#### Scenario: A scalar subquery in a raw-row select list
- **WHEN** `SELECT ename, sal - (SELECT AGG(avg_sal) FROM scott_model.emp) AS diff FROM scott_model.emp WHERE deptno = 10 ORDER BY ename` runs
- **THEN** it returns `(CLARK, 376.79)`, `(KING, 2926.79)`, `(MILLER, -773.21)` to two places

#### Scenario: A share of an uncorrelated total in an aggregated select list
- **WHEN** `SELECT deptno, SUM(sal) / (SELECT SUM(sal) FROM scott_model.emp) AS share FROM scott_model.emp GROUP BY 1 ORDER BY 1` runs under each conformance
- **THEN** it returns `(10, 0.3015)`, `(20, 0.3747)`, `(30, 0.3239)` to four places

#### Scenario: The share with AGG measures
- **WHEN** `SELECT deptno, AGG(sum_sal) / (SELECT AGG(sum_sal) FROM scott_model.emp) AS share FROM scott_model.emp GROUP BY 1 ORDER BY 1` runs under each conformance
- **THEN** it returns `(10, 0.3015)`, `(20, 0.3747)`, `(30, 0.3239)` to four places

#### Scenario: The share of a filtered total
- **WHEN** `SELECT deptno, SUM(sal) / (SELECT SUM(sal) FROM scott_model.emp WHERE job <> 'CLERK') AS share FROM scott_model.emp GROUP BY 1 ORDER BY 1` runs under each conformance
- **THEN** it returns `(10, 0.3518)`, `(20, 0.4372)`, `(30, 0.3779)` to four places: the enclosing statement's rows are not filtered

#### Scenario: An unaggregated subquery in an aggregated select list
- **WHEN** `SELECT deptno, SUM(sal) / (SELECT sal FROM scott_model.emp WHERE empno = 7839) AS share FROM scott_model.emp GROUP BY 1 ORDER BY 1` runs under each conformance
- **THEN** it returns `(10, 1.75)`, `(20, 2.175)`, `(30, 1.88)`

#### Scenario: A subquery combined with an aggregate in ORDER BY
- **WHEN** `SELECT deptno, SUM(sal) AS x FROM scott_model.emp GROUP BY 1 ORDER BY SUM(sal) / (SELECT SUM(sal) FROM scott_model.emp) DESC` runs under each conformance
- **THEN** it returns departments `20`, `30`, `10` in that order

#### Scenario: A share with no GROUP BY
- **WHEN** `SELECT SUM(sal) / (SELECT SUM(sal) FROM scott_model.emp) AS share FROM scott_model.emp` runs under each conformance
- **THEN** it returns the one row `(1)`

#### Scenario: A subquery beside an aggregate over no rows
- **WHEN** `SELECT (SELECT SUM(sal) FROM scott_model.emp) AS t, COUNT(*) AS n FROM scott_model.emp WHERE deptno = 99` runs under each conformance
- **THEN** it returns the one row `(29025, 0)`; with `GROUP BY deptno` added and `deptno` selected, it returns no row

#### Scenario: A share over a joined relation
- **WHEN** `SELECT d.dname, SUM(e.sal) / (SELECT SUM(sal) FROM scott_model.emp) AS share FROM scott_model.emp e JOIN scott_model.dept d ON e.deptno = d.deptno GROUP BY 1 ORDER BY 1` runs under each conformance
- **THEN** it returns `(ACCOUNTING, 0.3015)`, `(RESEARCH, 0.3747)`, `(SALES, 0.3239)` to four places

#### Scenario: A subquery as a window's partition key
- **WHEN** `SELECT deptno, RANK() OVER (PARTITION BY (SELECT SUM(sal) FROM scott_model.emp) ORDER BY SUM(sal) DESC) AS r FROM scott_model.emp GROUP BY deptno ORDER BY deptno` runs under each conformance
- **THEN** it returns `(10, 3)`, `(20, 1)`, `(30, 2)`
