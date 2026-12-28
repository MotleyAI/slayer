## MODIFIED Requirements

### Requirement: Uses of a measure with no meaning are refused under every conformance
Each of these SHALL fail, under every conformance and before any database is read, with a typed error
naming the construct and the clause it stands in:
- `AGG` whose argument is neither a measure column nor, under `slayer`, an aggregate expression (`lang/measures` ›
  AGG over an aggregate expression counts the rows it reads once) — a field, an expression holding no aggregate,
  another `AGG`, `METRIC(…)`, and under `ossie` every expression;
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

#### Scenario: AGG of an aggregate under ossie
- **WHEN** `SELECT AGG(SUM(m.sal)) FROM scott_model.emp e JOIN scott_model.emp m ON e.mgr = m.empno` runs under `ossie`
- **THEN** it fails with the typed error naming the `AGG` argument and the `slayer` conformance

## ADDED Requirements

### Requirement: AGG over an aggregate expression counts the rows it reads once
Under `slayer`, `AGG(<expr>)` whose `<expr>` is an aggregate expression — an aggregation call, built in or custom, with
its `FILTER`, keyword arguments and `PER`, or scalar operators over such calls — SHALL be accepted wherever `AGG` of a
measure is, and SHALL mean the measure `METRIC(<expr>)` defined on the relations `<expr>` reads: each aggregation in it
is evaluated over the rows of the relations its argument reads that the statement's joins and `WHERE` reach, each row
once (`queries/joined-relations` › An aggregation counts the rows of the aliases it reads once). In a statement whose
`FROM` is one relation it SHALL return what `<expr>` returns.

#### Scenario: A sum through a self-join
- **WHEN** `SELECT AGG(SUM(m.sal)) AS s, AGG(AVG(m.sal)) AS a, AGG(COUNT(m.empno)) AS n, AGG(SUM(m.sal) / COUNT(m.empno)) AS r FROM scott_model.emp e JOIN scott_model.emp m ON e.mgr = m.empno` runs under `slayer`
- **THEN** it returns `(19275.00, 3212.50, 6, 3212.50)`, with no warning

#### Scenario: Equal to the measure defined on the relation
- **WHEN** `SELECT e.job, AGG(SUM(m.sal)) AS s FROM scott_model.emp e JOIN scott_model.emp m ON e.mgr = m.empno GROUP BY e.job ORDER BY e.job` and `SELECT e.job, AGG(m.rev) AS s FROM scott_model.emp e JOIN (SELECT *, METRIC(SUM(sal)) AS rev FROM scott_model.emp) m ON e.mgr = m.empno GROUP BY e.job ORDER BY e.job` run under `slayer`
- **THEN** each returns `(ANALYST, 2975.00)`, `(CLERK, 11300.00)`, `(MANAGER, 5000.00)`, `(SALESMAN, 2850.00)`

#### Scenario: Several relations
- **WHEN** `SELECT AGG(SUM(m.sal + 0 * e.sal)) AS pairs, AGG(SUM(m.sal)) AS m, COUNT(*) AS n FROM scott_model.emp e JOIN scott_model.emp m ON e.mgr = m.empno CROSS JOIN scott_model.dept d` runs under `slayer`
- **THEN** it returns `(43650.00, 19275.00, 52)`: the thirteen employee-manager pairs once each, the six managers once each, and the joined rows

#### Scenario: With FILTER, in HAVING and in ORDER BY
- **WHEN** `SELECT e.job, AGG(SUM(m.sal) FILTER (WHERE m.job = 'MANAGER')) AS s FROM scott_model.emp e JOIN scott_model.emp m ON e.mgr = m.empno GROUP BY e.job HAVING AGG(COUNT(m.empno)) > 1 ORDER BY AGG(SUM(m.sal)) DESC` runs under `slayer`
- **THEN** it returns `(CLERK, 5300.00)`: the one job whose employees report to more than one manager, summing the two of its four managers whose job is `MANAGER`

#### Scenario: One relation
- **WHEN** `SELECT deptno, AGG(SUM(sal)) AS s FROM scott_model.emp GROUP BY deptno ORDER BY deptno` runs under `slayer`
- **THEN** it returns `(10, 8750.00)`, `(20, 10875.00)`, `(30, 9400.00)`

### Requirement: A measure a subquery defines counts its defining rows through a join
A measure defined by `METRIC(<aggregate>)` in a subquery or CTE and read through a join of the enclosing statement
SHALL be evaluated over the rows of its defining `FROM` that the join reaches, each once, under every conformance,
whichever fields the subquery selects beside it — the field it aggregates included, under its own name or another —
and whether or not the relation it is defined over has measure columns of its own.

#### Scenario: Defined beside a key
- **WHEN** `SELECT AGG(m.rev) FROM scott_model.emp e JOIN (SELECT empno, METRIC(SUM(sal)) AS rev FROM scott_model.emp) m ON e.mgr = m.empno` runs under each conformance
- **THEN** it returns `19275.00`

#### Scenario: Defined beside the field it sums
- **WHEN** `SELECT AGG(m.rev) FROM scott_model.emp e JOIN (SELECT empno, sal, METRIC(SUM(sal)) AS rev FROM scott_model.emp) m ON e.mgr = m.empno`, the same with `sal AS pay, sal` selected, the same with `*` selected, and `WITH m AS (SELECT empno, sal, METRIC(SUM(sal)) AS rev FROM scott_model.emp) SELECT AGG(m.rev) FROM scott_model.emp e JOIN m ON e.mgr = m.empno` run under each conformance
- **THEN** each returns `19275.00`

#### Scenario: A derived definition and a count
- **WHEN** `SELECT AGG(m.rev) FROM scott_model.emp e JOIN (SELECT empno, METRIC(AGG(sum_sal) + SUM(sal)) AS rev FROM scott_model.emp) m ON e.mgr = m.empno` and `SELECT AGG(d.n) FROM scott_model.emp e JOIN (SELECT deptno, METRIC(COUNT(loc)) AS n FROM scott_model.dept) d ON e.deptno = d.deptno` run under `slayer`
- **THEN** they return `38550.00` and `3`

#### Scenario: A limited subquery, and the subquery on the left
- **WHEN** `SELECT AGG(m.rev) FROM scott_model.emp e JOIN (SELECT empno, METRIC(SUM(sal)) AS rev FROM scott_model.emp ORDER BY empno LIMIT 100) m ON e.mgr = m.empno` and `SELECT AGG(m.rev) FROM (SELECT empno, METRIC(SUM(sal)) AS rev FROM scott_model.emp) m JOIN scott_model.emp e ON e.mgr = m.empno` run under `slayer`
- **THEN** each returns `19275.00`

#### Scenario: A relation with no measure columns
- **WHEN** a relation `notes` with fields `id` and `n` and no measure column holds the rows `(1, 10)` and `(2, 20)`, and `SELECT AGG(t.s) FROM <model>.notes a JOIN (SELECT id, METRIC(SUM(n)) AS s FROM <model>.notes) t ON t.id <= a.id` runs under `slayer`
- **THEN** it returns `30`

### Requirement: An ordinary aggregate over rows a join may have repeated is warned
An ordinary aggregate in a statement — one outside `AGG(…)` and `METRIC(…)` — SHALL keep SQL's value under every
conformance, and when it is duplicate-sensitive and reads rows a join may have repeated
(`queries/joined-relations` › An aggregation over rows a join may have repeated is warned), whether the join stands in
its own `FROM` or in a subquery or CTE it reads, the response SHALL carry one warning for it. The warning SHALL name
the aggregate as written, its place in the statement (the clause, and the select item's alias or position), the join
that may repeat its rows, and the fix: under `slayer`, the aggregate inside `AGG(…)` when the join stands in its own
`FROM`, else moving it into the subquery or CTE that joins; under `ossie`, defining it with `METRIC` in a subquery on
the relation it reads. It SHALL appear in every output format of every surface that returns a statement's warnings.

#### Scenario: Beside a measure
- **WHEN** `SELECT SUM(m.sal) AS naive, AGG(m.sum_sal) AS m_sal FROM scott_model.emp AS e JOIN scott_model.emp AS m ON e.mgr = m.empno` runs under each conformance
- **THEN** it returns `(43650.00, 19275.00)` with one warning naming `SUM(m.sal)`, the select item `naive` and the join to `e`; under `slayer` the fix reads `AGG(SUM(m.sal))`, under `ossie` it names `METRIC`

#### Scenario: Through a CTE
- **WHEN** `WITH j AS (SELECT m.sal FROM scott_model.emp e JOIN scott_model.emp m ON e.mgr = m.empno) SELECT SUM(sal) AS s FROM j` and the same with a further `WITH k AS (SELECT sal FROM j)` read in its place run under `slayer`
- **THEN** each returns `43650.00` with one warning naming `SUM(sal)` and the join inside `j`

#### Scenario: One warning per aggregate
- **WHEN** `SELECT SUM(m.sal) AS a, AVG(m.sal) AS b, MAX(m.sal) AS c, COUNT(DISTINCT m.empno) AS d, COUNT(*) AS n FROM scott_model.emp e JOIN scott_model.emp m ON e.mgr = m.empno` runs under `slayer`
- **THEN** it returns `(43650.00, 3357.69, 5000.00, 6, 13)` to two places with two warnings, for `a` and for `b`

#### Scenario: A join that repeats nothing the aggregate reads
- **WHEN** `SELECT SUM(e.sal) AS s, COUNT(*) AS n FROM scott_model.emp e JOIN scott_model.dept d ON e.deptno = d.deptno` and `SELECT SUM(d.deptno) AS s FROM scott_model.emp e JOIN scott_model.dept d ON e.deptno = d.deptno` run under `slayer`
- **THEN** the first returns `(29025.00, 14)` with no warning, and the second `310` with one warning naming `SUM(d.deptno)`

#### Scenario: Every clause keeps SQL's rows
- **WHEN** over `scott_model.emp e JOIN scott_model.emp m ON e.mgr = m.empno`, statements selecting `SUM(m.sal)` with each of `GROUP BY e.job HAVING SUM(m.sal) > 6000`, `ORDER BY SUM(m.sal) DESC LIMIT 2 OFFSET 1`, `SELECT DISTINCT`, `GROUP BY ROLLUP (e.job)`, `FILTER (WHERE m.job = 'MANAGER')`, `SUM(SUM(m.sal)) OVER ()`, `QUALIFY RANK() OVER (ORDER BY SUM(m.sal) DESC) = 1`, a grouping key `m.dept.dname`, a branch of `UNION ALL`, a top-level `*` beside it in a subquery, and no `GROUP BY` beside a plain field run under `slayer`
- **THEN** each returns the rows the same statement returns when the join is written as a raw-row subquery selecting the fields it reads, and carries the warning

#### Scenario: native_names changes no value
- **WHEN** `SELECT e.job, sum(m.sal) AS n FROM scott_model.emp e JOIN scott_model.emp m ON e.mgr = m.empno GROUP BY 1 ORDER BY 1` runs with and without `WITH (native_names = TRUE)`, and `SELECT sum(m.sal) AS naive, AGG(sum(m.sal)) AS once FROM` the same join runs with it
- **THEN** the first returns the same rows both ways, `(ANALYST, 5950.00)`, `(CLERK, 11300.00)`, `(MANAGER, 15000.00)`, `(SALESMAN, 11400.00)`, each with the warning, and the second returns `(43650.00, 19275.00)` with one warning, for `naive`

#### Scenario: Beside a subquery
- **WHEN** `SELECT e.job, SUM(m.sal) AS s, (SELECT COUNT(*) FROM scott_model.dept) AS n FROM` the join `GROUP BY e.job`, and the same statement with `HAVING SUM(m.sal) > (SELECT MIN(sal) FROM scott_model.emp)` in place of the select-list subquery, run under `slayer`
- **THEN** each returns SQL's rows, `5950.00`, `11300.00`, `15000.00` and `11400.00` for `s`, with the warning naming `SUM(m.sal)` and `AGG(SUM(m.sal))`

#### Scenario: Every output format
- **WHEN** the first statement of `Beside a measure` runs through the MCP `query` tool as markdown and as JSON, and through the REST query endpoint
- **THEN** each response carries the warning with its aggregate, place, join and fix
