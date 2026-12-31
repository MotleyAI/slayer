## ADDED Requirements

### Requirement: A plain aggregate over a path is refused
An ordinary aggregate in a statement — one outside `AGG(…)` and `METRIC(…)` — whose argument reads a relationship path
(a name `FROM` does not capture that reaches another dataset, from one relation or past a join's alias, a list's
elements included) SHALL fail with `DistinctDimensionValuesError` before any database is read, placed at its select
item or clause, its fix naming `AGG(<aggregate>)` as written and, for a to-many path, `CROSS JOIN UNNEST(<path>)`.
`AGG(<aggregate>)` SHALL keep counting each row of the datasets its aggregate reads once. A path a subquery or CTE
selects SHALL be a column of that subquery, read over its rows as in SQL. A path as a grouping key or in a condition
SHALL keep its meaning (`lang/conformance` › The default conformance accepts every native expression). An ordinary
aggregate over the fields of `FROM`'s relations SHALL be unchanged.

Scenario data: `orders` holds eight rows whose customers are 1, 1, 2, 2, 3, 3, 4 and none, with statuses paid, paid,
void, paid, open, paid, open, paid in that order; `orders` relates many-to-one to `customers`, which holds ids 1 to 4.

#### Scenario: A to-one path is refused
- **WHEN** `SELECT SUM(customers.id * 1) AS s FROM orders` runs under `slayer`, and the database is sealed
- **THEN** it fails with `DistinctDimensionValuesError` placed at `s`, its fix naming `AGG(SUM(customers.id * 1))`, and no name SLayer minted

#### Scenario: Its AGG form
- **WHEN** `SELECT AGG(SUM(customers.id * 1)) AS once FROM orders` runs under `slayer`, and again with `WHERE status = 'void'`
- **THEN** it returns `10`, and `2` with the condition

#### Scenario: Grouped, and a row that reaches nothing
- **WHEN** `SELECT status, AGG(SUM(customers.id * 1)) AS s FROM orders GROUP BY 1 ORDER BY 1` runs under `slayer`
- **THEN** it returns `(open, 7)`, `(paid, 6)`, `(void, 2)`: each customer once per status, the paid order with no customer adding nothing

#### Scenario: The same rows with the join written out
- **WHEN** `SELECT SUM(c.id * 1) AS s FROM orders o LEFT JOIN customers c ON o.customer_id = c.id` runs
- **THEN** it returns `16`, SQL's sum over the joined rows

#### Scenario: A path past a join's alias
- **WHEN** `SELECT SUM(o.customers.id * 1) AS s FROM orders o JOIN customers c ON c.id = o.customer_id` runs under `slayer`, and the database is sealed
- **THEN** it fails as a to-one path does, its fix naming `AGG(SUM(o.customers.id * 1))`

#### Scenario: A to-many path is refused
- **WHEN** `SELECT region, SUM(orders.amount) AS s FROM customers GROUP BY 1` runs under `slayer`, and the database is sealed
- **THEN** it fails with `DistinctDimensionValuesError` placed at `s`, its fix naming `AGG(SUM(orders.amount))` and `CROSS JOIN UNNEST(orders)`, and no name SLayer minted

#### Scenario: The fix returns each row once
- **WHEN** `SELECT region, AGG(SUM(orders.amount)) AS s FROM customers GROUP BY 1 ORDER BY 1` runs under `slayer`
- **THEN** it returns what the same statement with `SUM(orders.amount)` returned before this change: `(APAC, 210.0)`, `(EU, 247.5)`, `(US, 68.0)`

#### Scenario: A path through a subquery
- **WHEN** `SELECT status, SUM(x) AS s FROM (SELECT status, customers.id * 1 AS x FROM orders) t GROUP BY 1 ORDER BY 1` runs under `slayer`
- **THEN** it returns `(open, 7)`, `(paid, 7)`, `(void, 2)`

#### Scenario: A to-many path as a grouping key
- **WHEN** `SELECT orders.status, COUNT(*) AS n FROM customers GROUP BY 1 ORDER BY 1` runs under `slayer`
- **THEN** it returns `(open, 2)`, `(paid, 3)`, `(void, 1)` with the `associated` warning, as before this change

#### Scenario: The relation's own fields
- **WHEN** `SELECT status, SUM(amount) AS s, COUNT(*) AS n FROM orders GROUP BY 1` runs under each conformance
- **THEN** it returns what it returned before this change, with no warning

#### Scenario: ossie
- **WHEN** the first scenario's statement runs under `ossie`
- **THEN** it fails with the typed error naming the path, as every relationship path does there

## MODIFIED Requirements

### Requirement: An ordinary aggregate over rows a join may have repeated is warned
An ordinary aggregate in a statement — one outside `AGG(…)` and `METRIC(…)` — SHALL keep SQL's value under every
conformance, and when it is duplicate-sensitive and reads rows a join may have repeated
(`queries/joined-relations` › An aggregation over rows a join may have repeated is warned), whether the join stands in
its own `FROM` or in a subquery or CTE it reads, the response SHALL carry one warning for it. The warning SHALL name
the aggregate as written, its place in the statement (the clause, and the select item's alias or position), the join
that may repeat its rows, and the fix: under `slayer`, the aggregate inside `AGG(…)` when the join stands in its own
`SELECT`, else moving it into the subquery or CTE that joins; under `ossie`, defining it with
`METRIC` in a subquery on the relation it reads. It SHALL appear in every output format of every surface that
returns a statement's warnings.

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
- **WHEN** `SELECT e.job, sum(m.sal) AS n FROM scott_model.emp e JOIN scott_model.emp m ON e.mgr = m.empno GROUP BY 1 ORDER BY 1` runs with and without `WITH (native_names = TRUE)`
- **THEN** it returns the same rows both ways, `(ANALYST, 5950.00)`, `(CLERK, 11300.00)`, `(MANAGER, 15000.00)`, `(SALESMAN, 11400.00)`, and the run with the setting adds its deprecation warning

#### Scenario: Beside a subquery
- **WHEN** `SELECT e.job, SUM(m.sal) AS s, (SELECT COUNT(*) FROM scott_model.dept) AS n FROM` the join `GROUP BY e.job`, and the same statement with `HAVING SUM(m.sal) > (SELECT MIN(sal) FROM scott_model.emp)` in place of the select-list subquery, run under `slayer`
- **THEN** each returns SQL's rows, `5950.00`, `11300.00`, `15000.00` and `11400.00` for `s`, with the warning naming `SUM(m.sal)` and `AGG(SUM(m.sal))`

#### Scenario: Every output format
- **WHEN** the first statement of `Beside a measure` runs through the MCP `query` tool as markdown and as JSON, and through the REST query endpoint
- **THEN** each response carries the warning with its aggregate, place, join and fix
