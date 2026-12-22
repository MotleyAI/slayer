## MODIFIED Requirements

### Requirement: An aggregated statement returns one row per group
A statement with `GROUP BY`, `HAVING`, an aggregate or an evaluated measure SHALL be aggregated: one row per
distinct value of its grouping keys among the rows passing `WHERE`, or exactly one row when it has no
grouping key. A grouping key SHALL be any row-level expression, and need not be selected; a row SHALL be
returned for each group even where two groups return equal rows. `HAVING` SHALL be applied after grouping,
with or without `GROUP BY` and whether or not its predicate holds an aggregate; the conjuncts of `HAVING` SHALL be
evaluated together over every group, a window among them included. A window over aggregates in the select list,
`ORDER BY` or `QUALIFY` SHALL be evaluated, as SQL evaluates it, over the statement's groups that `HAVING` keeps —
under grouping sets, over the groups of every set together.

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

#### Scenario: A window over the groups HAVING keeps
- **WHEN** `SELECT deptno, AGG(sum_sal) AS s, RANK() OVER (ORDER BY AGG(sum_sal) DESC) AS r FROM scott_model.emp GROUP BY deptno HAVING AGG(sum_sal) < 10000 ORDER BY deptno` runs, on every Tier-1 database
- **THEN** it returns `(10, 8750.00, 2)`, `(30, 9400.00, 1)`

#### Scenario: A window ordering the groups HAVING keeps
- **WHEN** `SELECT deptno FROM scott_model.emp GROUP BY deptno HAVING AGG(sum_sal) < 10000 ORDER BY RANK() OVER (ORDER BY AGG(sum_sal) DESC) LIMIT 1` runs
- **THEN** it returns `30`

#### Scenario: A window in HAVING
- **WHEN** `SELECT deptno FROM scott_model.emp GROUP BY deptno HAVING AGG(sum_sal) < 10000 AND RANK() OVER (ORDER BY AGG(sum_sal) DESC) = 2 ORDER BY deptno` runs under `slayer`
- **THEN** it returns `30`: the rank is taken over every department, as the native filter takes it

#### Scenario: A window over every grouping set's rows
- **WHEN** `SELECT deptno, AGG(sum_sal) AS s, RANK() OVER (ORDER BY AGG(sum_sal) DESC) AS r FROM scott_model.emp GROUP BY ROLLUP (deptno) ORDER BY deptno NULLS LAST` runs, on every Tier-1 database
- **THEN** it returns `(10, 8750.00, 4)`, `(20, 10875.00, 2)`, `(30, 9400.00, 3)`, `(NULL, 29025.00, 1)`

#### Scenario: QUALIFY over every grouping set's rows
- **WHEN** `SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY ROLLUP (deptno) QUALIFY RANK() OVER (ORDER BY AGG(sum_sal) DESC) <= 2 ORDER BY deptno NULLS LAST` runs
- **THEN** it returns `(20, 10875.00)`, `(NULL, 29025.00)`
