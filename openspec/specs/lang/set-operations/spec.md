# lang/set-operations Specification

## Purpose
Set operators in SLayer SQL: `UNION`, `INTERSECT` and `EXCEPT`, with or without `ALL`, over inputs whose measures are
evaluated or projected away, with standard SQL's rows on every Tier-1 database (Ossie Layer 2 §7.8).

## Requirements

### Requirement: Set operators return standard SQL's rows
`UNION`, `INTERSECT` and `EXCEPT`, each optionally followed by `ALL` (or `DISTINCT`, the default), SHALL return,
under every conformance and on every Tier-1 database, the rows standard SQL returns: without `ALL` the distinct rows;
with `ALL` a multiset in which `UNION ALL` keeps every row, `INTERSECT ALL` keeps `min(m, n)` copies and
`EXCEPT ALL` keeps `max(m - n, 0)` copies of a row the left input holds `m` times and the right `n` times. Rows SHALL
be compared whole, NULL equal to NULL. `INTERSECT` SHALL bind tighter than `UNION` and `EXCEPT`, which associate to
the left; parentheses SHALL group as written. A query body in parentheses SHALL accept its own `ORDER BY`, `LIMIT`
and `OFFSET`, applied to that body; the `ORDER BY`, `LIMIT` and `OFFSET` after the last operand SHALL apply to the whole result, and that
`ORDER BY` SHALL name output columns, by name or ordinal. A set operation SHALL be accepted wherever a query is: the
statement, a CTE, a derived table and a subquery.

#### Scenario: An aggregate over AGG values beside a grand total
- **WHEN** upstream case `a12_aggregate_over_agg_values` — `SELECT 'avg payroll per dept' AS metric, AVG(CAST(dept_sal AS DOUBLE)) AS amount FROM (SELECT deptno, AGG(sum_sal) AS dept_sal FROM scott_model.emp GROUP BY deptno) AS d UNION ALL SELECT 'avg salary per emp', AGG(avg_sal) FROM scott_model.emp ORDER BY metric` — runs under each conformance
- **THEN** it returns `(avg payroll per dept, 9675.00)` and `(avg salary per emp, 2073.21)` in that order, with columns `metric` and `amount`

#### Scenario: INTERSECT ALL and EXCEPT ALL keep multiplicities
- **WHEN** `SELECT deptno FROM scott_model.emp INTERSECT ALL SELECT deptno FROM scott_model.emp WHERE job = 'CLERK' ORDER BY deptno` and the same with `EXCEPT ALL` run on SQLite and on DuckDB
- **THEN** the first returns `10`, `20`, `20`, `30`, and the second returns `10` twice, `20` three times and `30` five times

#### Scenario: INTERSECT binds tighter than UNION
- **WHEN** `SELECT deptno FROM scott_model.dept UNION SELECT deptno FROM scott_model.emp WHERE job = 'PRESIDENT' INTERSECT SELECT deptno FROM scott_model.emp WHERE job = 'ANALYST' ORDER BY deptno` runs
- **THEN** it returns `10`, `20`, `30`, `40`

#### Scenario: NULLs compare equal
- **WHEN** `SELECT comm FROM scott_model.emp INTERSECT SELECT comm FROM scott_model.emp WHERE deptno = 10` runs
- **THEN** it returns the one row `NULL`

### Requirement: A set operation's columns are positional and typed once
The inputs of a set operation SHALL have the same number of columns, matched by position; the result's columns SHALL
take the names of the first input's. Each result column's type SHALL be the common type of its inputs' columns under
SLayer's one typing, every input converted to it before the operation, a column that is NULL in every row of an
input taking the other inputs' type. Inputs whose column counts differ, or whose types have no common type, SHALL
fail with a typed error naming the operator and the column position, before any database is read.

#### Scenario: Integer and decimal unify
- **WHEN** `SELECT deptno AS x FROM scott_model.dept WHERE deptno = 10 UNION ALL SELECT 1.5 FROM scott_model.dept WHERE deptno = 10` runs
- **THEN** it returns `10` and `1.5` in one numeric column `x`

#### Scenario: Incompatible inputs
- **WHEN** `SELECT deptno FROM scott_model.dept UNION SELECT dname FROM scott_model.dept` and `SELECT deptno, dname FROM scott_model.dept UNION SELECT deptno FROM scott_model.dept` run
- **THEN** each fails with the typed error naming `UNION` and column 1, then the column count

### Requirement: A set operation over an unevaluated measure is refused
A set operation SHALL fail, under every conformance and before any database is read, with a typed error naming the
operator and the measure when one of its inputs is a subquery or CTE body whose select list returns an unevaluated
measure (§7.8). In the outermost statement, a bare measure in an input's select list SHALL be judged as a bare
measure of any outermost select list (`lang/conformance`).

#### Scenario: Measures in a subquery's union
- **WHEN** `SELECT AGG(s) FROM (SELECT sum_sal AS s FROM scott_model.emp UNION ALL SELECT sum_sal FROM scott_model.emp) t` runs under each conformance
- **THEN** it fails with the typed error naming `UNION ALL` and `sum_sal`

#### Scenario: Evaluated or projected away
- **WHEN** `SELECT deptno FROM scott_model.emp UNION SELECT deptno FROM scott_model.dept ORDER BY deptno` runs under `ossie-l2`
- **THEN** it returns `10`, `20`, `30`, `40`
