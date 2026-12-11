## MODIFIED Requirements

### Requirement: A statement with no aggregation returns the relation's rows
A statement with no `GROUP BY`, no `HAVING`, no aggregate and no evaluated measure SHALL return one row per
row of its relation that passes `WHERE`, duplicates kept, each select item evaluated per row. A window
function among its select items SHALL be evaluated over the rows that pass `WHERE`, as SQL evaluates it.
`SELECT DISTINCT` SHALL return each distinct row once.

#### Scenario: Raw rows keep duplicates
- **WHEN** `SELECT deptno FROM scott_model.emp` runs
- **THEN** it returns fourteen rows: `10` three times, `20` five times, `30` six times

#### Scenario: A computed column per row
- **WHEN** `SELECT deptno, sal * 2 AS dbl FROM scott_model.emp WHERE job = 'CLERK'` runs
- **THEN** it returns `(20, 1600.00)`, `(20, 2200.00)`, `(30, 1900.00)`, `(10, 2600.00)` as a multiset

#### Scenario: A window over the rows WHERE keeps
- **WHEN** `SELECT deptno, SUM(sal) OVER (PARTITION BY deptno) AS t FROM scott_model.emp WHERE job = 'CLERK'` runs, on every Tier-1 database, and so does the native query it converts to
- **THEN** each returns `(10, 1300.00)`, `(20, 1900.00)`, `(20, 1900.00)`, `(30, 950.00)` as a multiset

#### Scenario: DISTINCT
- **WHEN** `SELECT DISTINCT deptno FROM scott_model.emp ORDER BY deptno` runs
- **THEN** it returns `10`, `20`, `30`
