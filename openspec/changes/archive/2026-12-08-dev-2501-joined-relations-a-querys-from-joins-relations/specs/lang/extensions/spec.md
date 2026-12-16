## MODIFIED Requirements

### Requirement: A statement with no FROM is a root-less query
Under `slayer`, a statement with no `FROM` that reads a dataset SHALL convert to a query with no `population` and SHALL
return what that native query returns, or fail as it fails: rows inferred from its dimensions and metrics, and one row
when it has metrics and no dimensions. A select list reading no dataset SHALL be one row, under either conformance
(`lang/statements` › A SELECT without FROM is one row).

#### Scenario: Root-less metrics and a literal
- **WHEN** `SELECT AGG(emp.emp_count) AS n, count(dept.*) AS d` and `SELECT 1 AS one` run under `slayer`
- **THEN** the first returns the one row `(14, 4)`, and the second the one row `(1)`

#### Scenario: Root-less dimension and metric
- **WHEN** `SELECT emp.deptno, AGG(emp.emp_count) AS n GROUP BY 1 ORDER BY 1` runs under `slayer`
- **THEN** it returns `(10, 3)`, `(20, 5)`, `(30, 6)`
