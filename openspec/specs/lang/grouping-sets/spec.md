# lang/grouping-sets Specification

## Purpose
Grouping sets in SLayer SQL: `GROUPING SETS`, `ROLLUP`, `CUBE` and `GROUPING()`, with each measure evaluated once per
grouping set over its own rows, as Ossie Layer 2 §7.4 and the SQL standard define them.

## Requirements

### Requirement: A grouping-set statement returns the union of its grouped branches
A `GROUP BY` holding `GROUPING SETS (…)`, `ROLLUP (…)` or `CUBE (…)` SHALL return, under every conformance, the
rows standard SQL returns: the `UNION ALL`, over each grouping set the clause expands to, of the statement grouped by
that set, every grouping key outside the set reading NULL in that set's rows. Expansion SHALL follow the SQL
standard: `ROLLUP (a, b)` gives `(a, b)`, `(a)`, `()`; `CUBE (a, b)` gives every subset; a parenthesised composite
element `(a, b)` counts as one element; `()` is the empty set; and a list mixing plain keys and these constructs gives
the cross product of their sets. Every `AGG` and every aggregate SHALL be evaluated per grouping set over the rows of
that set's group, never combined from finer sets. `HAVING` SHALL apply to each set's rows; the statement's
`ORDER BY`, `LIMIT` and `OFFSET` SHALL apply to the whole result. Every output column SHALL keep one name and one type
across the sets.

#### Scenario: ROLLUP is not an average of averages
- **WHEN** `SELECT deptno, AGG(emp_count) AS emp_count, AGG(avg_sal) AS avg_sal FROM scott_model.emp GROUP BY ROLLUP (deptno) ORDER BY deptno NULLS LAST` runs under each conformance
- **THEN** it returns `(10, 3, 2916.67)`, `(20, 5, 2175.00)`, `(30, 6, 1566.67)`, `(NULL, 14, 2073.21)` to two places

#### Scenario: A plain key beside ROLLUP
- **WHEN** `SELECT deptno, job, AGG(emp_count) AS n FROM scott_model.emp GROUP BY deptno, ROLLUP (job) ORDER BY deptno, job NULLS LAST` runs
- **THEN** it returns 12 rows: one per department and job, then each department's total with `job` NULL — `(10, NULL, 3)`, `(20, NULL, 5)`, `(30, NULL, 6)`

#### Scenario: The empty set and an empty input
- **WHEN** `SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp WHERE deptno = 40 GROUP BY GROUPING SETS ((deptno), ())` runs
- **THEN** it returns the one row `(NULL, 0)`: the empty set's grand total over no rows

#### Scenario: A measure in a grouping set
- **WHEN** `SELECT deptno FROM scott_model.emp GROUP BY ROLLUP (deptno, sum_sal)` runs
- **THEN** it fails with the typed error naming `GROUP BY` and `sum_sal`

### Requirement: GROUPING tells a set's NULL from a stored NULL
`GROUPING(c1, …, cn)`, each argument a grouping key of the statement, SHALL be accepted wherever an aggregate is,
under every conformance, and SHALL return in each row the integer whose bit `n - i` (the leftmost argument the most
significant bit) is 1 when `ci` is not in that row's grouping set and 0 when it is.

#### Scenario: One key
- **WHEN** `SELECT deptno, GROUPING(deptno) AS g, AGG(emp_count) AS n FROM scott_model.emp GROUP BY GROUPING SETS ((deptno), ()) ORDER BY deptno NULLS LAST` runs
- **THEN** it returns `(10, 0, 3)`, `(20, 0, 5)`, `(30, 0, 6)`, `(NULL, 1, 14)`

#### Scenario: Two keys
- **WHEN** `SELECT deptno, job, GROUPING(deptno, job) AS g FROM scott_model.emp GROUP BY deptno, ROLLUP (job)` runs
- **THEN** `g` is `0` in every row with a job and `1` in each department total

#### Scenario: Not a grouping key
- **WHEN** `SELECT GROUPING(sal) FROM scott_model.emp GROUP BY ROLLUP (deptno)` runs
- **THEN** it fails with a typed error naming `GROUPING(sal)`
