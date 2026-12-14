## MODIFIED Requirements

### Requirement: Ordering, limit and offset follow SQL, with NULL as the largest value
`ORDER BY` SHALL order the returned rows by its keys, each a select alias, an ordinal, or any expression the
statement could select, whether selected or not; `ASC` SHALL be the default. A name that two select items computing
different expressions both carry as their output name — an alias, or the name an unaliased column reference takes —
SHALL fail as ambiguous. An item with neither `NULLS
FIRST`, `NULLS LAST` nor `NULLS DEFAULT` SHALL place NULLs as the largest value — last for `ASC`, first for `DESC` — on
every database; `NULLS DEFAULT` SHALL place them as a native order entry with no `nulls` does (`lang/extensions`).
`LIMIT n` SHALL keep the first `n` rows after ordering, `LIMIT ALL` every row, and `OFFSET m` SHALL skip the first
`m`.

#### Scenario: Ordering by an expression that is not selected
- **WHEN** `SELECT ename FROM scott_model.emp ORDER BY sal DESC, ename LIMIT 3` and `SELECT deptno FROM scott_model.emp GROUP BY deptno ORDER BY AGG(sum_sal) DESC` run
- **THEN** the first returns `KING`, `FORD`, `SCOTT` and the second `20`, `30`, `10`, each with its one column

#### Scenario: A name two select items carry
- **WHEN** `SELECT deptno, sal AS deptno FROM scott_model.emp ORDER BY deptno` and the same with `ORDER BY 2` are read
- **THEN** the first fails as ambiguous, naming `deptno`, before any database is read; the second orders by `sal`

#### Scenario: Default and explicit NULL placement
- **WHEN** `SELECT deptno, AGG(sum_comm) AS c FROM scott_model.emp GROUP BY deptno ORDER BY c, deptno`, the same with `ORDER BY c DESC, deptno`, the same with `ORDER BY c DESC NULLS LAST, deptno`, and the same with `ORDER BY c DESC NULLS DEFAULT, deptno` run on SQLite and on DuckDB
- **THEN** on both the first returns department `30` then `10`, `20`; the second `10`, `20` then `30`; the third and the fourth `30` then `10`, `20`

#### Scenario: LIMIT and OFFSET
- **WHEN** `SELECT job, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY job ORDER BY s DESC LIMIT 2 OFFSET 1` runs
- **THEN** it returns `(ANALYST, 6000.00)`, `(SALESMAN, 5600.00)`
