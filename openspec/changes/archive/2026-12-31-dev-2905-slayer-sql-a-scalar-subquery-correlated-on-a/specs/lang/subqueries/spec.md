## MODIFIED Requirements

### Requirement: A correlated subquery is evaluated per outer row
A subquery whose `WHERE` holds, as top-level conjuncts, equalities `<inner expression> = <outer column>` — an outer
column being a column of a relation of an enclosing query's `FROM` — SHALL return, for each outer row, what it
returns over the inner rows satisfying those equalities with the outer row's values, SQL's `=` deciding: an outer
NULL matches no inner row. Where no inner row matches, an aggregated subquery SHALL return its select expression's
empty-input value (`0` for a count, NULL for a sum), and an unaggregated one NULL. `ORDER BY`, `LIMIT` and `OFFSET`
inside a correlated subquery SHALL apply per outer row.

In an aggregated statement, a subquery of any kind — scalar, `EXISTS`, `IN`, `NOT IN` or quantified — whose outer
columns are all grouping keys SHALL be accepted under every conformance in the select list, `HAVING` and `ORDER BY`,
alone or combined with aggregates: one value per group, read once per group, never adding, removing or splitting a
group. Whether an outer column is a grouping key SHALL be judged on the column as the statement wrote it, however the
`GROUP BY` names it (by name, qualified or not, or by ordinal). A subquery with an outer column that the query grain
does not determine SHALL be refused under every conformance, the refusal naming each such column as the statement
wrote it (`e.job`) and never a name the front end generated. In a grouping set that does not group an outer column,
that column SHALL read NULL, so the subquery reads no inner row.

#### Scenario: AGG in a correlated subquery
- **WHEN** upstream case `a14_agg_in_correlated_subquery` — `SELECT deptno, AGG(emp_count) AS emp_count FROM scott_model.emp AS e WHERE sal > (SELECT AGG(avg_sal) FROM scott_model.emp AS x WHERE x.deptno = e.deptno) GROUP BY deptno ORDER BY deptno` — runs under each conformance
- **THEN** it returns `(10, 1)`, `(20, 3)`, `(30, 2)`

#### Scenario: A count over no matching rows is zero
- **WHEN** `SELECT dname, (SELECT AGG(emp_count) FROM scott_model.emp e WHERE e.deptno = d.deptno) AS n FROM scott_model.dept d ORDER BY deptno` runs
- **THEN** it returns `(ACCOUNTING, 3)`, `(RESEARCH, 5)`, `(SALES, 6)`, `(OPERATIONS, 0)`

#### Scenario: A NULL outer key matches nothing
- **WHEN** `SELECT ename, (SELECT AGG(emp_count) FROM scott_model.emp x WHERE x.mgr = e.mgr) AS peers FROM scott_model.emp e WHERE empno = 7839` runs
- **THEN** it returns `(KING, 0)`

#### Scenario: A limit per outer row
- **WHEN** `SELECT dname, (SELECT ename FROM scott_model.emp e WHERE e.deptno = d.deptno ORDER BY sal DESC, ename LIMIT 1) AS top FROM scott_model.dept d ORDER BY deptno` runs
- **THEN** it returns `(ACCOUNTING, KING)`, `(RESEARCH, FORD)`, `(SALES, BLAKE)`, `(OPERATIONS, NULL)`

#### Scenario: A share over a subquery correlated on the grouping key
- **WHEN** `SELECT deptno, SUM(sal) / (SELECT SUM(sal) FROM scott_model.emp x WHERE x.deptno = e.deptno) AS share FROM scott_model.emp e GROUP BY deptno ORDER BY deptno` runs under each conformance, and again with `GROUP BY 1`, and with `e.deptno` in the select list and `GROUP BY e.deptno`
- **THEN** each returns `(10, 1.0)`, `(20, 1.0)`, `(30, 1.0)`

#### Scenario: A subquery correlated on the grouping key orders the groups
- **WHEN** `SELECT deptno, SUM(sal) AS s FROM scott_model.emp e GROUP BY deptno ORDER BY SUM(sal) / (SELECT COUNT(*) FROM scott_model.emp x WHERE x.deptno = e.deptno)` runs under each conformance
- **THEN** it returns departments 30, 20, 10 in that order: average salaries `1566.67`, `2175`, `2916.67`

#### Scenario: Each kind of correlated subquery as a select item
- **WHEN** `GROUP BY deptno` statements over `scott_model.emp e` select, beside `deptno`, the bare item `(SELECT SUM(sal) FROM scott_model.emp x WHERE x.deptno = e.deptno)`, the item `EXISTS (SELECT 1 FROM scott_model.emp x WHERE x.deptno = e.deptno AND x.job = 'PRESIDENT')`, and the item `'MANAGER' IN (SELECT job FROM scott_model.emp x WHERE x.deptno = e.deptno)`, each run under each conformance
- **THEN** they return `8750`, `10875`, `9400`; true, false, false; and true, true, true for departments 10, 20 and 30

#### Scenario: A correlated subquery matching no inner row in a group
- **WHEN** `SELECT deptno, SUM(sal) / (SELECT SUM(sal) FROM scott_model.emp x WHERE x.deptno = e.deptno AND x.job = 'PRESIDENT') AS r FROM scott_model.emp e GROUP BY deptno ORDER BY deptno` runs under each conformance
- **THEN** it returns `(10, 1.75)`, `(20, NULL)`, `(30, NULL)`

#### Scenario: An unaggregated correlated lookup beside an aggregate
- **WHEN** `SELECT deptno, LENGTH((SELECT dname FROM scott_model.dept d WHERE d.deptno = e.deptno)) * COUNT(*) AS x FROM scott_model.emp e GROUP BY deptno ORDER BY deptno` runs under each conformance
- **THEN** it returns `(10, 30)`, `(20, 40)`, `(30, 30)`

#### Scenario: A correlated lookup returning several rows per group fails
- **WHEN** `(SELECT sal FROM scott_model.emp x WHERE x.deptno = e.deptno)` is read beside `SUM(sal)` in the select list, in `HAVING` and in `ORDER BY` of a `GROUP BY deptno` statement over `scott_model.emp e`, under each conformance
- **THEN** each fails with the typed error that a scalar subquery returned more than one row

#### Scenario: A correlation on a column that is not a grouping key is refused by its written name
- **WHEN** a `GROUP BY deptno` statement over `scott_model.emp e` selects `SUM(sal) / (SELECT SUM(sal) FROM scott_model.emp x WHERE x.job = e.job)`; or the same with the correlation `x.deptno = e.deptno AND x.job = e.job`; or selects both `SUM(sal) / (SELECT SUM(sal) FROM scott_model.emp x WHERE x.deptno = e.deptno)` and `SUM(sal) / (SELECT SUM(sal) FROM scott_model.emp x WHERE x.job = e.job)`; each under each conformance
- **THEN** each is refused before any database is read, the refusal naming `e.job` and not `e.deptno`, and containing no `sql_rel_`, `sql_stage_` or `_<number>` name

#### Scenario: A correlated subquery in a grand total reads no inner row
- **WHEN** `GROUP BY ROLLUP(deptno)` statements over `scott_model.emp e`, ordered by `deptno` with NULL last, select `deptno`, `(SELECT SUM(sal) FROM scott_model.emp x WHERE x.deptno = e.deptno) AS t` and `COUNT(*) AS n`; select `deptno` and `SUM(sal) / (SELECT SUM(sal) FROM scott_model.emp x WHERE x.deptno = e.deptno) AS share`; and select `deptno` and `COUNT(*) AS n` with `HAVING SUM(sal) / (SELECT SUM(sal) FROM scott_model.emp x WHERE x.deptno = e.deptno) = 1`; each under each conformance
- **THEN** the first returns `(10, 8750, 3)`, `(20, 10875, 5)`, `(30, 9400, 6)`, `(NULL, NULL, 14)`; the second `(10, 1.0)`, `(20, 1.0)`, `(30, 1.0)`, `(NULL, NULL)`; and the third `(10, 3)`, `(20, 5)`, `(30, 6)` with no grand-total row
