## ADDED Requirements

### Requirement: An aggregate over aggregates reads as the native nested aggregation
Under `slayer`, an aggregate whose argument holds an aggregate, an `AGG` call or a bare measure column SHALL be
accepted wherever an aggregate is — the select list, `HAVING`, `ORDER BY`, `QUALIFY`, a window's arguments, and the
operand of `METRIC(…)` in a subquery — and SHALL mean what the native nested aggregation over the same tree means
(`queries/semantics`): `AVG(SUM(sal))` the native `avg(sum(emp.sal))`, `AVG(AGG(sum_sal))` the native aggregate over
`sum_sal`'s definition, `SUM(sum_sal)` the native `sum(emp.sum_sal)`, with the native query's rows and warnings.
Without `PER` (`lang/extensions`) each inner aggregate SHALL keep its native default grain. Under grouping sets it
SHALL be read per set. An aggregate over a measure carried through a subquery or CTE SHALL read that measure's
definition over the subquery's rows (`lang/measures` › A measure passes through a subquery unevaluated). In
`GROUP BY` it SHALL be refused as any aggregate is. Under `ossie` it SHALL be refused as `lang/conformance` › ossie
accepts Layer 2 queries only requires.

#### Scenario: Without PER
- **WHEN** `SELECT deptno, AVG(SUM(sal)) AS a FROM scott_model.emp GROUP BY deptno ORDER BY deptno` runs under `slayer`
- **THEN** it returns the rows and warnings of the native query with population `emp`, dimension `emp.deptno` and metric `avg(sum(emp.sal))`: `(10, 8750)`, `(20, 10875)`, `(30, 9400)`

#### Scenario: Over AGG and over a bare measure
- **WHEN** `SELECT AVG(AGG(sum_sal) PER (deptno)) AS a FROM scott_model.emp` and `SELECT AVG(sum_sal PER (deptno)) AS a FROM scott_model.emp` run under `slayer`
- **THEN** each returns the one row `9675`

#### Scenario: In HAVING, ORDER BY and a window
- **WHEN** `SELECT deptno FROM scott_model.emp GROUP BY deptno HAVING MAX(SUM(sal) PER (job)) > 5000 ORDER BY MAX(SUM(sal) PER (job)) DESC` runs under `slayer`
- **THEN** it returns `20`, `30`

#### Scenario: A metric defined over an aggregate of aggregates
- **WHEN** `WITH v AS (SELECT deptno, METRIC(AVG(SUM(sal) PER (job))) AS avg_job_pay FROM scott_model.emp) SELECT deptno, AGG(avg_job_pay) AS a FROM v GROUP BY deptno ORDER BY deptno` runs under `slayer`
- **THEN** it returns `(10, 2916.67)`, `(20, 3625)`, `(30, 3133.33)`, rounded to two places

#### Scenario: Over a measure carried through a CTE
- **WHEN** `WITH s AS (SELECT deptno, job, sum_sal AS payroll FROM scott_model.emp WHERE job <> 'PRESIDENT') SELECT MAX(AGG(payroll) PER (deptno)) AS m FROM s` runs under `slayer`
- **THEN** it returns the one row `10875`

#### Scenario: Every dataset-metric parity case
- **WHEN** each case of the dataset-metric name-parity suite (a dataset metric as an aggregation source, a filter, an order key and an aggregation parameter) runs as the SLayer SQL statement `to_slayer_sql` prints for it, grouping ordinals over such items included
- **THEN** each returns the rows of its native query

#### Scenario: In GROUP BY
- **WHEN** `SELECT 1 AS x FROM scott_model.emp GROUP BY AVG(SUM(sal))` runs
- **THEN** it fails with the typed error naming `GROUP BY`
