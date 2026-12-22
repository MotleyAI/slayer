## ADDED Requirements

### Requirement: PER aggregates in two steps
`<aggregate>( <expr> PER ( <key>, … ) )` SHALL group every aggregate of `<expr>` — an aggregate, an `AGG` call or a
bare measure, outside any nested aggregate's own argument — by the enclosing grain plus the keys, and the outer
aggregate SHALL aggregate those values back to the enclosing grain. The enclosing grain SHALL be the nearest enclosing
aggregation's grain, else the statement's grouping keys (`queries/partitioned-aggregates`, its relative `plus` and `except` partitions); so a
nested `PER` adds its keys to the enclosing `PER`'s, and under grouping sets each set's own keys are the grain. An
`AGG(m)` or bare measure SHALL have every aggregate of `m`'s definition so grouped; an aggregate that declares its own
`partition_by=` SHALL keep it. A window inside `<expr>` SHALL run over the cells at the `PER`'s grain. `<expr>` SHALL
be any expression over aggregates and columns. Each key SHALL bind as a `GROUP BY` key does (`lang/relations` › Names
in an expression resolve by one order), and a key already in the enclosing grain SHALL change nothing. Refused with a
typed error naming `PER`, before any database is read: a `<expr>` that holds no aggregate, and `PER` anywhere but as
the end of an aggregate call's argument. Under `ossie`, `PER` SHALL be refused as an extension.

#### Scenario: One level
- **WHEN** `SELECT deptno, AVG(SUM(sal) PER (job)) AS a FROM scott_model.emp GROUP BY deptno ORDER BY deptno` runs
- **THEN** it returns `(10, 2916.67)`, `(20, 3625)`, `(30, 3133.33)`, rounded to two places

#### Scenario: Without GROUP BY
- **WHEN** `SELECT MAX(SUM(sal) PER (job)) AS m FROM scott_model.emp` runs
- **THEN** it returns the one row `8275`

#### Scenario: Nested PER
- **WHEN** `SELECT AVG(MAX(SUM(sal) PER (job)) PER (deptno)) AS a FROM scott_model.emp` runs
- **THEN** it returns the one row `5533.33`, rounded to two places

#### Scenario: An expression over measures
- **WHEN** `SELECT AVG(AGG(sum_sal) - AGG(emp_count) PER (deptno)) AS a FROM scott_model.emp` runs
- **THEN** it returns the one row `9670.33`, rounded to two places

#### Scenario: Per grouping set
- **WHEN** `SELECT deptno, AVG(SUM(sal) PER (job)) AS a FROM scott_model.emp GROUP BY ROLLUP (deptno) ORDER BY deptno NULLS LAST` runs
- **THEN** it returns `(10, 2916.67)`, `(20, 3625)`, `(30, 3133.33)` and `(NULL, 5805)`, rounded to two places

#### Scenario: A key already grouped
- **WHEN** `SELECT deptno, SUM(SUM(sal) PER (deptno)) AS s FROM scott_model.emp GROUP BY deptno ORDER BY deptno` runs
- **THEN** it returns `(10, 8750)`, `(20, 10875)`, `(30, 9400)`

#### Scenario: Misplaced PER
- **WHEN** `SELECT AVG(sal PER (job)) FROM scott_model.emp` and `SELECT deptno, AGG(sum_sal) PER (job) FROM scott_model.emp GROUP BY deptno` run
- **THEN** each fails with the typed error naming `PER`, before any database is read

### Requirement: WITH FILL fills a PER key
A `PER` key written `<key> WITH FILL [FROM ( <query> )]` SHALL give the inner aggregates a cell for every value of
the key in the fill set, combined with each value of the other `PER` keys and the enclosing grain, a cell with no rows
taking the aggregate's empty value; a fill SHALL change the `PER`'s values and never the statement's rows. The fill
set SHALL be the distinct non-NULL values of the one column `<query>` returns, after its own `WHERE`, `ORDER BY` and
row limit; without `FROM`, a time-spine bucket (`date_trunc('<unit>', time_spine.timestamp)`) SHALL fill from the
spine within the statement's bounds on `time_spine.timestamp`, and a field reference, or a time bucket of one, from that
field's own values. Refused with a typed error before any database is read: `WITH FILL`
without `FROM` on any other key, a `<query>` returning more than one column (`SubqueryShapeError`), and a correlated
`<query>`. A `<query>` returning no rows SHALL fill nothing. Under `ossie`, `WITH FILL` SHALL be refused as an
extension.

#### Scenario: From a subquery
- **WHEN** `SELECT AVG(COALESCE(AGG(emp_count), 0) PER (deptno WITH FILL FROM (SELECT deptno FROM scott_model.dept))) AS a FROM scott_model.emp` runs
- **THEN** it returns the one row `3.5`: department 40 counts as 0, where the same statement without `WITH FILL` returns `4.67`

#### Scenario: From a field's own values
- **WHEN** `SELECT AVG(COALESCE(AGG(emp_count), 0) PER (dept.deptno WITH FILL)) AS a FROM scott_model.emp` runs
- **THEN** it returns the one row `3.5`

#### Scenario: The fill set is distinct and non-NULL
- **WHEN** the subquery scenario's fill query is `SELECT deptno FROM scott_model.dept UNION ALL SELECT deptno FROM scott_model.dept UNION ALL SELECT NULL`, and then `SELECT deptno FROM scott_model.dept WHERE deptno > 100`
- **THEN** the first returns `3.5` and the second `4.67`

#### Scenario: Refused fills
- **WHEN** `PER (sal * 2 WITH FILL)`, `PER (deptno WITH FILL FROM (SELECT deptno, dname FROM scott_model.dept))` and a fill query reading a column of the enclosing statement run
- **THEN** each fails with the typed error naming the fill, before any database is read

### Requirement: PARTITION BY EXCLUDING partitions by the enclosing grain less its keys
A window over aggregates written `OVER (PARTITION BY EXCLUDING <key>, … …)` SHALL partition by every member of the
enclosing grain except the listed keys (`queries/partitioned-aggregates`, its relative `plus` and `except` partitions); `EXCLUDING` SHALL
apply to the whole list, and a listed key outside the grain SHALL change nothing but still bind. A row-level window
written with `EXCLUDING` SHALL fail with the typed error naming it, before any database is read. Under `ossie`,
`EXCLUDING` SHALL be refused as an extension.

#### Scenario: A department total on each job row
- **WHEN** `SELECT deptno, job, AGG(sum_sal) AS s, SUM(AGG(sum_sal)) OVER (PARTITION BY EXCLUDING job) AS t FROM scott_model.emp GROUP BY deptno, job` runs
- **THEN** each row's `t` is its department's payroll: `8750` on department 10's rows, `10875` on 20's, `9400` on 30's

#### Scenario: A row-level window
- **WHEN** `SELECT ename, SUM(sal) OVER (PARTITION BY EXCLUDING job) AS t FROM scott_model.emp` runs
- **THEN** it fails with the typed error naming `EXCLUDING`, before any database is read

### Requirement: QUALIFY filters after windows
A `SELECT` SHALL take `QUALIFY <condition>` after `HAVING`. It SHALL be applied in SQL's clause order: after `WHERE`,
grouping, `HAVING` and every window of the `SELECT`, before `DISTINCT`, `ORDER BY` and the row limit. Its condition
SHALL read what `HAVING` reads in an aggregated `SELECT` and what the select list reads otherwise, windows included,
and a select alias where no column has that name, as `HAVING` does; it SHALL take no ordinal. A `QUALIFY` holding no
window SHALL be a filter at that point. Under `ossie`, `QUALIFY` SHALL be refused as an extension.

#### Scenario: Over a row-level window
- **WHEN** `SELECT ename FROM scott_model.emp WHERE deptno = 10 QUALIFY RANK() OVER (ORDER BY sal DESC) <= 2 ORDER BY ename` runs
- **THEN** it returns `CLARK`, `KING`

#### Scenario: Over a window of aggregates
- **WHEN** `SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno QUALIFY RANK() OVER (ORDER BY AGG(sum_sal) DESC) = 1` runs
- **THEN** it returns `(20, 10875)`

#### Scenario: After HAVING
- **WHEN** `SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno HAVING AGG(sum_sal) < 10000 QUALIFY RANK() OVER (ORDER BY AGG(sum_sal) DESC) = 1` runs
- **THEN** it returns `(30, 9400)`

#### Scenario: A select alias
- **WHEN** `SELECT ename, RANK() OVER (ORDER BY sal DESC) AS r FROM scott_model.emp QUALIFY r <= 2 ORDER BY ename` runs
- **THEN** it returns `FORD`, `KING`, `SCOTT`

#### Scenario: Before DISTINCT and LIMIT
- **WHEN** `SELECT DISTINCT deptno FROM scott_model.emp QUALIFY ROW_NUMBER() OVER (PARTITION BY deptno ORDER BY sal DESC, ename) = 1 ORDER BY deptno LIMIT 2` runs
- **THEN** it returns `10`, `20`
