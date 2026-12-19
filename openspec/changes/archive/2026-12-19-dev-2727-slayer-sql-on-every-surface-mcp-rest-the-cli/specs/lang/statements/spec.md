## MODIFIED Requirements

### Requirement: A form lowered by a later change is refused by name
A statement holding an aggregate whose argument holds an aggregate or `AGG` call, save under `native_names`
(`lang/extensions`), SHALL fail, under every conformance, with one typed error naming the construct as written and
stating that SLayer SQL does not support it yet. Under `ossie` a statement with no `FROM` that reads a dataset SHALL
fail the same way; under `slayer` it is a root-less query (`lang/extensions`). The refusal SHALL be raised before any
database is read.

#### Scenario: A join
- **WHEN** `SELECT d.dname, AGG(e.sum_sal) FROM scott_model.emp e JOIN scott_model.dept d ON e.deptno = d.deptno GROUP BY d.dname` runs
- **THEN** it is not refused, and returns `(ACCOUNTING, 8750.00)`, `(RESEARCH, 10875.00)`, `(SALES, 9400.00)` as a multiset

#### Scenario: Grouping sets, set operators, subqueries and nested aggregates
- **WHEN** statements hold `GROUP BY ROLLUP (deptno)`, `UNION ALL`, `WHERE sal > (SELECT AGG(avg_sal) FROM scott_model.emp)` and `AVG(AGG(sum_sal))`
- **THEN** only the last fails, with the typed error naming its construct; the others run (`lang/grouping-sets`, `lang/set-operations`, `lang/subqueries`)

#### Scenario: No FROM
- **WHEN** `SELECT AGG(emp.emp_count) AS n` and `SELECT 1 AS n` run under `ossie`, and under `slayer`
- **THEN** under `ossie` the first fails with the typed error naming the missing `FROM`, and under `slayer` it returns `n = 14`; the second returns the one row `(1)` under both

### Requirement: Positional placeholders stand where literals do
SLayer SQL SHALL read `$N` (N an integer from 1 to 65535) and `?` as positional placeholders wherever it reads a literal: an
operand, a function argument, an element of an `IN` list, a bound of `BETWEEN`, and `LIMIT`, `OFFSET` and `FETCH`
counts. `?` placeholders are numbered by their order in the text; a statement mixing `$N` and `?` SHALL fail with the
typed syntax error, as SHALL one holding a `$N` outside that range or more than 65535 `?`. A placeholder SHALL NOT be read inside a string literal, a quoted identifier or a comment, nor in a
trailing `WITH (…)`, item metadata or `WITH EXTEND`, where it SHALL fail with the typed syntax error. A statement SHALL
run with one value per placeholder number, each value taking part as a literal of its type does, under every
conformance; a statement run with a value missing SHALL fail with a typed error naming the placeholder, before any
database is read. `{name}` placeholders (`lang/conformance`) are unchanged and MAY stand in the same statement.

#### Scenario: A bound statement
- **WHEN** `SELECT ename FROM scott_model.emp WHERE deptno = $1 AND sal > $2 ORDER BY ename LIMIT $3` runs with the values `10`, `2000`, `1`, under `slayer` and under `ossie`
- **THEN** each returns `CLARK`

#### Scenario: Question marks
- **WHEN** `SELECT ename FROM scott_model.emp WHERE deptno IN (?, ?) AND job = upper(?) ORDER BY ename` runs with `10`, `20`, `'clerk'`
- **THEN** it returns `ADAMS`, `MILLER`, `SMITH`

#### Scenario: A value is a literal, whatever it holds
- **WHEN** `SELECT ename FROM scott_model.emp WHERE job = $1` runs with the text `CLERK' OR '1'='1`
- **THEN** it returns no row

#### Scenario: Placeholders where none is read
- **WHEN** `SELECT '$1' AS a FROM scott_model.emp LIMIT 1`, `SELECT deptno FROM scott_model.emp WITH (time_zone = $1)` and `SELECT ename FROM scott_model.emp WHERE deptno = $1 AND sal > ?` are read
- **THEN** the first has no placeholder and returns the text `$1`; the other two fail with the typed syntax error

#### Scenario: A missing value
- **WHEN** `SELECT ename FROM scott_model.emp WHERE deptno = $2` runs with one value
- **THEN** it fails with the typed error naming `$2`, and no database is read

#### Scenario: A placeholder number out of range
- **WHEN** `SELECT ename FROM scott_model.emp WHERE deptno = $65536` and `SELECT ename FROM scott_model.emp WHERE deptno = $0` are read
- **THEN** each fails with the typed syntax error

### Requirement: Postgres and BI spellings are read
SLayer SQL SHALL read `timestamp with time zone '<text>'` and `timestamptz '<text>'` as the zoned timestamp literal
`CAST('<text>' AS timestamptz)` is, and `timestamp without time zone '<text>'` as `timestamp '<text>'` is. It SHALL
read `TIMESTAMP_TRUNC(<expr>, <unit>)`, `<unit>` a bare granularity name in any letter case, as
`date_trunc('<unit>', <expr>)` is read. It SHALL read `TO_DATE` and `TO_TIMESTAMP` of a string literal with an ISO
format as `queries/date-functions` gives, the date parts `dow` and `epoch` as `queries/date-functions` gives, and a
number times an interval added to or subtracted from a temporal value as `queries/date-functions` gives. A quoted
identifier SHALL be read as a name whatever characters it holds (spaces, `:`, `(`, `)`, `$`, `*`), as the alias of a
select item, a derived table or a CTE and as a reference to one, and SHALL never be read as an expression. Each SHALL
be accepted under `ossie` only where `lang/conformance` accepts the form it is read as.

#### Scenario: A zoned literal
- **WHEN** `SELECT COUNT(*) AS n FROM scott_model.emp WHERE hiredate >= timestamp with time zone '1981-06-01 00:00:00Z'` runs
- **THEN** it returns the count of employees hired on or after 1 June 1981

#### Scenario: TIMESTAMP_TRUNC
- **WHEN** `SELECT CAST(TIMESTAMP_TRUNC(hiredate, MONTH) AS DATE) AS m, COUNT(*) AS n FROM scott_model.emp GROUP BY 1` and the same statement with `date_trunc('month', hiredate)` run
- **THEN** both return the same rows

#### Scenario: Superset's time range
- **WHEN** `SELECT DATE_TRUNC('MONTH', hiredate) AS hiredate, SUM(sal) AS "SUM(sal)" FROM scott_model.emp WHERE hiredate >= TO_DATE('1981-01-01', 'YYYY-MM-DD') AND hiredate < TO_DATE('1982-01-01', 'YYYY-MM-DD') GROUP BY DATE_TRUNC('MONTH', hiredate) ORDER BY "SUM(sal)" DESC` runs
- **THEN** it returns the 1981 months with their salary sums under the columns `hiredate` and `SUM(sal)`, largest first

#### Scenario: Tableau's names
- **WHEN** `SELECT CAST("emp"."job" AS TEXT) AS "job", SUM("emp"."sal") AS "sum:sal:ok" FROM "scott_model"."emp" "emp" GROUP BY 1` and `SELECT "Custom SQL Query"."job" AS "TEMP(Domain)" FROM (SELECT job FROM scott_model.emp) "Custom SQL Query" GROUP BY 1` run
- **THEN** the first returns one row per job under the columns `job` and `sum:sal:ok`, and the second one row per job under `TEMP(Domain)`

#### Scenario: Tableau's week arithmetic
- **WHEN** `SELECT CAST((DATE_TRUNC('day', CAST(hiredate AS DATE)) + (-EXTRACT(DOW FROM hiredate) * INTERVAL '1 DAY')) AS DATE) AS wk, COUNT(*) AS n FROM scott_model.emp GROUP BY 1` runs
- **THEN** each `wk` is the Sunday on or before the hire dates it counts
