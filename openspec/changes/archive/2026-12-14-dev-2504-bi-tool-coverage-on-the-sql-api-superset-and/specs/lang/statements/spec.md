## MODIFIED Requirements

### Requirement: Postgres and BI spellings are read
SLayer SQL SHALL read `timestamp with time zone '<text>'` and `timestamptz '<text>'` as the zoned timestamp literal
`CAST('<text>' AS timestamptz)` is, and `timestamp without time zone '<text>'` as `timestamp '<text>'` is. It SHALL
read `TIMESTAMP_TRUNC(<expr>, <unit>)`, `<unit>` a bare granularity name in any letter case, as
`date_trunc('<unit>', <expr>)` is read. It SHALL read `TO_DATE` and `TO_TIMESTAMP` of a string literal with an ISO
format as `queries/date-functions` gives, the date parts `dow` and `epoch` as `queries/date-functions` gives, and a
number times an interval added to or subtracted from a temporal value as `queries/date-functions` gives. A quoted
identifier SHALL be read as a name whatever characters it holds (spaces, `:`, `(`, `)`, `$`, `*`), as the alias of a
select item, a derived table or a CTE and as a reference to one, and SHALL never be read as an expression. Each SHALL
be accepted under `ossie-l2` only where `lang/conformance` accepts the form it is read as.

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
