## MODIFIED Requirements

### Requirement: A data statement returns what execute_slayer_sql returns
A data statement run over a wire protocol SHALL return the rows, in the order, under the column names that
`execute_slayer_sql` returns for the same text, bound values, datasource scope and conformance
(`lang/entry-point`, `facade/conformance`), each value encoded as `results/value-encoding` defines. The caller's
storage view and session policy SHALL apply as they do to that call. Every statement form of `lang/statements` SHALL be
accepted: joins of every type, subqueries, CTEs, set operators, grouping sets, `SELECT DISTINCT`, `NULLS FIRST` /
`NULLS LAST`, `LIMIT ALL`. No clause SHALL be ignored.

#### Scenario: Forms the old translator refused or dropped
- **WHEN** a Postgres-wire client runs, one by one, a statement with two `JOIN`s, one with an `INNER JOIN`, `SELECT DISTINCT job FROM scott_model.emp`, `SELECT ename FROM scott_model.emp ORDER BY comm NULLS FIRST LIMIT 3`, `SELECT ename FROM scott_model.emp LIMIT ALL`, and `WITH emp AS (SELECT 1 AS n) SELECT n FROM emp`
- **THEN** each returns the rows `execute_slayer_sql` returns for it; the last returns the one row `(1)`, not rows of the dataset `emp`

#### Scenario: Upstream's Layer 2 cases over the wire
- **WHEN** every case of upstream's `compliance/query` runs through the Postgres wire on DuckDB, under `slayer` and under `ossie`
- **THEN** each has the state the gate declares for it through `execute_slayer_sql`: a result case returns its expected rows, an error case is refused

#### Scenario: Unaliased result names
- **WHEN** a client runs `SELECT job, COUNT(*) FROM scott_model.emp GROUP BY job`
- **THEN** the columns are named `job` and `COUNT(*)`, as `lang/result-names` gives them

#### Scenario: BI shapes
- **WHEN** a client runs Metabase's three-part quoted form `SELECT "scott_model"."emp"."job" AS "job", COUNT(*) AS "count" FROM "scott_model"."emp" GROUP BY "scott_model"."emp"."job"`, its nested form `SELECT "source"."job" AS "job", COUNT(*) AS "count" FROM (SELECT "emp"."job" AS "job" FROM "scott_model"."emp") AS "source" GROUP BY "source"."job"`, and its Sunday-week bucket `CAST((CAST(DATE_TRUNC('week', ("emp"."hiredate" + INTERVAL '1 day')) AS DATE) + INTERVAL '-1 day') AS DATE)` as a grouped select item
- **THEN** each returns its rows; the week bucket of a hire date is the Sunday on or before it

#### Scenario: A session policy restricts a wire statement
- **WHEN** the connection's engine carries a session policy limiting `emp` to `deptno = 10`, and a client runs `SELECT AGG(emp_count) AS n FROM scott_model.emp`
- **THEN** it returns `n = 3`

### Requirement: Errors carry a SQLSTATE by error type
A wire protocol SHALL report a failed data statement by the type of its error, not by its message. On the Postgres
wire: a syntax error `42601`; an unknown relation `42P01`; an ambiguous relation `42P09`; an unknown column `42703`;
an ambiguous column `42702`; a set-operation column mismatch `42804`; a scalar subquery returning more than one row
`21000`; an invalid setting or conformance value `22023`; a form SLayer SQL does not support yet `0A000`; a measure
used with no meaning, a statement refused under `ossie`, and every other refusal of SLayer SQL or the engine
`42000`; a database's own error, the database's SQLSTATE where it gives one. The message SHALL be the error's message,
with its position for a syntax error. Flight SQL SHALL report the same failures as `INVALID_ARGUMENT` with the same
message, and a database's own error as it does today. The same mapping SHALL apply to a simple query, `Parse`,
`Describe` and `Execute`.

#### Scenario: Typed refusals
- **WHEN** a Postgres-wire client runs `SELECT FROM`, `SELECT x FROM scott_model.nope`, `SELECT nope FROM scott_model.emp`, `SELECT AGG(sal) FROM scott_model.emp`, and `SELECT ename, (SELECT dname FROM scott_model.dept) FROM scott_model.emp`
- **THEN** they fail with `42601`, `42P01`, `42703`, `42000` and `21000`

#### Scenario: Describe reports the same error
- **WHEN** a client parses and describes `SELECT nope FROM scott_model.emp`
- **THEN** the error is `42703`, not an empty description
