# facade/statements Specification

## Purpose
How the BI wire protocols (Postgres wire, Arrow Flight SQL) treat a statement they receive: which statements they
answer themselves, how a data statement runs as SLayer SQL, how its columns are typed, and how its errors are reported.

## Requirements

### Requirement: A wire protocol routes a statement and never converts one
A wire protocol SHALL answer these statements itself, in this order of precedence: a transaction opening; a
connection probe (`SELECT 1`, `version()`, `current_schema()`, `pg_backend_pid()`, `SHOW …` and the like, each also
when its function is qualified with `pg_catalog`); a write or DDL statement, `SELECT … INTO` and a temporary table's
`CREATE` and `DROP` included, refused as read-only with `25006`; a no-op (`BEGIN`, `COMMIT`, `ROLLBACK`, `SET`,
`RESET`, `USE`); and a query that reads only `pg_catalog` or `information_schema` relations. Every other statement is
a data statement. A data statement SHALL be handed to SLayer SQL as the text the client sent, unchanged, and SHALL be
read and converted only there. A string holding several statements SHALL be split at its statement boundaries, each
data statement keeping its exact text. Text SLayer SQL extends beyond Postgres SQL (`AGG`, `METRIC`, `WITH EXTEND`, a
trailing `WITH (…)`, `{name}` placeholders) SHALL reach it as a data statement. A probe SHALL answer as Postgres 14
does: `version()` with the facade's version string, `pg_backend_pid()` with an integer fixed for the connection, and
`server_version_num` with `140000` in `SHOW`, `current_setting` and `pg_settings`. A statement holding only
whitespace and comments SHALL get an empty-query response in the simple and in the extended protocol.

#### Scenario: A data statement runs as SLayer SQL
- **WHEN** a Postgres-wire client and a Flight SQL client each run `SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno ORDER BY deptno`
- **THEN** each returns `(10, 8750.00)`, `(20, 10875.00)`, `(30, 9400.00)` under the column names `deptno`, `s`

#### Scenario: A SLayer SQL extension reaches the converter
- **WHEN** a Postgres-wire client runs `SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno WITH (time_zone = 'UTC')`
- **THEN** it returns the three department rows

#### Scenario: Several statements in one string
- **WHEN** a Postgres-wire client sends `BEGIN; SELECT ename FROM scott_model.emp WHERE ename = 'A;B' -- c;` in one simple query
- **THEN** the transaction opens and the `SELECT` runs once, its string literal and comment intact

#### Scenario: Probes, no-ops and writes
- **WHEN** a client sends `SELECT 1`, `SET client_encoding = 'UTF8'`, and `DELETE FROM scott_model.emp`
- **THEN** the first two are answered as before this change, and the third is refused as read-only

#### Scenario: Qualified and driver probes
- **WHEN** a client runs `select pg_catalog.version()`, `SELECT pg_backend_pid()` twice, `SHOW server_version_num` and `SELECT current_setting('server_version_num')`
- **THEN** the first returns the string `version()` returns, the two `pg_backend_pid()` answers are the same integer, and the last two return `140000`

#### Scenario: Temporary tables are writes
- **WHEN** a client runs `SELECT * INTO TEMPORARY TABLE "#t" FROM (SELECT 1 AS col) AS c LIMIT 1`, `CREATE LOCAL TEMPORARY TABLE "#t" ("COL" INTEGER) ON COMMIT PRESERVE ROWS` and `DROP TABLE "#t"`
- **THEN** each is refused with `25006`

#### Scenario: An empty statement in the extended protocol
- **WHEN** a client parses, binds and executes the empty statement and one holding only `/* c */`
- **THEN** each gets an empty-query response and no error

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

### Requirement: A statement's columns are typed without running it
A wire protocol SHALL report a data statement's result columns, with their names and wire types, from the statement's
typed output columns (`lang/discovery`), reading no database and running no part of the statement: the Postgres
`Describe` of a statement or portal, and the schema Flight SQL returns from `GetFlightInfo` and
`CreatePreparedStatement`. The types reported SHALL be the types of the values the statement then returns. A
`CAST(<expr> AS <type>)` select item SHALL be reported with the cast's type. A measure column SHALL be reported with
its base type on the Postgres wire, and with the measure marker of `facade/discovery` in Flight field metadata.

#### Scenario: Describe reads no database
- **WHEN** a Postgres-wire client describes `SELECT deptno, AGG(sum_sal) AS s, hiredate FROM scott_model.emp GROUP BY deptno, hiredate`, with every database call made to fail
- **THEN** the row description names `deptno`, `s`, `hiredate` with an integer, a numeric and a date type, and no database call is made

#### Scenario: A scalar subquery is not evaluated by Describe
- **WHEN** a client describes `SELECT ename, (SELECT dname FROM scott_model.dept) AS d FROM scott_model.emp`
- **THEN** the row description is returned; the cardinality error of `lang/subqueries` is raised only when the statement is executed

#### Scenario: Every statement form is typed
- **WHEN** a client describes a join, a set operation, a `GROUP BY ROLLUP`, a window function, an arithmetic expression over aggregates and a CTE-staged statement
- **THEN** each column has a type, equal to the type of the values returned when the statement runs

#### Scenario: A zero-row projection
- **WHEN** a client runs `SELECT * FROM scott_model.emp LIMIT 0`, `SELECT * FROM scott_model.emp WHERE 1=0` and `SELECT sum_sal FROM scott_model.emp LIMIT 0` under `slayer`
- **THEN** the first two return no rows under the eight field columns of `emp` followed by its measure columns, each typed as listed, and the third no rows under one numeric column `sum_sal`

### Requirement: Earlier schema names keep resolving
A data statement naming a relation by a schema a wire protocol advertised before this change — `public` or a
datasource's `postgres_schema` — SHALL resolve to the dataset it resolved to before, when no model of that name
exists, on the Postgres wire and on Flight SQL alike. A datasource's own name SHALL resolve as every SQL door reads
it (`lang/relations`). These names SHALL NOT be advertised (`facade/discovery`). A name that is both a model and an
earlier schema name SHALL be read as the model.

#### Scenario: public
- **WHEN** a Postgres-wire client runs `SELECT job FROM "public"."emp" LIMIT 1` against a datasource whose `postgres_schema` is unset
- **THEN** it returns a row of `emp`, and `information_schema.schemata` lists no `public`

#### Scenario: The datasource name on both wires
- **WHEN** a Postgres-wire client and a Flight SQL client each run `SELECT AGG(emp_count) AS n FROM query.emp` against the scott store, whose datasource is `query`
- **THEN** each returns `n = 14`, and neither lists a schema `query`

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

### Requirement: Wire queries are recorded as before
Usage reporting and OpenTelemetry SHALL record a data statement run over a wire protocol under the surface `pg` or
`flight` with the query features and outcome they record today, and a probe or catalog query as a probe.

#### Scenario: A wire query is counted
- **WHEN** a Postgres-wire client runs one data statement and one `SELECT 1`
- **THEN** usage reporting counts one `pg` query with its features and one `pg` probe

### Requirement: The Postgres wire reads a refused statement that has one reading
The Postgres wire SHALL run a data statement with `forgiving` on (`lang/entry-point`), in the simple and the extended
protocol, and SHALL describe it the same way: a statement whose refusals carry a reading (`lang/readings`) SHALL be
described and run as read, its `Describe` reporting the columns the read statement returns. Each reading made SHALL
reach the client as one NOTICE on the statement's run, SQLSTATE `01P01`, its message the `read_as` warning's sentence;
a `Describe` SHALL send none. A statement still refused, and any statement on a connection whose conformance is
`ossie`, SHALL fail with the error and SQLSTATE it has without `forgiving`. Flight SQL SHALL NOT run or describe a
statement with `forgiving`: it has no channel for a statement's warnings, and SHALL refuse with the fix.

The scenarios read the list model of `lang/readings`.

#### Scenario: A statement is read over the wire
- **WHEN** a Postgres-wire client runs `SELECT tier, SUM(orders.amount) AS s FROM customers GROUP BY 1 ORDER BY 1` as a simple query
- **THEN** it returns `(gold, 10.0)`, `(silver, 20.0)` and one NOTICE with SQLSTATE `01P01` naming `SUM(orders.amount)` and `AGG(SUM(orders.amount))`

#### Scenario: Each reading runs over the wire
- **WHEN** a client runs `SELECT UNNEST(tags) AS t, COUNT(*) AS n FROM customers GROUP BY 1 ORDER BY 1`, `SELECT e.value AS t, COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1 ORDER BY 1` and `SELECT buyer.name, COUNT(*) AS n FROM orders o CROSS JOIN products p GROUP BY 1 ORDER BY 1`
- **THEN** the first two return `(a, 1)`, `(b, 2)` and the third `(Ann, 3)`, `(Bob, 3)`, each with one NOTICE

#### Scenario: Two readings, two notices
- **WHEN** a client runs `SELECT MAX(buyer.id) AS m FROM orders o CROSS JOIN products p`
- **THEN** it returns `2` and two NOTICEs

#### Scenario: The extended protocol
- **WHEN** a client parses `SELECT tier, SUM(orders.amount) AS s FROM customers WHERE id > $1 GROUP BY 1 ORDER BY 1`, describes it, and twice binds `0` and executes it
- **THEN** the description names `tier` and `s` with a text and a float type and one integer parameter and sends no NOTICE, and each execution returns `(gold, 10.0)`, `(silver, 20.0)` and one NOTICE

#### Scenario: A statement still refused keeps its SQLSTATE
- **WHEN** a client runs `SELECT e.value AS t, no_such FROM customers CROSS JOIN UNNEST(tags) AS e`
- **THEN** it fails with `42703` and the message of the typed column error whose fix names `e`, and no NOTICE

#### Scenario: The strict conformance over the wire
- **WHEN** a connection opened with `slayer.conformance=ossie` runs `SELECT buyer.name, COUNT(*) AS n FROM orders o CROSS JOIN products p GROUP BY 1`
- **THEN** it fails with the typed column error whose fix names `o.buyer.name`

#### Scenario: Flight SQL refuses
- **WHEN** a Flight SQL client runs `SELECT tier, SUM(orders.amount) AS s FROM customers GROUP BY 1`, and asks for its schema
- **THEN** each fails with `INVALID_ARGUMENT` and the message of `DistinctDimensionValuesError` whose fix names `AGG(SUM(orders.amount))`
