## MODIFIED Requirements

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
