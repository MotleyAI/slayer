## MODIFIED Requirements

### Requirement: The engine runs a SLayer SQL statement
The engine SHALL offer `execute_slayer_sql(text, variables=None, *, parameters=None, dry_run=False, explain=False,
data_source=None, conformance="slayer", row_cap=None, forgiving=False)` and a synchronous twin, returning the response
type `execute` returns. `forgiving`, when true, SHALL make the readings `lang/readings` › A forgiving run reads the
statement requires; when false, the default, a statement SHALL be refused exactly as before. `variables`, `dry_run`,
`explain` and `data_source` SHALL mean what they mean on `execute`:
placeholder values, the generated SQL without running it, the database's plan, and the datasource names
resolve in. `parameters` SHALL be the values of the statement's positional placeholders, in order
(`lang/statements`); giving more values than the statement has placeholders SHALL be refused with a typed error
naming both counts. `conformance` SHALL be `slayer` or `ossie` (`lang/conformance`). The value `ossie-l2` SHALL be
read as `ossie`, the response carrying one deprecation warning naming `ossie`; any other value, `ossie-l3` included,
SHALL be refused with an error naming `slayer` and `ossie`, before the statement is read. `row_cap`, when given,
SHALL bound the rows of a statement whose own outermost query sets no row limit (`LIMIT` or `FETCH`, a placeholder
count included): it returns at most `row_cap` rows, the limit reaching the database as `row_cap + 1` rows so a cut is
detected without reading the rest, and a response cut short SHALL carry a truncation warning whose hint says to add a
`LIMIT` to the statement. Whether the outermost query sets a row limit SHALL be judged from the converted statement,
never from its text: a limit inside a subquery, a CTE or a set operation's input does not count, and an `OFFSET`
alone sets none. A statement answered without a database (`DESCRIBE`, a select list of constants) SHALL be cut to
`row_cap` rows the same way. A dry run and an explain plan SHALL never be cut nor carry the truncation warning.
The Postgres wire and Flight SQL SHALL run their data statements through this entry point
(`facade/statements`), and so SHALL MCP, REST, the CLI and the Python client (`lang/surfaces`).

#### Scenario: A statement runs
- **WHEN** `execute_slayer_sql("SELECT AGG(emp_count) AS n FROM scott_model.emp")` and its synchronous twin run
- **THEN** each returns a response whose columns are `n` and whose one row holds `14`

#### Scenario: A dry run
- **WHEN** the same statement runs with `dry_run=True`
- **THEN** the response carries the generated SQL and no rows, and no query reaches the database

#### Scenario: An unknown conformance
- **WHEN** a statement runs with `conformance="ossie-l3"` or `conformance="strict"`
- **THEN** it fails with an error naming `slayer` and `ossie`, and the statement is not read

#### Scenario: The native entry point does not take ossie-l2
- **WHEN** `execute(query, conformance="ossie-l2")` runs
- **THEN** it fails as `queries/ossie-l3-binding` › The conformance is chosen beside the query requires, naming `slayer` and `ossie`

#### Scenario: Positional values
- **WHEN** `execute_slayer_sql("SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE deptno = $1", parameters=[10])` runs, and again with `parameters=[10, 20]`
- **THEN** the first returns `n = 3`, and the second fails naming one placeholder and two values

#### Scenario: A value never reaches the database as statement text
- **WHEN** the first call runs with `dry_run=True`
- **THEN** the generated SQL compares `deptno` with the literal `10`, built as the SQL of a literal `10` in the statement is

#### Scenario: The deprecated spelling
- **WHEN** `SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno` runs with `conformance="ossie-l2"`
- **THEN** it returns the rows it returns with `conformance="ossie"`, and the response carries exactly one deprecation warning naming `ossie`

#### Scenario: A row cap bounds a statement without a limit
- **WHEN** `SELECT empno FROM scott_model.emp ORDER BY empno` runs with `row_cap=5`, then with `dry_run=True` and `row_cap=5`
- **THEN** the first returns 5 rows and a truncation warning whose hint names `LIMIT`, and the second's SQL limits the rows to 6 and carries no truncation warning

#### Scenario: A statement's own limit is trusted
- **WHEN** `SELECT empno FROM scott_model.emp ORDER BY empno LIMIT 10` runs with `row_cap=5`, and so does the same statement with `LIMIT $1` and `parameters=[10]`
- **THEN** each returns 10 rows and no truncation warning

#### Scenario: Only the outermost limit counts
- **WHEN** `SELECT empno FROM (SELECT empno FROM scott_model.emp ORDER BY empno LIMIT 10) e`, `SELECT empno FROM scott_model.emp UNION ALL (SELECT empno FROM scott_model.emp LIMIT 1)` and `SELECT empno FROM scott_model.emp ORDER BY empno OFFSET 2` each run with `row_cap=5`
- **THEN** each returns 5 rows and a truncation warning

#### Scenario: A statement answered without a database is cut too
- **WHEN** `DESCRIBE scott_model.emp` runs with `row_cap=3`
- **THEN** it returns the first 3 of its rows and a truncation warning

#### Scenario: Forgiving is off unless asked for
- **WHEN** over the list model of `lang/readings`, `SELECT tier, SUM(orders.amount) AS s FROM customers GROUP BY 1 ORDER BY 1` runs through `execute_slayer_sql` and its synchronous twin, with no `forgiving`, and with `forgiving=True`
- **THEN** the first two fail with `DistinctDimensionValuesError` whose fix names `AGG(SUM(orders.amount))`, and the last returns `(gold, 10.0)`, `(silver, 20.0)` with one `read_as` warning
