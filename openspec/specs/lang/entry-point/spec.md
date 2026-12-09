# lang/entry-point Specification

## Purpose
The Python entry point that runs a SLayer SQL statement: its arguments, how a statement reaches the
database, and what it shares with a native query run.

## Requirements

### Requirement: The engine runs a SLayer SQL statement
The engine SHALL offer `execute_slayer_sql(text, variables=None, *, parameters=None, dry_run=False, explain=False,
data_source=None, conformance="slayer")` and a synchronous twin, returning the response type `execute`
returns. `variables`, `dry_run`, `explain` and `data_source` SHALL mean what they mean on `execute`:
placeholder values, the generated SQL without running it, the database's plan, and the datasource names
resolve in. `parameters` SHALL be the values of the statement's positional placeholders, in order
(`lang/statements`); giving more values than the statement has placeholders SHALL be refused with a typed error
naming both counts. `conformance` SHALL be `slayer` or `ossie-l2` (`lang/conformance`); any other value, `ossie-l3`
included, SHALL be refused with an error naming those two values, before the statement is read. The Postgres wire and
Flight SQL SHALL run their data statements through this entry point (`facade/statements`). No other surface SHALL
change: the MCP tools, the REST routes and the CLI behave as before.

#### Scenario: A statement runs
- **WHEN** `execute_slayer_sql("SELECT AGG(emp_count) AS n FROM scott_model.emp")` and its synchronous twin run
- **THEN** each returns a response whose columns are `n` and whose one row holds `14`

#### Scenario: A dry run
- **WHEN** the same statement runs with `dry_run=True`
- **THEN** the response carries the generated SQL and no rows, and no query reaches the database

#### Scenario: An unknown conformance
- **WHEN** a statement runs with `conformance="ossie-l3"` or `conformance="ossie"`
- **THEN** it fails with an error naming `slayer` and `ossie-l2`, and the statement is not read

#### Scenario: The native entry point does not take ossie-l2
- **WHEN** `execute(query, conformance="ossie-l2")` runs
- **THEN** it fails as `queries/ossie-l3-binding` › The conformance is chosen beside the query requires, naming `slayer` and `ossie-l3`

#### Scenario: Positional values
- **WHEN** `execute_slayer_sql("SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE deptno = $1", parameters=[10])` runs, and again with `parameters=[10, 20]`
- **THEN** the first returns `n = 3`, and the second fails naming one placeholder and two values

#### Scenario: A value never reaches the database as statement text
- **WHEN** the first call runs with `dry_run=True`
- **THEN** the generated SQL compares `deptno` with the literal `10`, built as the SQL of a literal `10` in the statement is

### Requirement: A statement runs as a native query
Every statement SHALL be converted to a native query, or to a list of native query stages, and SHALL reach a
database only as that query runs: nothing of the statement's text SHALL be sent to a database. Dataset
filters, row-level security, the session's restrictions and the query cache SHALL therefore apply to a
statement exactly as to the native query it converts to. A statement SHALL be refused, never partly run,
when its conversion fails.

#### Scenario: A session policy restricts a statement
- **WHEN** a session policy limits `emp` to `deptno = 10`, and `SELECT AGG(emp_count) AS n FROM scott_model.emp` runs in that session
- **THEN** it returns `n = 3`

#### Scenario: Conversion is equivalent to the native query
- **WHEN** `SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp WHERE job = 'CLERK' GROUP BY deptno` runs with `dry_run=True`, and the native query with population `emp`, dimension `emp.deptno`, metric `AGG(emp.sum_sal)` and filter `emp.job = 'CLERK'` does too
- **THEN** both generate SQL returning the same rows

#### Scenario: A refused statement reads nothing
- **WHEN** `SELECT AGG(sal) FROM scott_model.emp` runs
- **THEN** it fails with its typed error and no query reaches the database
