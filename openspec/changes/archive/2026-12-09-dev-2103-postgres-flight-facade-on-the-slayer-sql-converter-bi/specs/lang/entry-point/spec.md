## MODIFIED Requirements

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
