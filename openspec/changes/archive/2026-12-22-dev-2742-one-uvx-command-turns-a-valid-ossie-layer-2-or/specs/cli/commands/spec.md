## ADDED Requirements

### Requirement: slayer query takes its JSON query as --json
`slayer query` SHALL take a JSON query as `--json <query>`, `--json @<file>` (the file's text) or `--json -`
(standard input, read whole as UTF-8), running it exactly as the same query given positionally. `--json` SHALL take
no saved query's name; a saved query by name SHALL stay positional. `--refine` SHALL be refused with `--json`, as with
a positional JSON query.

#### Scenario: --json runs as the positional query
- **WHEN** `slayer query --json '{"population": "orders", "metrics": ["count(orders.*)"]}'` runs, then the same query positionally, then from a file as `--json @q.json`, then piped to `--json -`
- **THEN** each prints the same columns and rows

#### Scenario: --json with a dry run and a conformance
- **WHEN** `slayer query --json '{"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"]}' --conformance ossie --dry-run` runs on the Appendix B retail model
- **THEN** it prints the SQL the positional form prints

## MODIFIED Requirements

### Requirement: slayer query runs a SLayer SQL statement
`slayer query` SHALL take a SLayer SQL statement with `--sql <statement>`, `--sql @<file>` (the file's text) or
`--sql -` (standard input, read whole as UTF-8), and run it through `execute_slayer_sql` (`lang/entry-point`). The
command SHALL take exactly one of the positional query, `--json` and `--sql`: giving two of them, or none, SHALL be
refused naming the positional query, `--json` and `--sql`. With `--sql` the command SHALL also take `--parameters` (a
JSON array, or `@<file>` holding one, in the wire form of `lang/surfaces` › Positional values cross JSON as scalars or
typed values) and `--data-source <name>`, and `--variables` / `--variables-json`, `--dry-run`, `--explain`, `--format`
and `--conformance` SHALL apply as they do to a native query. The CLI SHALL be strict: `--refine` or
`--result-binding` with `--sql`, and `--parameters` or `--data-source` without it, SHALL each be refused naming the
flag. A refusal SHALL print as the command's one error line (Requirement: CLI errors are one line on stderr), a SLayer
error by its class, such as `Error: MeasureTypeError: …`. The output SHALL be the statement's columns and rows, in the
format a native query's output takes; a dry run SHALL print the generated SQL.

#### Scenario: A statement runs from each source
- **WHEN** `slayer query --sql "SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno ORDER BY deptno"` runs, then the same with the statement in a file passed as `--sql @stmt.sql`, then piped to `--sql -`
- **THEN** each prints the columns `deptno` and `s` and the three department rows

#### Scenario: Parameters, variables and a datasource
- **WHEN** `slayer query --sql 'SELECT AGG(emp_count) AS n FROM emp WHERE deptno = $1 AND sal > {s}' --parameters '[10]' --variables s=1500 --data-source <ds>` runs, `<ds>` the datasource of `scott_model`, in a catalog where a second datasource also has a dataset `emp`
- **THEN** it prints `n` = `2`, and without `--data-source` it fails naming both datasets

#### Scenario: A typed parameter
- **WHEN** `slayer query --sql 'SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE hiredate > $1' --parameters '[{"type": "date", "value": "1981-06-01"}]'` runs
- **THEN** it prints `n` = `9`

#### Scenario: Both or neither form is refused
- **WHEN** `slayer query '{"population": "emp", "metrics": ["emp.emp_count"]}' --sql "SELECT 1 AS n"` runs, then `slayer query --json '{"population": "emp", "metrics": ["emp.emp_count"]}' --sql "SELECT 1 AS n"`, then the positional query with `--json`, and `slayer query` runs with none
- **THEN** each exits 1 with one stderr line naming the positional query, `--json` and `--sql`

#### Scenario: A flag of the other form is refused
- **WHEN** `slayer query --sql "SELECT 1 AS n" --refine '{"dimensions": ["emp.job"]}'` runs, then `slayer query '{"population": "emp", "metrics": ["emp.emp_count"]}' --parameters '[1]'`, then the same with `--data-source <ds>`
- **THEN** each exits 1 with one stderr line naming `--refine`, `--parameters` and `--data-source` respectively, and no query runs

#### Scenario: A typed error through the CLI
- **WHEN** `slayer query --sql "SELECT AGG(sal) FROM scott_model.emp"` runs
- **THEN** it exits 1 with one stderr line starting `Error: MeasureTypeError: `

#### Scenario: A dry run prints the SQL
- **WHEN** `slayer query --sql "SELECT AGG(emp_count) AS n FROM scott_model.emp" --dry-run` runs
- **THEN** it prints the generated SQL and no rows
