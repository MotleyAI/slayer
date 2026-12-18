## ADDED Requirements

### Requirement: slayer query runs a SLayer SQL statement
`slayer query` SHALL take a SLayer SQL statement with `--sql <statement>`, `--sql @<file>` (the file's text) or
`--sql -` (standard input, read whole as UTF-8), and run it through `execute_slayer_sql` (`lang/entry-point`). The
positional query SHALL then be omitted: giving both, or neither, SHALL be refused naming the positional query and
`--sql`. With `--sql` the command SHALL also take `--parameters` (a JSON array, or `@<file>` holding one, in the wire
form of `lang/surfaces` › Positional values cross JSON as scalars or typed values) and `--data-source <name>`, and
`--variables` / `--variables-json`, `--dry-run`, `--explain`, `--format` and `--conformance` SHALL apply as they do to
a native query. The CLI SHALL be strict: `--refine` or `--result-binding` with `--sql`, and `--parameters` or
`--data-source` without it, SHALL each be refused naming the flag. A refusal SHALL print as the command's one error
line (Requirement: CLI errors are one line on stderr), a SLayer error by its class, such as
`Error: MeasureTypeError: …`. The output SHALL be the statement's columns and rows, in the format a native query's
output takes; a dry run SHALL print the generated SQL.

#### Scenario: A statement runs from each source
- **WHEN** `slayer query --sql "SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno ORDER BY deptno"` runs, then the same with the statement in a file passed as `--sql @stmt.sql`, then piped to `--sql -`
- **THEN** each prints the columns `deptno` and `s` and the three department rows

#### Scenario: Parameters, variables and a datasource
- **WHEN** `slayer query --sql "SELECT AGG(emp_count) AS n FROM emp WHERE deptno = $1 AND job <> '{j}'" --parameters '[10]' --variables j=CLERK --data-source <ds>` runs, `<ds>` the datasource of `scott_model`, in a catalog where a second datasource also has a dataset `emp`
- **THEN** it prints `n` = `2`, and without `--data-source` it fails naming both datasets

#### Scenario: A typed parameter
- **WHEN** `slayer query --sql "SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE hiredate > $1" --parameters '[{"type": "date", "value": "1981-06-01"}]'` runs
- **THEN** it prints `n` = `9`

#### Scenario: Both or neither form is refused
- **WHEN** `slayer query '{"population": "emp", "metrics": ["emp.emp_count"]}' --sql "SELECT 1 AS n"` runs, and `slayer query` runs with neither
- **THEN** each exits 1 with one stderr line naming the positional query and `--sql`

#### Scenario: A flag of the other form is refused
- **WHEN** `slayer query --sql "SELECT 1 AS n" --refine '{"dimensions": ["emp.job"]}'` runs, then `slayer query '{"population": "emp", "metrics": ["emp.emp_count"]}' --parameters '[1]'`, then the same with `--data-source <ds>`
- **THEN** each exits 1 with one stderr line naming `--refine`, `--parameters` and `--data-source` respectively, and no query runs

#### Scenario: A typed error through the CLI
- **WHEN** `slayer query --sql "SELECT AGG(sal) FROM scott_model.emp"` runs
- **THEN** it exits 1 with one stderr line starting `Error: MeasureTypeError: `

#### Scenario: A dry run prints the SQL
- **WHEN** `slayer query --sql "SELECT AGG(emp_count) AS n FROM scott_model.emp" --dry-run` runs
- **THEN** it prints the generated SQL and no rows

## MODIFIED Requirements

### Requirement: slayer query takes a conformance
`slayer query` SHALL accept `--conformance` with the values `slayer` (the default) and `ossie`, and `--result-binding`
with the values `json` (the default) and `sql`, and SHALL run the query or statement under that conformance and result
binding exactly as the engine does (`queries/ossie-l3-binding`, `lang/conformance`); in every output format the columns
SHALL be printed in order, each row's values in column order. The value `ossie-l3` with a native query, and `ossie-l2`
with `--sql`, SHALL be read as `ossie` and print one deprecation line naming `ossie` (Requirement: The CLI prints each
deprecation once); `ossie-l2` with a native query and `ossie-l3` with `--sql` SHALL be refused naming `slayer` and
`ossie`. A strict refusal SHALL print as the command's one error line, starting with `OssieQueryError: <code>`; any
other value SHALL be refused by the argument parser.

#### Scenario: A strict refusal through the CLI
- **WHEN** `slayer query '{"dimensions": ["customers.region"], "metrics": ["orders.total_revenue", "tickets.ticket_count"]}' --conformance ossie` runs on the Appendix B retail model
- **THEN** it exits non-zero with one stderr line starting `OssieQueryError: E_PARTIAL_DIMENSION_REACHABILITY`, naming `customers.region` and `tickets.ticket_count`

#### Scenario: Output names through the CLI
- **WHEN** `slayer query '{"dimensions": ["customers.region"], "metrics": ["orders.total_amount", "returns.total_amount"]}' --conformance ossie` runs on the same model, alone and with `--result-binding sql`
- **THEN** the first output's columns are `customers.region`, `orders.total_amount`, `returns.total_amount`, and the second's `region`, `total_amount`, `total_amount`

#### Scenario: The deprecated spellings
- **WHEN** the first query runs with `--conformance ossie-l3`, `slayer query --sql "SELECT deptno, sum_sal FROM scott_model.emp"` runs with `--conformance ossie-l2`, and the first query runs with `--conformance ossie-l2`
- **THEN** the first two are refused as under `ossie`, each printing one deprecation line naming `ossie`, and the third is refused naming `slayer` and `ossie`
