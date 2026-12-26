## ADDED Requirements

### Requirement: Variable placeholders stand where literals do
In a query of a statement that does not carry `native_names = TRUE`, a `{name}` placeholder outside a string literal
SHALL bind its value as a literal of the value's JSON type, as a positional placeholder does: a string as a string
literal whatever it holds, a numeric string included; a number or a boolean as itself; a list only as the whole
right-hand side of `IN` or as a list-function argument. The value SHALL come from the variables the statement runs
with and the `WITH (variables = …)` settings of its queries, with the precedence a native query's variables take
(`queries/variables`), so a saved query-backed dataset the statement reads binds its own placeholders as it does
under a native query. A placeholder with no value SHALL fail with a typed error naming it, before any database is
read. A placeholder in a name position SHALL fail with the literal-values error (`queries/variables`); a refusal of a
placeholder's value in a statement SHALL say to write it unquoted, never to put it inside quotes. A string literal
SHALL stay verbatim: a `{name}` inside it is text. When a string literal of such a query holds `{name}` and `name` is
among the statement's variables — given to the run or set by a `WITH (variables = …)` — the response SHALL carry one
warning per such variable naming it and its unquoted spelling, and the statement's result SHALL be unchanged. A query
carrying `native_names = TRUE` SHALL read its placeholders and string literals as a native query does
(`lang/extensions`). Under `ossie` a `{name}` placeholder SHALL stay refused (`lang/conformance`).

#### Scenario: A text variable
- **WHEN** `SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE deptno = $1 AND job <> {j}` runs with the parameter `10` and `variables={"j": "CLERK"}`, through MCP, REST, the CLI and the Python client
- **THEN** each returns `n = 2`

#### Scenario: A numeric string is text
- **WHEN** `SELECT {v} AS v FROM scott_model.emp LIMIT 1` runs with `variables={"v": "007"}` and then with `variables={"v": 7}`
- **THEN** the first returns the text `007`, the second the number `7`

#### Scenario: A number and a list
- **WHEN** `SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE sal > {s}` runs with `variables={"s": 1500}`, and `SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE job IN ({jobs})` with `variables={"jobs": ["CLERK", "ANALYST"]}`
- **THEN** the first returns `n = 7`, the second `n = 6`

#### Scenario: A placeholder in a join condition
- **WHEN** `SELECT e.ename, m.ename AS boss FROM scott_model.emp e LEFT JOIN scott_model.emp m ON e.mgr = m.empno AND m.job = {j} ORDER BY 1` runs with `variables={"j": "MANAGER"}`
- **THEN** each employee's `boss` is filled only where that manager's job is `MANAGER`, as with the literal `'MANAGER'`

#### Scenario: A hostile value stays one literal
- **WHEN** `SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE job = {j}` runs with `variables={"j": "CLERK' OR '1'='1"}`
- **THEN** it returns `n = 0`

#### Scenario: A statement's own variables
- **WHEN** `SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE job = {j} WITH (variables = (j = 'CLERK'))` runs with no variables, and again with `variables={"j": "ANALYST"}`
- **THEN** the first returns `n = 4`, the second `n = 2`

#### Scenario: A quoted look-alike stays text and warns
- **WHEN** `SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE deptno = $1 AND job <> '{j}'` runs with the parameter `10` and `variables={"j": "CLERK"}`, and again with no variables
- **THEN** both return `n = 3`; the first carries one warning naming `j` and `{j}`, the second none

#### Scenario: A placeholder with no value
- **WHEN** `SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE job = {k}` runs with no variables
- **THEN** it fails with the typed error naming `k`, and no database is read

#### Scenario: A saved query-backed dataset's own placeholder
- **WHEN** a query-backed dataset `clerks` saved over `emp` filters its stored query on `emp.job = '{j}'`, and `SELECT COUNT(*) AS n FROM clerks` runs with `variables={"j": "CLERK"}`
- **THEN** it returns the count the native query `{"population": "clerks", "metrics": ["count(clerks.*)"]}` returns with the same variables
