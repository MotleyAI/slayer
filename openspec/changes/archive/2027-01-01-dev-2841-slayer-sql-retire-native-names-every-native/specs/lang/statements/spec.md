## MODIFIED Requirements

### Requirement: Variable placeholders stand where literals do
In every query of a statement, a `{name}` placeholder outside a string literal
SHALL bind its value as a literal of the value's JSON type, as a positional placeholder does: a string as a string
literal whatever it holds, a numeric string included; a number or a boolean as itself; a list only as the whole
right-hand side of `IN` or as a list-function argument. The value SHALL come from the variables the statement runs
with and the `WITH (variables = …)` settings of its queries, with the precedence a native query's variables take
(`queries/variables`), so a saved query-backed dataset the statement reads binds its own placeholders as it does
under a native query. A placeholder with no value SHALL fail with a typed error naming it, before any database is
read. A placeholder in a name position SHALL fail with the literal-values error (`queries/variables`); a refusal of a
placeholder's value in a statement SHALL say to write it unquoted, never to put it inside quotes. A string literal
SHALL stay verbatim: a `{name}` inside it is text. When a string literal of such a query holds `{name}` and `name` is
among the variables that query's placeholders bind from — given to the run or set by a `WITH (variables = …)` that
reaches that query — the response SHALL carry one warning per such variable naming it and its unquoted spelling, and
the statement's result SHALL be unchanged. No setting SHALL change how a placeholder or a string literal is read.
Under `ossie` a `{name}` placeholder SHALL stay refused (`lang/conformance`).

A concatenation of string literals and placeholders (`'%' || {q} || '%'`, `concat('x', {n})`) SHALL be one string
literal: each placeholder SHALL contribute the text a native query's placeholder inside a string literal contributes
for the same value (`queries/variables`), and a value a native query refuses there SHALL be refused. A placeholder
SHALL stand where a function takes a date-unit literal, its value read as that unit. An `IN` list holding
placeholders among its items SHALL stay one `IN` list.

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

#### Scenario: A concatenation is one literal
- **WHEN** `SELECT COUNT(*) AS n FROM orders WHERE status LIKE '%' || {q} || '%'` runs with `variables={"q": "ai"}`, and the native query with the filter `orders.status like '%{q}%'` runs with the same variables
- **THEN** both return the same count and generate the same SQL, the pattern one literal `'%ai%'`

#### Scenario: Each kind of value in a concatenation
- **WHEN** `SELECT DISTINCT 'x' || {n} AS d FROM orders` runs with `n` in turn `10`, `10.0`, `true`, a text holding a quote, a text holding `%` and `_`, and a list
- **THEN** each returns the value, or the refusal, of the native query whose dimension is `'x{n}'` with the same variable: `x10` and `x10.0` for the first two, for `true` whatever that query returns, the text as one literal for the next two, and the native refusal for the list

#### Scenario: A hostile value in a concatenation
- **WHEN** `SELECT COUNT(*) AS n FROM orders WHERE status = 'p' || {s}` runs with `variables={"s": "aid' OR '1'='1"}`
- **THEN** it returns `0`

#### Scenario: A placeholder as a date unit
- **WHEN** `SELECT COUNT(*) AS n FROM orders WHERE date_diff({u}, created_at, created_at) > -1` runs with `variables={"u": "day"}`, and again with `variables={"u": "fortnights"}`
- **THEN** the first returns what the same statement with `'day'` returns, and the second fails with the unit refusal the literal gets

#### Scenario: An IN list holding placeholders
- **WHEN** `SELECT DISTINCT status FROM orders WHERE id IN (1, {b}, {c})` runs with `variables={"b": 2, "c": 5}`
- **THEN** it generates the SQL of the native query with the filter `orders.id IN (1, {b}, {c})`: one `IN (1, 2, 5)`

#### Scenario: The deprecated setting changes no reading
- **WHEN** `SELECT COUNT(*) AS n FROM orders WHERE status = '{s}' WITH (variables = (s = 'paid'), native_names = TRUE)` runs
- **THEN** `'{s}'` is the text `{s}`, as without the setting, and the response carries the deprecation warning naming `{s}` unquoted as the spelling to write

## REMOVED Requirements

### Requirement: A select alias in a window partition names the expression to repeat
**Reason**: A select alias is now read anywhere in its `SELECT`, a window's `PARTITION BY`, `PARTITION BY EXCLUDING` and `ORDER BY` included (`lang/relations` › A select alias is read anywhere in its SELECT). The refusal has nothing left to refuse.
**Migration**: None. A statement that named a select alias in a window's partition now runs, reading the aliased expression. A name that is a column is still read as the column, and a name that is neither still fails.
