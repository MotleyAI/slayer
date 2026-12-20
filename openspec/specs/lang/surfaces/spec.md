# lang/surfaces Specification

## Purpose
How a SLayer SQL statement reaches the engine from REST and the Python client, and how its positional values cross
JSON on every JSON surface; MCP and the CLI are specified in `mcp/query-tool` and `cli/commands`.

## Requirements

### Requirement: REST runs a statement at POST /sql
REST SHALL take a SLayer SQL statement at `POST /sql` and run it through `execute_slayer_sql` (`lang/entry-point`).
The body SHALL be a closed object: `sql` (required, the statement), `parameters` (Requirement: Positional values cross
JSON as scalars or typed values), `variables`, `data_source`, `dry_run` and `explain`; any other key SHALL be answered
422 naming it. The conformance SHALL be the URL parameter `conformance`, `slayer` (the default) or `ossie`, `ossie-l2`
read as `ossie` with a deprecation warning in the response's `warnings`, any other value answered 400 naming `slayer`
and `ossie`. The response SHALL be the body `POST /query` answers (rows, columns, attributes, warnings, and the
generated SQL on a dry run or explain), and a failure SHALL take `POST /query`'s statuses and bodies: a SLayer error
400 (`results/errors`), schema drift 422, a database failure 502. `POST /query` SHALL keep taking native queries only.

#### Scenario: A statement runs
- **WHEN** `{"sql": "SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno ORDER BY deptno"}` is posted to `/sql`
- **THEN** the response is 200 with `columns` `["deptno", "s"]` and the three department rows in `data`

#### Scenario: Parameters, variables, a datasource and a dry run
- **WHEN** `{"sql": "SELECT AGG(emp_count) AS n FROM emp WHERE deptno = $1 AND sal > {s}", "parameters": [10], "variables": {"s": 1500}, "data_source": "<ds>"}` is posted to `/sql`, `<ds>` the datasource of `scott_model`, then the same with `"dry_run": true`
- **THEN** the first answers `n` = `2` and no `sql`, the second the generated SQL and no rows

#### Scenario: The strict conformance
- **WHEN** `{"sql": "SELECT deptno, sum_sal FROM scott_model.emp GROUP BY deptno"}` is posted to `/sql?conformance=ossie`, to `/sql?conformance=ossie-l2`, and to `/sql?conformance=ossie-l3`
- **THEN** the first two are answered 400 with `error` `OssieL2RefusalError`, and the third 400 naming `slayer` and `ossie`

#### Scenario: The body is closed
- **WHEN** `{"sql": "SELECT 1 AS n", "query": {"population": "emp"}}` and `{"metrics": ["emp.emp_count"]}` are posted to `/sql`
- **THEN** the first is answered 422 naming `query`, the second 422 naming the missing `sql` and the key `metrics`

#### Scenario: A database failure
- **WHEN** a statement is posted to `/sql` and its database is unreachable
- **THEN** the response is 502 with `{"detail": {"error": "database_error", "kind": "unavailable"}}`, as `POST /query` answers

### Requirement: Positional values cross JSON as scalars or typed values
On every JSON surface — REST, MCP, the CLI's `--parameters` and the remote client — a positional value SHALL be a JSON
string, number, boolean or `null`, bound as the text, number, boolean or NULL literal it is, or a typed value
`{"type": <t>, "value": <text>}` with `<t>` one of `date`, `time`, `timestamp`, `timestamptz` and `decimal`, bound as a
literal of that type: an ISO date, an ISO time without a zone, an ISO timestamp without a zone, an ISO timestamp with
its zone offset, and a decimal number's exact text. One reader SHALL read the typed form on every surface. A typed
value with another `type`, a missing or extra key, or a `value` its type cannot read, and any other JSON value, SHALL
be refused naming the value's position — on REST with 422 — before any database is read. A JSON string SHALL always
bind as text, never read as a date or a number.

#### Scenario: A typed date and a text date
- **WHEN** `SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE hiredate > $1` runs through each JSON surface with `parameters=[{"type": "date", "value": "1981-06-01"}]`, and with `parameters=["1981-06-01"]`
- **THEN** each answers `n` = `9`

#### Scenario: A typed value keeps its type
- **WHEN** `SELECT $1 AS d, $2 AS x` runs with `parameters=[{"type": "date", "value": "1981-06-01"}, {"type": "decimal", "value": "12345678901234.5678"}]`
- **THEN** `d` is a date column holding `1981-06-01`, and `x` holds exactly `12345678901234.5678`

#### Scenario: Zoned values
- **WHEN** a statement runs with `{"type": "timestamptz", "value": "1981-06-01T10:00:00+02:00"}`, then with `{"type": "time", "value": "10:00:00+02:00"}`
- **THEN** the first binds as the zoned timestamp, and the second is refused naming parameter 1

#### Scenario: Malformed typed values
- **WHEN** a statement with one placeholder is posted to `/sql` with each of `[{"type": "interval", "value": "1 day"}]`, `[{"type": "date"}]`, `[{"type": "date", "value": "1981-06-01", "zone": "UTC"}]`, `[{"type": "date", "value": "June"}]` and `[[1, 2]]`
- **THEN** each is answered 422 naming parameter 1, and no database is read

### Requirement: The Python client runs a statement
`SlayerClient` SHALL offer `execute_slayer_sql(text, variables=None, *, parameters=None, dry_run=False, explain=False,
data_source=None, conformance="slayer")` and its synchronous twin `execute_slayer_sql_sync`, returning a
`SlayerResponse`. A client over a storage SHALL call the engine's `execute_slayer_sql`; a client over a URL SHALL post
the statement to `/sql`, writing each `date`, `time`, `datetime` and `Decimal` value as its typed value (Requirement:
Positional values cross JSON as scalars or typed values), so both return the same response for the same call and
raise the same typed errors (`results/errors`). The client's `query`, `sql` and `explain` SHALL take
`conformance="ossie"` as the engine does (`queries/ossie-l3-binding`).

#### Scenario: Local and remote agree
- **WHEN** `execute_slayer_sql("SELECT AGG(emp_count) AS n, $1 AS d FROM scott_model.emp WHERE hiredate > $1", parameters=[datetime.date(1981, 6, 1)])` and its sync twin run on a client over the storage and on one over the server's URL
- **THEN** each returns `n` = `9`, a date `d`, and the same columns and warnings

#### Scenario: A typed error over HTTP
- **WHEN** `execute_slayer_sql("SELECT AGG(sal) FROM scott_model.emp")` runs on a client over the server's URL
- **THEN** it raises `MeasureTypeError` with the attributes the local client's error has
