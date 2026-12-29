## MODIFIED Requirements

### Requirement: Single polymorphic query argument

The MCP server SHALL expose exactly one query-execution tool, named `query`. In the `json` flavour it accepts a `query` argument holding a string, a single query object, or a list of query objects, a `sql` argument holding a SLayer SQL statement (exactly one of the two, Requirement: Exactly one of query and sql), plus only the execution-wrapper arguments `variables`, `parameters`, `data_source`, `refine`, `show_sql`, `dry_run`, `explain`, `format`, `conformance` (`slayer`, the default, or `ossie`, selecting the strict Ossie Layer 3 binding of `queries/ossie-l3-binding` for a native query and Ossie Layer 2 only for a statement) and `result_binding` (`json`, the default, or `sql`, selecting the strict binding's result binding). In the `sql` flavour it accepts `sql` and the wrapper arguments `variables`, `parameters`, `data_source`, `show_sql`, `dry_run`, `explain`, `format` and `conformance`, and no other. The tool's listed input schema SHALL hold the subset of these that the server's flavour lists (`mcp/flavours` "Each flavour has its own query tool"). Per-field query arguments (`population`, `metrics`, `dimensions`, `filters`, `time_dimensions`, `order`, `limit`, `offset`, `whole_periods_only`, `to_many_handling`, `distinct_dimension_values`) SHALL NOT appear in the tool schema or be accepted, and no `query_nested` tool SHALL be registered.

#### Scenario: Tool schema exposes only the unified arguments

- **WHEN** an MCP client lists the tools of a server of each flavour
- **THEN** the `query` tool's input schema contains exactly the arguments that flavour lists, none of them required in the `json` flavour and only `sql` required in the `sql` flavour, with `query` accepting string, object, and array forms in the `json` flavour
- **AND** no tool named `query_nested` is present

#### Scenario: The conformance argument selects the strict binding
- **WHEN** `query` is called with `conformance="ossie"` and `query={"metrics": ["orders.total_revenue"], "limit": 10}`
- **THEN** the call fails with an error whose text starts with `OssieQueryError: E_INVALID_QUERY`, and the same call without `conformance` answers

#### Scenario: The result binding argument selects the SQL result binding
- **WHEN** `query` is called with `conformance="ossie"`, `result_binding="sql"` and `query={"dimensions": ["customers.region"], "metrics": ["orders.total_amount", "returns.total_amount"]}`, in each `format`
- **THEN** the output's columns are `region`, `total_amount`, `total_amount` in order, each row's values in column order

#### Scenario: A per-field argument is refused in both flavours
- **WHEN** `query` is called with a top-level `metrics` argument on a server of each flavour
- **THEN** the call is refused as an undeclared argument

### Requirement: Exactly one of query and sql
In the `json` flavour, a `query` call SHALL carry exactly one of `query` and `sql`. A call with both, or with neither (a `null` counting as
absent), SHALL fail with one error naming the two arguments; an empty `sql` SHALL run and be refused as the statement
it is. A `query` argument SHALL keep reporting only its own form's errors (Requirement: Invalid query argument reports
only its own form's errors). In the `sql` flavour a call SHALL carry `sql`: one without it, or with `sql` null, SHALL
fail naming `sql` alone, and an empty `sql` SHALL run and be refused as the statement it is.

#### Scenario: Both or neither
- **WHEN** on a JSON-flavour server `query` is called with `query={"population": "emp", "metrics": ["emp.emp_count"]}` and `sql="SELECT 1 AS n"`, then with neither, then with `query=null` alone
- **THEN** each fails with one error naming `query` and `sql`

#### Scenario: An empty statement
- **WHEN** `query` is called with `sql=""` on a server of each flavour
- **THEN** it fails with a tool error starting `SlayerSqlSyntaxError: `

#### Scenario: No statement on a SQL-flavour server
- **WHEN** on a SQL-flavour server `query` is called with no argument, and with `sql=null`
- **THEN** each fails with an error naming `sql` and not `query`

### Requirement: An inapplicable argument is ignored with a warning
The `query` tool SHALL be forgiving: an argument that does not apply to the call SHALL be ignored, the call SHALL run
without it, and the reply SHALL carry, in its warnings for the chosen format, one warning of kind `ignored_argument`
naming the argument and why it does not apply. In the `json` flavour the inapplicable arguments SHALL be `refine` beside `sql`, a query
object or a list; `result_binding` beside `sql`, or beside `query` under `slayer`; and `parameters` beside `query`. In
the `sql` flavour no argument is inapplicable: `refine` and `result_binding` are undeclared there and refused
(`mcp/flavours` "Each flavour has its own query tool"). A
conformance spelled `ossie-l3` or `ossie-l2` SHALL be read as `ossie` whichever form the call takes, the reply carrying
one deprecation warning naming `ossie`. A value no argument can take — an unknown `format`, `conformance` or
`result_binding` value, or a malformed parameter — SHALL still be refused.

#### Scenario: Arguments the statement form does not take
- **WHEN** on a JSON-flavour server `query` is called with `sql="SELECT AGG(emp_count) AS n FROM scott_model.emp"`, `refine={"dimensions": ["emp.job"]}` and `result_binding="sql"`
- **THEN** the reply holds `n` = `14` and one `ignored_argument` warning for each of `refine` and `result_binding`

#### Scenario: Parameters beside a native query
- **WHEN** `query` is called with `query={"population": "emp", "metrics": ["emp.emp_count"]}` and `parameters=[10]`
- **THEN** the reply holds the count and one `ignored_argument` warning naming `parameters`

#### Scenario: A result binding under slayer
- **WHEN** `query` is called with `query={"dimensions": ["customers.region"], "metrics": ["orders.total_amount"]}` and `result_binding="sql"`, without `conformance`
- **THEN** it answers as without `result_binding`, with one `ignored_argument` warning naming `result_binding`

#### Scenario: A crossed deprecated spelling
- **WHEN** `query` is called with `sql="SELECT deptno, sum_sal FROM scott_model.emp GROUP BY deptno"` and `conformance="ossie-l3"`, and with `query={"metrics": ["orders.no_such_metric"]}` and `conformance="ossie-l2"`
- **THEN** each runs under `ossie` — the first refused with `OssieL2RefusalError`, the second with `E_NAME_NOT_FOUND` — the replies carrying one deprecation warning naming `ossie`

#### Scenario: A value no argument takes
- **WHEN** `query` is called with `sql="SELECT 1 AS n"` and `parameters=[{"type": "date"}]`, or with `conformance="strict"`
- **THEN** each fails naming the bad value, and nothing runs

### Requirement: The query tool names SQL and its help topic
In the `sql` flavour, the `query` tool's description SHALL say that it takes a SLayer SQL statement as `sql` and
SHALL point at the help topic `help:sql_queries`, within its description budget (`mcp/tool-surface` › Tool
descriptions fit the client description budget). In the `json` set the topic SHALL say how `{name}` variables and
`$N` / `?` parameters differ, what each conformance accepts, what `DESCRIBE` returns, and the typed parameter form.
In the `sql` set the topic SHALL be the statement reference of `help/topics` "The SQL set's statement reference".
The topic SHALL be listed wherever the other help topics of its set are listed.

#### Scenario: The topic is reachable
- **WHEN** an MCP client lists the tools of a SQL-flavour server and calls `inspect(reference="help:sql_queries", entity_type="help")`, and makes the same `inspect` call on a JSON-flavour server
- **THEN** the SQL flavour's `query` description names `sql` and `help:sql_queries`, and each server returns its own set's topic in full
