# mcp/query-tool Specification

## Purpose
Defines the MCP `query` tool's input contract — one polymorphic `query` argument mirroring the engine's accepted union (model name, single query json, or multi-stage list) — plus its execution-wrapper arguments and output shaping.

## Requirements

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

### Requirement: Query-object execution

The `query` tool SHALL accept a single query object with the documented query fields (`population` as a stored model or stage name, or omitted, plus `extensions`, measures, dimensions, filters, time dimensions, `main_time_dimension`, order, limit, offset, `whole_periods_only`, per-query `variables`, and the in-query control fields `to_many_handling` and `distinct_dimension_values`) and SHALL execute it with the same semantics as the engine's single-query execution.

#### Scenario: Single query object runs

- **WHEN** `query` is called with `query={"population": "orders", "metrics": [{"metric": "count(*)"}], "dimensions": ["status"]}`
- **THEN** the aggregated result rows are returned in the requested output format

#### Scenario: In-query control fields are honored

- **WHEN** `query` is called with a query object containing `"to_many_handling": "error"` (or `"distinct_dimension_values": false`)
- **THEN** execution applies that setting exactly as the engine does for a query carrying that field

### Requirement: Multi-stage list execution

The `query` tool SHALL accept a non-empty list of query objects forming a multi-stage DAG with the engine's list semantics: every non-final entry is named, stages reference siblings by name (as a `population` string, an extension's `dataset`, or an `extensions[].relationships[].to` — there is no top-level `relationships` field), the engine reorders stages so references resolve, and the last entry is the root whose rows are returned. An empty list SHALL be rejected with a clear error.

#### Scenario: Two-stage query returns the root stage's rows

- **WHEN** `query` is called with `query=[{"name": "monthly", "population": "orders", "metrics": [{"metric": "sum(revenue)"}], "time_dimensions": [{"field": "created_at", "granularity": "month"}]}, {"population": "monthly", "metrics": [{"metric": "count(*)"}]}]`
- **THEN** the result of the final (root) stage is returned

#### Scenario: Empty list is rejected

- **WHEN** `query` is called with `query=[]`
- **THEN** an error states that the list must be non-empty

### Requirement: Run-by-name string execution

The `query` tool SHALL treat a bare string as run-by-name execution of a query-backed model, with exactly the engine's string semantics: a query-backed model's backing query runs (honoring `variables`, and merging an optional `refine` into its final stage as the engine does); a stored model that is not query-backed SHALL raise the engine's error directing the caller to pass a query object with `population` instead. A `refine` passed with a query object, a list or a statement SHALL be ignored, the reply carrying an `ignored_argument` warning that a refinement applies only to a saved query run by name (Requirement: An inapplicable argument is ignored with a warning).

#### Scenario: Query-backed model runs by name

- **WHEN** `query` is called with `query="monthly_revenue"` and `monthly_revenue` is a query-backed model
- **THEN** its backing query executes and the final-stage rows are returned

#### Scenario: Non-query-backed model name errors

- **WHEN** `query` is called with `query="orders"` and `orders` is a plain table-backed model
- **THEN** an error states the model is not query-backed and directs the caller to pass a query with `population="orders"`

#### Scenario: Query-backed model runs refined

- **WHEN** `query` is called with `query="monthly_revenue"` and `refine={"dimensions": ["region"]}`
- **THEN** the saved query runs with `region` merged into its final stage

#### Scenario: Refine with a query object errors

- **WHEN** `query` is called with a query object or a list and a `refine`
- **THEN** the query runs without the refinement, and the reply carries an `ignored_argument` warning stating that a refinement applies only to a saved query run by name

### Requirement: Execution wrappers and output shaping

The `query` tool SHALL support, uniformly across its four input forms (a name, a query object, a list and a statement): `variables` (merged with precedence runtime > named-stage > outer-query > model query variables), `dry_run` (return generated SQL without executing, together with the run's warnings), `explain` (return SQL plus the query plan), `show_sql` (prefix results with the SQL), and `format` in {`markdown`, `json`, `csv`} case-insensitively — any other value SHALL be rejected with an error naming the valid options. When a result carries dimension/measure attribute metadata, the attributes SHALL be rendered machine-safely for the chosen format, regardless of input form: embedded inside the json payload, as leading `#` comment lines in csv, and as a prose footer (before any warnings) in markdown — never as trailing prose that would break `json.loads` or the csv column count. A dry run's warnings SHALL be rendered for the chosen format too: under json the reply SHALL be one object holding the SQL and, when any, the structured warnings; under csv each warning SHALL be a leading `#` comment line before the SQL; under markdown they SHALL follow the SQL as the warnings block.

#### Scenario: Dry run returns SQL only

- **WHEN** `query` is called with any valid `query` or `sql` value and `dry_run=true`
- **THEN** the response contains the generated SQL and no result rows

#### Scenario: A dry run carries its warnings in every format

- **WHEN** `query` is called with `dry_run=true` for a query whose run carries a warning, once per format
- **THEN** the json reply parses as an object whose `sql` holds the SQL and whose `warnings` holds the structured warning; the csv reply carries the warning as a leading `#` comment line before the SQL; and the markdown reply carries the SQL followed by the warning in its warnings block

#### Scenario: Invalid format is rejected

- **WHEN** `query` is called with `format="xml"`
- **THEN** an error lists the valid formats json, csv, and markdown

#### Scenario: Attributes stay machine-safe on run-by-name results

- **WHEN** `query` is called with a query-backed model name whose result carries attribute metadata, in json or csv format
- **THEN** the response stays parseable — the attributes ride inside the json payload and appear as leading `#` comment lines in csv, never as trailing prose

### Requirement: Invalid query argument reports only its own form's errors
The `query` argument's form SHALL be selected by its JSON type — a string is a saved query-backed model's name, an object is a query object, an array is a list of stages — and a validation failure SHALL report only the errors of the selected form, never the mismatch errors of the other forms.

#### Scenario: Invalid query object
- **WHEN** the `query` tool is called with a query object whose measure is named `bad name`
- **THEN** the call fails with exactly one validation error, naming `bad name` as an invalid name, and the error text does not say the input should be a valid string or a valid list

#### Scenario: Invalid stage in a list
- **WHEN** the `query` tool is called with a list of stages whose second stage names a measure `bad name`
- **THEN** the call fails with exactly one validation error, located at that stage and naming `bad name` as an invalid name, and the error text does not say the input should be a valid string or a valid dictionary

#### Scenario: A name still runs
- **WHEN** the `query` tool is called with a string
- **THEN** it is treated as a saved query-backed model's name, as before

#### Scenario: Unsupported JSON type
- **WHEN** the `query` tool is called with a number
- **THEN** the call fails with exactly one validation error

### Requirement: The query tool runs a SLayer SQL statement
The `query` tool SHALL take a SLayer SQL statement as its `sql` argument and run it through `execute_slayer_sql`
(`lang/entry-point`), with `parameters` bound to its positional placeholders (`lang/surfaces` › Positional values cross
JSON as scalars or typed values), `variables` to its `{name}` placeholders, and `conformance` `slayer` or `ossie`
(`lang/conformance`). `dry_run`, `explain`, `show_sql` and `format` SHALL shape the reply exactly as for a native query
(Requirement: Execution wrappers and output shaping), and `DESCRIBE <relation>` SHALL run as any statement does. A
refusal SHALL be the tool error whose text starts with the error's class name, such as `MeasureTypeError: `. The tool
SHALL observe the native queries the statement converts to for usage reporting, never the statement's text.

#### Scenario: A statement runs
- **WHEN** `query` is called with `sql="SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno ORDER BY deptno"`, in each `format`
- **THEN** the reply holds the columns `deptno` and `s` and the three department rows

#### Scenario: Parameters and variables
- **WHEN** `query` is called with `sql="SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE deptno = $1 AND sal > {s}"`, `parameters=[10]` and `variables={"s": 1500}`
- **THEN** the reply holds `n` = `2`

#### Scenario: The strict conformance
- **WHEN** `query` is called with `sql="SELECT deptno, sum_sal FROM scott_model.emp GROUP BY deptno"` and `conformance="ossie"`, and again without `conformance`
- **THEN** the first fails with a tool error starting `OssieL2RefusalError: `, and the second answers

#### Scenario: A dry run and DESCRIBE
- **WHEN** `query` is called with `sql="SELECT AGG(emp_count) AS n FROM scott_model.emp"` and `dry_run=true`, and with `sql="DESCRIBE scott_model.emp"`
- **THEN** the first replies with the generated SQL and no rows, and the second with the columns `column_name`, `data_type`, `comment` and a row per field of `emp`

#### Scenario: A typed refusal
- **WHEN** `query` is called with `sql="SELECT AGG(sal) FROM scott_model.emp"`
- **THEN** the call fails with a tool error starting `MeasureTypeError: `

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

### Requirement: The datasource narrows names in both forms
The `query` tool SHALL take `data_source`, the datasource names resolve in, and SHALL pass it to `execute` for a native
query and to `execute_slayer_sql` for a statement.

#### Scenario: A name two datasources share
- **WHEN** two datasources each hold a dataset `emp`, and `query` is called with `query={"population": "emp", "metrics": ["emp.emp_count"]}` and with `sql="SELECT AGG(emp_count) AS n FROM emp"`, each with and without `data_source` naming one of them
- **THEN** each call with `data_source` returns that datasource's count, and each without fails naming the ambiguity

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

### Requirement: A JSON reply's warnings carry their sentence and no empty field
In a `json` reply of the query tool, in both flavours and with `explain` or `dry_run`, each warning SHALL carry under
`message` the sentence the markdown reply prints for it, and SHALL omit every field whose value is null, an empty
string, an empty list or an empty map; `false` and `0` SHALL stay. For a warning kind that has a `message` field of its
own, the reply's `message` SHALL be that sentence. The markdown and csv replies, and the warnings a REST, CLI or Python
caller receives, SHALL be unchanged.

#### Scenario: An associated warning
- **WHEN** a statement whose reply carries an associated warning is answered with `format="json"`
- **THEN** the warning has `kind`, `metric`, `dimensions`, a non-empty `message` equal to its markdown sentence, and no `non_cell_keys`

#### Scenario: A truncation notice
- **WHEN** a result cut at the row cap, its total unknown, is answered with `format="json"`
- **THEN** its `truncated` warning has `returned_rows` and `message`, and neither `total_rows` nor `max_chars`

#### Scenario: Every warning kind
- **WHEN** each warning kind is serialized for a json reply
- **THEN** it has `kind`, a `message` equal to its sentence, and no null or empty field

#### Scenario: Zero and false stay
- **WHEN** a warning holds a field whose value is `0` or `false`
- **THEN** the reply keeps it

#### Scenario: Other doors are unchanged
- **WHEN** the same response is serialized by the REST API
- **THEN** each warning has exactly today's fields

### Requirement: The query tool reads a refused statement that has one reading
The `query` tool SHALL run its `sql` argument with `forgiving` on (`lang/entry-point`), in both flavours, on a run, a
dry run and an explain: a statement whose refusals carry a reading SHALL run as read, the reply carrying its `read_as`
warnings in the warnings of the chosen format (`lang/readings`). A statement still refused, and any statement under
`conformance="ossie"`, SHALL be the tool error every other door reports. A tool that stores a statement SHALL never
read it this way: the save SHALL be refused with the fix, storing nothing. REST, the CLI, the Python client and Flight
SQL SHALL NOT run a statement with `forgiving`: each SHALL refuse it. The Postgres wire reads it as
`facade/statements` requires.

The scenarios read the list model of `lang/readings`.

#### Scenario: A statement is read, in each flavour, mode and format
- **WHEN** `query` is called with `sql="SELECT e.value AS t, COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1 ORDER BY 1"` on a server of each flavour, run, with `dry_run=true` and with `explain=true`, in each `format`
- **THEN** each reply is the reply of the same statement reading `e`, plus one `read_as` warning with `written` `e.value` and `read_as` `e`

#### Scenario: Each reading runs on MCP
- **WHEN** `query` is called with `sql` set to `SELECT tier, SUM(orders.amount) AS s FROM customers GROUP BY 1`, to `SELECT UNNEST(tags) AS t, COUNT(*) AS n FROM customers GROUP BY 1`, to `SELECT e.value AS t, COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1` and to `SELECT buyer.name, COUNT(*) AS n FROM orders o CROSS JOIN products p GROUP BY 1`
- **THEN** each answers with rows and one `read_as` warning

#### Scenario: Warnings keep their order
- **WHEN** `query` is called with `sql="SELECT e.value AS t FROM customers CROSS JOIN UNNEST(tags) AS e"` and a row cap of 1
- **THEN** the reply holds one row, the truncation warning and the `read_as` warning

#### Scenario: A statement still refused
- **WHEN** `query` is called with `sql="SELECT e.value AS t, no_such FROM customers CROSS JOIN UNNEST(tags) AS e"`
- **THEN** it fails with the tool error starting `SlayerSqlColumnError: ` whose fix names `e`, the error REST reports for it

#### Scenario: The strict conformance
- **WHEN** `query` is called with `sql="SELECT buyer.name, COUNT(*) AS n FROM orders o CROSS JOIN products p GROUP BY 1"` and `conformance="ossie"`
- **THEN** it fails with the tool error starting `SlayerSqlColumnError: ` whose fix names `o.buyer.name`

#### Scenario: A save is never read
- **WHEN** on a server of each flavour a memory is saved with `linked_entities` set to `SELECT e.value AS t, COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1`, and a dataset is created with that statement as its query
- **THEN** each fails with the typed column error whose fix names `e`, and nothing is stored

#### Scenario: Every strict door refuses
- **WHEN** `SELECT tier, SUM(orders.amount) AS s FROM customers GROUP BY 1` runs through REST, the CLI, the Python client (local and remote) and Flight SQL
- **THEN** each fails with `DistinctDimensionValuesError` whose fix names `AGG(SUM(orders.amount))`
