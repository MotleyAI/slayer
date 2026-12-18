# mcp/query-tool Specification

## Purpose
Defines the MCP `query` tool's input contract — one polymorphic `query` argument mirroring the engine's accepted union (model name, single query json, or multi-stage list) — plus its execution-wrapper arguments and output shaping.

## Requirements

### Requirement: Single polymorphic query argument

The MCP server SHALL expose exactly one query-execution tool, named `query`, whose input schema consists of a required `query` argument accepting a string, a single query object, or a list of query objects, plus only the execution-wrapper arguments `variables`, `refine`, `show_sql`, `dry_run`, `explain`, `format`, `conformance` (`slayer`, the default, or `ossie-l3`, selecting the strict Ossie Layer 3 binding of `queries/ossie-l3-binding`) and `result_binding` (`json`, the default, or `sql`, selecting the strict binding's result binding). Per-field query arguments (`population`, `metrics`, `dimensions`, `filters`, `time_dimensions`, `order`, `limit`, `offset`, `whole_periods_only`, `to_many_handling`, `distinct_dimension_values`) SHALL NOT appear in the tool schema, and no `query_nested` tool SHALL be registered.

#### Scenario: Tool schema exposes only the unified arguments

- **WHEN** an MCP client lists the server's tools
- **THEN** the `query` tool's input schema contains exactly `query` (required), `variables`, `refine`, `show_sql`, `dry_run`, `explain`, `format`, `conformance` and `result_binding`, with `query` accepting string, object, and array forms
- **AND** no tool named `query_nested` is present

#### Scenario: The conformance argument selects the strict binding
- **WHEN** `query` is called with `conformance="ossie-l3"` and `query={"metrics": ["orders.total_revenue"], "limit": 10}`
- **THEN** the call fails with an error whose text starts with `OssieQueryError: E_INVALID_QUERY`, and the same call without `conformance` answers

#### Scenario: The result binding argument selects the SQL result binding
- **WHEN** `query` is called with `conformance="ossie-l3"`, `result_binding="sql"` and `query={"dimensions": ["customers.region"], "metrics": ["orders.total_amount", "returns.total_amount"]}`, in each `format`
- **THEN** the output's columns are `region`, `total_amount`, `total_amount` in order, each row's values in column order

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

The `query` tool SHALL treat a bare string as run-by-name execution of a query-backed model, with exactly the engine's string semantics: a query-backed model's backing query runs (honoring `variables`, and merging an optional `refine` into its final stage as the engine does); a stored model that is not query-backed SHALL raise the engine's error directing the caller to pass a query object with `population` instead. A `refine` passed with a query object or a list SHALL raise the engine's error that a refinement applies only to a saved query run by name.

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
- **THEN** an error states that a refinement applies only to a saved query run by name

### Requirement: Execution wrappers and output shaping

The `query` tool SHALL support, uniformly across all three input forms: `variables` (merged with precedence runtime > named-stage > outer-query > model query variables), `dry_run` (return generated SQL without executing, together with the run's warnings), `explain` (return SQL plus the query plan), `show_sql` (prefix results with the SQL), and `format` in {`markdown`, `json`, `csv`} case-insensitively — any other value SHALL be rejected with an error naming the valid options. When a result carries dimension/measure attribute metadata, the attributes SHALL be rendered machine-safely for the chosen format, regardless of input form: embedded inside the json payload, as leading `#` comment lines in csv, and as a prose footer (before any warnings) in markdown — never as trailing prose that would break `json.loads` or the csv column count. A dry run's warnings SHALL be rendered for the chosen format too: under json the reply SHALL be one object holding the SQL and, when any, the structured warnings; under csv each warning SHALL be a leading `#` comment line before the SQL; under markdown they SHALL follow the SQL as the warnings block.

#### Scenario: Dry run returns SQL only

- **WHEN** `query` is called with any valid `query` value and `dry_run=true`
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
