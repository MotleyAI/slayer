## MODIFIED Requirements

### Requirement: Single polymorphic query argument

The MCP server SHALL expose exactly one query-execution tool, named `query`, which accepts a `query` argument holding a string, a single query object, or a list of query objects, a `sql` argument holding a SLayer SQL statement (exactly one of the two, Requirement: Exactly one of query and sql), plus only the execution-wrapper arguments `variables`, `parameters`, `data_source`, `refine`, `show_sql`, `dry_run`, `explain`, `format`, `conformance` (`slayer`, the default, or `ossie`, selecting the strict Ossie Layer 3 binding of `queries/ossie-l3-binding` for a native query and Ossie Layer 2 only for a statement) and `result_binding` (`json`, the default, or `sql`, selecting the strict binding's result binding). The tool's listed input schema SHALL hold the subset of these that the server's flavour advertises (`mcp/flavours` "A flavour advertises one query language and accepts both"); every one of them SHALL be accepted whatever the flavour. Per-field query arguments (`population`, `metrics`, `dimensions`, `filters`, `time_dimensions`, `order`, `limit`, `offset`, `whole_periods_only`, `to_many_handling`, `distinct_dimension_values`) SHALL NOT appear in the tool schema or be accepted, and no `query_nested` tool SHALL be registered.

#### Scenario: Tool schema exposes only the unified arguments

- **WHEN** an MCP client lists the tools of a server of each flavour
- **THEN** the `query` tool's input schema contains exactly the arguments that flavour advertises, none of them required, with `query` accepting string, object, and array forms in the `json` flavour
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

### Requirement: The query tool names SQL and its help topic
In the `sql` flavour, the `query` tool's description SHALL say that it takes a SLayer SQL statement as `sql` and
SHALL point at the help topic `help:sql_queries`, within its description budget (`mcp/tool-surface` › Tool
descriptions fit the client description budget). The topic SHALL say how `{name}` variables and `$N` / `?`
parameters differ, what each conformance accepts, what `DESCRIBE` returns, and the typed parameter form, and SHALL
be listed wherever the other help topics are listed, in both flavours.

#### Scenario: The topic is reachable
- **WHEN** an MCP client lists the tools of a SQL-flavour server and calls `inspect(reference="help:sql_queries", entity_type="help")`, and makes the same `inspect` call on a JSON-flavour server
- **THEN** the SQL flavour's `query` description names `sql` and `help:sql_queries`, and the topic returns in full on both servers
