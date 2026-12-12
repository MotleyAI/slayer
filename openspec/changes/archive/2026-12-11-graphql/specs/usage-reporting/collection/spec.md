## MODIFIED Requirements

### Requirement: Usage counters per surface
A usage report SHALL count actions per surface as `{ok, errors: {error_token: n}}`, keyed by a fixed token per action:
- CLI: one fixed token per leaf command, never built from argument values; argument-parse errors and help output are not counted; the `slayer usage-reporting` commands are not counted.
- MCP: one count per tool call, keyed by tool name.
- REST: one count per request, keyed by the matched route template; unmatched requests and mounts map to fixed tokens; requests to the mounted MCP endpoint are counted as MCP, not REST. A `GET /graphql` request, and a request to `/graphql` answered HTTP 405, is not counted. A `POST /graphql` request whose body is refused (another media type, a body over the size limit, or a body that is not a GraphQL request) is counted under `rest:/graphql` as failed with the token `invalid_query`, and one answered HTTP 503 because no schema exists is counted under `rest:/graphql` as failed with the token `internal`. A GraphQL request is counted under `rest:/graphql:introspection` when its operation, after `@skip` and `@include`, selects only `__schema`, `__type`, `__typename`, `_meta` and namespace fields that select nothing but `__typename`, so a namespace whose dataset root fields are all skipped counts here; every other GraphQL request is counted under `rest:/graphql`. A request whose document gives no operation to run (it does not parse, it holds no operation, it holds several and the request has no `operationName`, or `operationName` names none of them) is counted under `rest:/graphql`, whatever its operations select. A GraphQL request counts as failed when its document is refused or any of its dataset root fields failed, whatever its media type and status: a refused document with the token `invalid_query`, and a request with failed dataset root fields with the error token of the first failed dataset root field in document order. A GraphQL request whose execution result has no `data`, because a query root field failed, counts as failed with the token `internal`. GraphQL failures SHALL be counted under these error tokens: `invalid_query` (a refused body or document, whatever the status), `internal` (HTTP 503, an `INTERNAL` field or leaf error, or a failure at the query root), and `bad_query`, `schema_drift` and `database_error` (the dataset root field's code, lower-cased). A GraphQL request's token SHALL take precedence over the HTTP status class.
- Flight SQL: one count per executed query (data fetch); schema validation or prepared-statement creation alone is not counted.
- PostgreSQL wire: one count per executed statement, including each statement of a multi-statement message and each execution of a prepared statement; probe and catalog queries map to their own fixed token.

#### Scenario: CLI parse error not counted
- **WHEN** `slayer` is invoked with arguments that fail to parse
- **THEN** no usage counter changes

#### Scenario: Flight query counted once
- **WHEN** a Flight SQL client validates and then fetches one query
- **THEN** the `flight` query counter increments exactly once

#### Scenario: PG multi-statement message
- **WHEN** one PostgreSQL simple-query message holds two statements that both execute
- **THEN** the `pg` query counter increments by two

#### Scenario: Mounted MCP not counted as REST
- **WHEN** a tool call arrives over the MCP endpoint mounted on `slayer serve`
- **THEN** it is counted under `mcp` and not under any REST route

#### Scenario: GraphQL field error counts as failed
- **WHEN** a GraphQL request answers HTTP 200 and one of its dataset root fields failed because the database was unreachable
- **THEN** `rest:/graphql` gains one error under the token `database_error`, and its `ok` count does not change

#### Scenario: GraphQL introspection has its own key
- **WHEN** a GraphQL request that selects only `__schema`, `__type` or `_meta` succeeds
- **THEN** `rest:/graphql:introspection` counts it as `ok`, and `rest:/graphql` does not change

#### Scenario: A refused introspection counts as failed under its own key
- **WHEN** a GraphQL request that selects only `__schema` is refused because introspection is turned off
- **THEN** `rest:/graphql:introspection` gains one error, and `rest:/graphql` does not change

#### Scenario: An unknown root field counts as a query
- **WHEN** a GraphQL request selects `{ nonsense }` and is refused at validation
- **THEN** `rest:/graphql` gains one error, and `rest:/graphql:introspection` does not change

#### Scenario: A request that reads both counts as a query
- **WHEN** a GraphQL request selects `__schema` and a dataset root field, and succeeds
- **THEN** `rest:/graphql` counts it as `ok`, and `rest:/graphql:introspection` does not change

#### Scenario: A refused document fails under either media type
- **WHEN** a GraphQL request selects `{ nonsense }`, once with `Accept: application/json` and once with `Accept: application/graphql-response+json`
- **THEN** `rest:/graphql` gains two errors under the token `invalid_query`, its `ok` count does not change, and no first-query date is stored

#### Scenario: No operation can be chosen
- **WHEN** a GraphQL request sends a document that does not parse, and another sends two introspection operations with no `operationName`
- **THEN** `rest:/graphql` gains two errors under the token `invalid_query`, `rest:/graphql:introspection` does not change, and no first-query date is stored

#### Scenario: A body of another media type fails
- **WHEN** a client posts a GraphQL query to `/graphql` as `text/plain` and the answer is HTTP 415
- **THEN** `rest:/graphql` gains one error under the token `invalid_query`, and no first-query date is stored

#### Scenario: The GraphiQL page is not counted
- **WHEN** `slayer serve --graphiql` runs and a browser loads `GET /graphql`
- **THEN** no usage counter changes and no first-query date is stored

#### Scenario: A namespace that selects only __typename
- **WHEN** a GraphQL request `{ shop { __typename } }` succeeds
- **THEN** `rest:/graphql:introspection` counts it as `ok`, and no first-query date is stored

#### Scenario: A namespace whose dataset root fields are all skipped
- **WHEN** a GraphQL request `{ shop { orders @skip(if: true) { id } } }` succeeds
- **THEN** `rest:/graphql:introspection` counts it as `ok`, and no first-query date is stored

#### Scenario: The first failure in document order
- **WHEN** a GraphQL request has two dataset root fields, the first failing with `BAD_QUERY` and the second with `DATABASE_ERROR`, whichever finishes first
- **THEN** `rest:/graphql` gains one error under the token `bad_query`

#### Scenario: A request with no schema yet fails under internal
- **WHEN** no schema was ever built and a GraphQL request answers HTTP 503
- **THEN** `rest:/graphql` gains one error under the token `internal`, and no first-query date is stored

### Requirement: First successful query date
A usage report SHALL carry the date of the install's first successful query, or none. A query SHALL count when it succeeds on a query surface and is not a dry run. The query surfaces SHALL be the MCP `query` tool, `slayer query`, the REST `/query` route, a GraphQL request counted as `ok` under `rest:/graphql`, a Flight SQL query or a PostgreSQL-wire statement. Probes, catalog queries and requests counted under `rest:/graphql:introspection` SHALL NOT count. The date SHALL be stored with the install ID, set by the first counting query of the current install ID and not changed by later ones, and sent with every report of that install ID. Only a process started by the `slayer` CLI with usage reporting on SHALL set it.

#### Scenario: First successful query sets the date
- **WHEN** no date is stored and a `slayer query` succeeds
- **THEN** the stored date is today and the next report carries it

#### Scenario: Every query surface counts
- **WHEN** no date is stored and the first successful query arrives through MCP, the REST `/query` route, a GraphQL request, Flight SQL or the PostgreSQL wire
- **THEN** the date is set to today

#### Scenario: Failures, dry runs and probes do not count
- **WHEN** no date is stored and a query fails, a query runs as a dry run, or a Flight SQL or PostgreSQL probe succeeds
- **THEN** no date is stored

#### Scenario: GraphQL introspection does not count
- **WHEN** no date is stored and a GraphQL request that only introspects the schema succeeds
- **THEN** no date is stored, and `rest:/graphql:introspection` counts the request as `ok`

#### Scenario: Later queries keep the date
- **WHEN** a date is stored and a later query succeeds on another day
- **THEN** the stored date is unchanged

#### Scenario: Another process rotates the install ID
- **WHEN** a running server has seen the date stored, another process then rotates the install ID, and the server then runs a successful query
- **THEN** the date is stored again for the new install ID

#### Scenario: Library use stores nothing
- **WHEN** user code runs a successful query through the query engine without the `slayer` CLI
- **THEN** no date is stored
