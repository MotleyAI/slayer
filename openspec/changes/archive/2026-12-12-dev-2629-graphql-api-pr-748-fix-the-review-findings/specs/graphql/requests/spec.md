## MODIFIED Requirements

### Requirement: GraphQL over HTTP responses and error codes
The response media type SHALL be chosen from `application/graphql-response+json` and `application/json` by the request's `Accept` header under the rules of RFC 9110: media types compared without case, a quality of 0 meaning not acceptable, the higher quality winning, and `application/graphql-response+json` winning a tie. A missing `Accept`, `*/*`, or an `Accept` that allows neither type SHALL mean `application/json`. When the chosen type is `application/graphql-response+json`, a document that cannot be parsed or fails validation, including the limits, SHALL answer HTTP 400 with `errors` and no `data` key. When it is `application/json`, every request whose document is read SHALL answer HTTP 200, a refused document with `errors` and no `data` key. A body that is not a GraphQL request SHALL answer HTTP 400 in both cases. Once execution starts, the answer SHALL be HTTP 200 with `data`, and with `errors` when a field failed. When no schema can be built and none was built before, the answer SHALL be HTTP 503 with an `INTERNAL` error and a `Retry-After` header holding the seconds until the next build attempt. An execution result without `data` SHALL answer HTTP 200 with `data: null` and an `INTERNAL` error, the request span SHALL carry `error.type=INTERNAL`, and usage SHALL count the request as failed with `internal`. Every answer of `POST /graphql`, SHALL be a GraphQL response in the chosen media type; the 400, 415 and 503 answers SHALL hold `errors` and no `data`. The checks SHALL run in this order, and the first that fails SHALL give the answer: the method, the media type, the body size, the body shape, whether a schema is available, then the document. A refused document SHALL carry at most 10 validation errors, each with at most 5 `locations`. A failed root field SHALL be `null` in `data` and SHALL NOT affect the other root fields. Each error SHALL carry `message` and `extensions.code`; an error at a field SHALL also carry `path`, written with response keys (aliases), and `locations`; a request error SHALL carry no `path`. The codes SHALL be `INVALID_QUERY` (invalid GraphQL, a refused body key, a refused limit, a body that is not a GraphQL request, a body over the size limit, and another media type answered HTTP 415), `METHOD_NOT_ALLOWED` (the HTTP 405 answer of "GraphiQL page on request"), `PERSISTED_QUERY_NOT_SUPPORTED`, `SCHEMA_DRIFT` (the database no longer matches the model), `BAD_QUERY` (the engine refused the query, as `POST /query` answers it with HTTP 400 or 422), `DATABASE_ERROR` (the database failed, with `extensions.kind` naming the failure class as REST's `kind` does), and `INTERNAL` (anything else). A root field's exception SHALL be mapped in this order. `SchemaDriftError` SHALL be checked first and SHALL be `SCHEMA_DRIFT`. `SqlClientError` and SQLAlchemy errors SHALL be `DATABASE_ERROR`. `MissingDriverError`, `UnsupportedDriverError`, `ReadOnlyConnectionError` and `DatasourceFieldError` SHALL be `INTERNAL`. This mapping is GraphQL's own: `POST /query` answers these four with HTTP 400, and GraphQL reports them as `INTERNAL` because the caller cannot fix them. Every other `SlayerError`, `QueryInputError`, `UnknownKeyError` and any other `ValueError` SHALL be `BAD_QUERY`, as `POST /query` answers each of them with HTTP 400 or 422. Any other exception SHALL be `INTERNAL`. A `BAD_QUERY` or `SCHEMA_DRIFT` message SHALL name the error's class and the GraphQL path of the field, and SHALL hold the text `POST /query` gives for the same refusal (for `SCHEMA_DRIFT` its summary, never the database's own text), with each column alias and variable name written as the GraphQL path of the field or operand it stands for, by the rewrite that warnings use. A `ValueError` that is not one of SLayer's own error classes SHALL be answered the same way, with its text. A message SHALL never hold a column alias or a variable name of the translator. A `SCHEMA_DRIFT` error SHALL carry `extensions.datasets`, the datasets `POST /query` lists as drifted. A `DATABASE_ERROR` or `INTERNAL` error SHALL NOT carry the exception's text or any result value; the text SHALL go to the server log. A leaf value its field's type cannot represent SHALL make that leaf `null` with an `INTERNAL` error at its path, one error per such leaf; the server log SHALL hold one line per schema field within one root field, and these errors SHALL count as a failure of that root field. No server log line SHALL hold a result value, whatever the field's type: the log line for a value that could not be written SHALL name the field's path and its type and SHALL NOT hold GraphQL's own message for the value, and the GraphQL document SHALL NOT be logged. Engine warnings for a root field SHALL be listed under `extensions.warnings`, an object whose keys are the root field's response path joined with `.` (aliases used) and whose values are lists of warning objects with `kind`. A `truncated` warning SHALL be the `ResponseTruncationWarning` object that MCP sends at its row cap. Every other warning SHALL be REST's warning object, with each column alias and variable name written as the GraphQL path of the field or operand it stands for, and advice written in the query language replaced with GraphQL wording. A root field that fails SHALL still report its warnings.

#### Scenario: Media type follows Accept
- **WHEN** a client posts `mutation { x }` once with `Accept: application/graphql-response+json` and once with `Accept: application/json`
- **THEN** the first answer is HTTP 400 with media type `application/graphql-response+json`, the second HTTP 200 with `application/json`, and both hold one `INVALID_QUERY` error and no `data`

#### Scenario: Another content type
- **WHEN** a client posts a query as `application/x-www-form-urlencoded`
- **THEN** the answer is HTTP 415 with one `INVALID_QUERY` error, and no query runs

#### Scenario: The order of the checks
- **WHEN** no schema was ever built and the back-off has not passed, and a client posts a body that is not JSON as `text/plain`, then the same body as `application/json`, then `{ __typename }` as `application/json`
- **THEN** the answers are HTTP 415, HTTP 400 and HTTP 503, each with one error

#### Scenario: No schema yet
- **WHEN** the first schema build fails
- **THEN** the request answers HTTP 503 with a GraphQL response holding one `INTERNAL` error and a `Retry-After` header, and the server log has the failure

#### Scenario: One field fails, one succeeds
- **WHEN** one request selects `shop { orders { status } r: orders { status running } }`, where `running` (a cumulative metric) has no time granularity selected, so the engine refuses the second query
- **THEN** the answer is HTTP 200, `orders` has its objects, `r` is `null`, and `errors` has one entry with `BAD_QUERY` and the path `shop.r`, whose message names `TimeAxisError` and holds the explanation `POST /query` gives for the same body, with no `__slayer_`

#### Scenario: Database down
- **WHEN** the database is unreachable during a request
- **THEN** each affected root field is `null` with a `DATABASE_ERROR` error whose `extensions.kind` is `unavailable` and whose message names no host, credential or SQL text

#### Scenario: Schema drift
- **WHEN** the schema was built, the column behind `status` is then dropped from the table of `orders`, and a client selects `shop { orders { status } }`
- **THEN** `orders` is `null` with a `SCHEMA_DRIFT` error that names `shop.orders`, carries `extensions.datasets` listing the datasets `POST /query` lists as drifted for the same body, and holds no SQL text

#### Scenario: An execution result without data
- **WHEN** a request selects `_meta` and a dataset root field, and the resolver of `_meta` raises, so execution returns no `data`
- **THEN** the answer is HTTP 200 with `data: null` and one `INTERNAL` error, the request span has `error.type=INTERNAL`, and `rest:/graphql` gains one error under the token `internal`

#### Scenario: A failed root field keeps its warnings
- **WHEN** the engine returns a warning for a root field whose query then fails
- **THEN** the field is `null` with its error, and `extensions.warnings` still holds that field's warning

#### Scenario: Validation errors are capped
- **WHEN** a document selects 30 unknown fields, and selects the alias `x` 20 times, alternately as `id` and as `status`, under `Accept: application/graphql-response+json`
- **THEN** the answer is HTTP 400 with at most 10 errors, each with at most 5 `locations`

#### Scenario: A value the type cannot represent
- **WHEN** on SQLite, whose column type affinity lets a numeric column hold text, a `Float` field and a `Long` field each hold the text `secret-text`
- **THEN** each field is `null` with an `INTERNAL` error at its path whose message does not contain `secret-text`, the other fields of the same object keep their values, and no server log line contains `secret-text`

#### Scenario: Accept is read by its rules
- **WHEN** a client posts `mutation { x }` with `Accept: application/graphql-response+json;q=0, application/json`, then with `Accept: Application/GraphQL-Response+JSON`
- **THEN** the first answer is HTTP 200 with `application/json`, and the second HTTP 400 with `application/graphql-response+json`

#### Scenario: Warnings name GraphQL fields
- **WHEN** a client selects `shop { orders { id customers { aggregate { count } } } }` and the engine returns an `associated` warning
- **THEN** `extensions.warnings["shop.orders"]` holds one `associated` warning whose `metric` is `customers.aggregate.count` and whose `dimensions` are `["id"]`, and no part of the response contains `__slayer_`

#### Scenario: Engine text stays in the log
- **WHEN** the engine raises an exception that is not a `ValueError`, such as a `RuntimeError`, with the text `SELECT secret`
- **THEN** the root field is `null` with an `INTERNAL` error whose message does not contain `SELECT secret`, and the server log has the text

#### Scenario: A plain value error
- **WHEN** the shared query function raises a `ValueError` that is not a `SlayerError`, with the text `no such thing as x`
- **THEN** the root field is `null` with a `BAD_QUERY` error whose message names the field's path and holds `no such thing as x`, as `POST /query` answers the same body with HTTP 400 and that text

#### Scenario: A malformed time operand explains itself
- **WHEN** a client filters `ordered_at: {value: {eq: "2025-13-45"}}`
- **THEN** the root field is `null` with a `BAD_QUERY` error whose message names `TimeLiteralError` and the root field's path `shop.orders`, and holds REST's text `'2025-13-45' is not a time point`, which names the field `ordered_at`, and no `__slayer_w`

#### Scenario: One error per field
- **WHEN** a `Float` field of one root field holds a value it cannot represent in 100 rows
- **THEN** `errors` holds 100 `INTERNAL` errors, one at each row's path, the server log holds one line for that field, and the request counts as failed

#### Scenario: A where nested too deeply explains itself
- **WHEN** a client sends a `where` whose written filter is nested past the query language's nesting limit
- **THEN** the root field is `null` with a `BAD_QUERY` error whose message holds the text `POST /query` gives for the same filter

#### Scenario: A text or boolean value the type cannot represent
- **WHEN** on SQLite a `String` field holds the bytes `SECRET1` and a `Boolean` field holds the text `SSN-123-45-6789`
- **THEN** each field is `null` with an `INTERNAL` error at its path, and no error message and no server log line contains `SECRET1` or `SSN-123-45-6789`

#### Scenario: A statement that times out
- **WHEN** a root field's statement is cancelled at the statement timeout
- **THEN** the root field is `null` with a `DATABASE_ERROR` error whose `extensions.kind` is `timeout`

## ADDED Requirements

### Requirement: The translator never reads a member by an alias
Every `order` key of a root field's query, a client's `orderBy` entry and a tie-breaker alike, SHALL be the qualified text of the member it orders by, as the query language's writer writes it; a column alias SHALL be only a result key, and every query variable the translator adds SHALL start with `__slayer_`. A dataset member of any name SHALL therefore be selected, filtered and ordered as `POST /query` selects, filters and orders it, whatever other members are selected beside it. With the content capture, `slayer.graphql.root_field.query` SHALL carry these keys and aliases.

#### Scenario: A field named like an old alias
- **WHEN** dataset `t` has the fields `id` and `_d1` with the rows (1, 30), (2, 20) and (3, 10), and a client selects `ds { t(orderBy: [{id: DESC}]) { _d1 id } }`, then the same with `id: ASC`
- **THEN** the ids come back as 3, 2, 1 and then as 1, 2, 3, and `extensions` holds no warning

#### Scenario: A field named like an old metric alias
- **WHEN** dataset `t` has the field `_m0` and the saved metric `total` (`sum(_m0)`), and a client selects `ds { t(orderBy: [{total: DESC}]) { id total } }`, then filters `where: {_m0: {gt: 5}}`
- **THEN** each answer equals the answer of `POST /query` for the same question

#### Scenario: A tie-breaker named like a field
- **WHEN** dataset `t` has the fields `id` and `_d1` with the rows (3, 10), (2, 10) and (1, 30), and a client selects `ds { t(orderBy: [{_d1: ASC}]) { _d1 id } }`
- **THEN** the ids come back as 2, 3, 1, and `extensions` holds no warning

### Requirement: A where is bounded
Before any query runs, a request SHALL be refused with `INVALID_QUERY`, naming the dataset root field's response path and the limit, when one `in`, `notIn`, or list `eq` or `ne` operand of that root field's `where` holds more elements than the maximum list size, or when the `where` holds more conditions than the maximum. A condition SHALL be one operator on one member. Each element of an `in` or `notIn` list on a `Date`, `DateTime`, `DateTimeTz` or `LocalTime` field, or on a granularity of one, SHALL count as one condition, because each is written to the filter as a value of its own. Both SHALL be counted per dataset root field, on the variables as GraphQL coerces them, so a `where` passed as a variable is counted as one written in the document. The defaults SHALL be 1,000 list elements and 100 conditions, set by `SLAYER_GRAPHQL_MAX_LIST_VALUES` and `SLAYER_GRAPHQL_MAX_WHERE_CONDITIONS`. Each SHALL be a positive integer no larger than 2,147,483,647, and an invalid value SHALL fail the server at startup with a message naming the variable.

#### Scenario: A list at the maximum
- **WHEN** a client filters `id: {in: [...]}` with 1,000 integers
- **THEN** the query runs

#### Scenario: A list over the maximum
- **WHEN** a client filters `id: {in: [...]}` with 1,001 integers, written in the document and then passed as a variable
- **THEN** each request is refused with `INVALID_QUERY` naming `shop.orders` and the list maximum, and no query runs

#### Scenario: Too many conditions
- **WHEN** a client sends `or: [...]` with 101 entries of `{id: {eq: n}}`
- **THEN** the request is refused with `INVALID_QUERY` naming `shop.orders` and the condition maximum, and no query runs

#### Scenario: A time list counts each element
- **WHEN** a client filters `ordered_at: {value: {in: [...]}}` with 101 time strings, then with 100
- **THEN** the first request is refused with `INVALID_QUERY` naming the condition maximum, and the second runs

#### Scenario: Each root field is counted alone
- **WHEN** one request has two dataset root fields whose `where` each holds 60 conditions
- **THEN** both run

#### Scenario: A setting that is not a positive integer
- **WHEN** the server starts with `SLAYER_GRAPHQL_MAX_LIST_VALUES=0`
- **THEN** startup fails with a message naming `SLAYER_GRAPHQL_MAX_LIST_VALUES`

### Requirement: A request's work does not block the server
While a GraphQL request's body is decoded, its document parsed and validated, its root fields translated, its rows shaped, its result completed and its response encoded, the server SHALL answer other requests. This SHALL hold for an introspection operation as for one that runs queries. Only waiting, for the body, for the schema and for each root field's query, SHALL happen on the server's event loop.

#### Scenario: Slow completion does not stall the server
- **WHEN** writing one value of a result is made to take 300 milliseconds of processor time, for an introspection operation and then for a dataset root field, while a second task wakes every 10 milliseconds on the server's event loop
- **THEN** in both cases no two wake-ups of that task are more than 100 milliseconds apart

#### Scenario: Request steps run off the event loop
- **WHEN** a request that selects one dataset root field and `__schema` is answered
- **THEN** its document was parsed, validated and translated, its rows were shaped and its response was encoded on a thread other than the event loop's
