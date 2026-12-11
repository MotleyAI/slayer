## ADDED Requirements

### Requirement: A GraphQL request is a REST request span with GraphQL attributes
A GraphQL request SHALL open one REST request span with `slayer.surface=rest` and `slayer.operation=/graphql`. The span SHALL carry `graphql.operation.type` (`query`, `mutation` or `subscription`), the type of the operation that runs, as soon as the document is parsed, including for an operation that is then refused. When no operation can be chosen, the attribute SHALL NOT be set. When the body or the document is refused, whatever the status, the request span SHALL carry `error.type` set to the refusal's code (`INVALID_QUERY` or `PERSISTED_QUERY_NOT_SUPPORTED`), a body of another media type answered HTTP 415 included, and its status SHALL follow the REST request rule. An answer of HTTP 500 or above SHALL carry the status code as `error.type`, as "Errors are reported by class" states. An HTTP 405 answer SHALL carry no `error.type`. An error raised while a value is written, after its root field's span has ended, SHALL set `error.type=INTERNAL` on the request span. An execution result without `data`, because a query root field such as `_meta` failed, SHALL set `error.type=INTERNAL` on the request span. Because the operation name and the document are chosen by the client, `graphql.operation.name` and `graphql.document` SHALL be set only with the content capture; with the capture, `graphql.document` SHALL be set as soon as the body is read and the document passes the size limit, including for a document that does not parse; a document over the size limit SHALL NOT be recorded.

#### Scenario: Two root fields
- **WHEN** a GraphQL request with two dataset root fields runs
- **THEN** one `slayer.request` span has `slayer.operation=/graphql` and `graphql.operation.type=query`, two `slayer.graphql.root_field` spans are its children, and each has one `slayer.query` child

#### Scenario: Operation name and document need the capture
- **WHEN** a request `query Revenue { ... }` runs without the content capture, and again with `SLAYER_OTEL_CAPTURE_CONTENT=on`
- **THEN** the first span has neither `graphql.operation.name` nor `graphql.document`; the second has `graphql.operation.name=Revenue` and the document text

#### Scenario: A refused mutation
- **WHEN** a client posts `mutation { x }`, once with `Accept: application/graphql-response+json` and once with `Accept: application/json`
- **THEN** the answers are HTTP 400 and HTTP 200, and each request span has `graphql.operation.type=mutation` and `error.type=INVALID_QUERY`

#### Scenario: A value its type cannot represent
- **WHEN** a root field's `Float` field holds the text `secret-text`
- **THEN** the request span has `error.type=INTERNAL`, the root-field span keeps the status it had when it ended, and no span attribute or event contains `secret-text`

#### Scenario: No schema yet on the request span
- **WHEN** no schema was ever built and a request answers HTTP 503
- **THEN** the request span has status ERROR and `error.type=503`

#### Scenario: A document that does not parse
- **WHEN** a client posts `{ demo {` with `Accept: application/graphql-response+json` and `SLAYER_OTEL_CAPTURE_CONTENT=on`
- **THEN** the answer is HTTP 400 and the request span has `graphql.document` with that text and no `graphql.operation.type`

### Requirement: Each GraphQL root field has its own span
Each dataset root field of a GraphQL request SHALL open one `slayer.graphql.root_field` span as a child of the request span, carrying `slayer.graphql.root_field.path`, the field's schema path built from schema field names only (`demo.orders`), never from the client's alias. The field's `slayer.query` span SHALL be a child of the root-field span. A root field that fails before or during its query SHALL set status ERROR and `error.type` to its error code on its root-field span, whether it fails before any query runs or in the engine; the request span SHALL keep the REST request rule. A leaf value error found after the root-field span has ended SHALL be recorded on the request span only, as "A GraphQL request is a REST request span with GraphQL attributes" states, and SHALL NOT change the ended root-field span. The path SHALL be sent without the content capture. With the content capture, the root-field span SHALL also carry the client's alias, when the field has one, as `slayer.graphql.root_field.alias`, and `slayer.graphql.root_field.query`, the JSON of the query body the field ran, without its variables, whose `limit` is one more than the effective limit when the field passed no `limit`; without it, the attribute SHALL NOT be set. The body names no datasource, so a replay of it on `POST /query` reads the field's datasource only when the dataset name is unique across datasources, or when the field's datasource comes first in the datasource priority list.

#### Scenario: Two root fields are told apart
- **WHEN** a request without the content capture selects `demo { recent: orders { status } products { name } }`
- **THEN** the two root-field spans carry `slayer.graphql.root_field.path=demo.orders` and `slayer.graphql.root_field.path=demo.products`, and neither carries `recent`

#### Scenario: The alias needs the capture
- **WHEN** the same request runs with `SLAYER_OTEL_CAPTURE_CONTENT=on`
- **THEN** the `demo.orders` root-field span also carries `slayer.graphql.root_field.alias=recent`

#### Scenario: A refused field beside a field that runs
- **WHEN** a request selects `demo { ok: products { aggregate { count } } bad: orders(where: {status: {in: []}}) { status } }`, and `POST /query` refuses the same body for `orders`
- **THEN** the answer is HTTP 200, the `demo.orders` root-field span has status ERROR and `error.type=BAD_QUERY`, the `demo.products` root-field span has status UNSET and one `slayer.query` child, and the request span stays UNSET

#### Scenario: The translated query needs the capture
- **WHEN** `demo { orders(where: {status: {eq: "completed"}}) { aggregate { count } } }` runs without the content capture, and again with `SLAYER_OTEL_CAPTURE_CONTENT=on`
- **THEN** the first root-field span has no `slayer.graphql.root_field.query`; the second has it, `POST /query` accepts that JSON with the field's variables and, since `demo` is the only datasource with an `orders` dataset, returns the same rows, and the attribute does not contain `completed`

## MODIFIED Requirements

### Requirement: Errors are reported by class
A probe that raises SHALL set its span status to `ERROR` and SHALL set `error.type` to the exception class name. The exception SHALL propagate unchanged. Without the content capture, no exception message, exception event or stack trace SHALL be recorded. A surface that handles a failure and answers with an error SHALL mark its request span the same way: a REST response with status 500 or above, with `error.type` set to the status code, and a failed Postgres-facade query, with `error.type` set to the exception class. A GraphQL request span SHALL follow "A GraphQL request is a REST request span with GraphQL attributes" for `error.type` on an answer below 500, and SHALL carry the status code as `error.type` on an answer of 500 or above. A REST request span SHALL carry `http.response.status_code`.

#### Scenario: Unknown dataset
- **WHEN** a query names a dataset that does not exist
- **THEN** the `slayer.query` span has status `ERROR` and `error.type=DatasetNotFoundError`, and no `exception` event

#### Scenario: A GraphQL refusal answered 200
- **WHEN** a client posts `{ nonsense }` to `/graphql` with `Accept: application/json`
- **THEN** the answer is HTTP 200, and the request span has `error.type=INVALID_QUERY` and `http.response.status_code=200`
