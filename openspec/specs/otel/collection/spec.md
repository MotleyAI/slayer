# otel/collection Specification

## Purpose
Defines which spans, attributes, metrics and log records SLayer produces for OpenTelemetry, and what stays in the process unless content capture is on.

## Requirements

### Requirement: One request span per surface call
Each call on a surface SHALL open one span named `slayer.request`. It SHALL carry `slayer.surface` (`cli`, `rest`, `mcp`, `flight` or `pg`) and `slayer.operation`. The operation SHALL come from the fixed vocabulary that usage reporting uses, never from argument values. Flight SQL and the Postgres facade SHALL use `query`. Their request spans SHALL have kind `SERVER`, and other request spans kind `INTERNAL`.

#### Scenario: Span kinds
- **WHEN** request probes run for the surfaces `pg`, `flight` and `cli`
- **THEN** their spans have the kinds `SERVER`, `SERVER` and `INTERNAL`

### Requirement: Which CLI, Flight and Postgres calls open a request span
On the CLI, only `slayer query`, `slayer ingest` and `slayer datasources create` SHALL open a request span, with the command's usage token (`query`, `ingest`, `datasources.create`) as the operation. The other commands SHALL only count usage. In Flight SQL, each RPC that runs a query SHALL open one request span. This includes the schema query that `GetFlightInfo` and prepared statements run. A Postgres-facade metadata probe, such as `SHOW application_name`, runs no query. It SHALL open no request span, as usage reporting does not count it.

#### Scenario: CLI query
- **WHEN** `slayer query` runs
- **THEN** one `slayer.request` span has `slayer.surface=cli` and `slayer.operation=query`, and the `slayer.query` span is its child

#### Scenario: CLI datasource create with ingestion
- **WHEN** `slayer datasources create <url> --ingest` runs
- **THEN** one `slayer.request` span has `slayer.surface=cli` and `slayer.operation=datasources.create`, and the `slayer.ingest` span is its child

#### Scenario: Flight schema query
- **WHEN** a Flight SQL client calls `GetFlightInfo` for a query
- **THEN** the `slayer.query` span of the schema query is a child of a `slayer.request` span with `slayer.surface=flight`

### Requirement: REST requests are named by their route template
A REST request span SHALL use the route template as its operation. A path that matches no route SHALL be `other`. The MCP app that the REST server mounts SHALL NOT open a REST request span.

#### Scenario: REST query
- **WHEN** a client posts a query to `/query`
- **THEN** one `slayer.request` span has `slayer.surface=rest` and `slayer.operation=/query`, and the `slayer.query` span is its child

#### Scenario: Route template
- **WHEN** a client gets `/datasets/orders`
- **THEN** the request span has `slayer.operation=/datasets/{name}`

#### Scenario: Unknown path
- **WHEN** a client gets a path that matches no route
- **THEN** the request span has `slayer.operation=other`

### Requirement: MCP requests follow the OTel MCP conventions
An MCP tool call span SHALL carry the tool name as `slayer.operation` and `gen_ai.tool.name`. It SHALL also carry `mcp.method.name=tools/call` and `gen_ai.operation.name=execute_tool`. An unknown tool SHALL be named `other`.

#### Scenario: Tool call
- **WHEN** an MCP client calls the `query` tool
- **THEN** the request span has `slayer.operation=query`, `mcp.method.name=tools/call`, `gen_ai.operation.name=execute_tool` and `gen_ai.tool.name=query`

#### Scenario: Unknown tool
- **WHEN** an MCP client calls a tool that does not exist
- **THEN** the request span has `gen_ai.tool.name=other`

### Requirement: A query is one span tree
A query SHALL produce a `slayer.query` span with the children `slayer.query.normalize`, `slayer.query.prepare` and `slayer.query.run`; an EXPLAIN query has no `slayer.query.run`, and its database call is a child of `slayer.query`. The policy rewrite SHALL be `slayer.query.policy`. The result cache SHALL be `slayer.query.cache.get` and `slayer.query.cache.put`. Each database call SHALL be a child span: `slayer.db.execute`, `slayer.db.explain` or `slayer.db.metadata`.

#### Scenario: Query span tree
- **WHEN** a query runs on a SQLite datasource
- **THEN** `slayer.db.execute` is a child of `slayer.query.run`, and `slayer.query.run` is a child of `slayer.query`

#### Scenario: EXPLAIN query
- **WHEN** a query without a session policy runs with `explain=True` and without `dry_run=True`
- **THEN** exactly one database span exists, `slayer.db.explain`, a child of `slayer.query`, and no `slayer.query.run` span exists

### Requirement: A dry run runs no query
A dry run SHALL produce no `slayer.db.execute` or `slayer.db.explain` span. Without a session policy, it SHALL produce no `slayer.db.*` span. A column session policy can read the column catalog once, which produces a `slayer.db.metadata` span.

#### Scenario: Dry run
- **WHEN** a query without a session policy runs with `dry_run=True`
- **THEN** a `slayer.query` span exists, and no span name starts with `slayer.db.`

### Requirement: An ingest is one span tree with its outcome
Every surface call that ingests a datasource — `slayer ingest`, `slayer datasources create --ingest` (the demo included), the MCP `ingest_datasource` tool, the MCP `create_datasource` tool with auto-ingestion, REST `/ingest` and the startup ingest — SHALL produce exactly one `slayer.ingest` span per ingested datasource, with the children `slayer.ingest.scan.schema`, `slayer.ingest.merge`, `slayer.ingest.drift` and `slayer.ingest.embeddings`. The ingest span SHALL carry the datasource name and type and its outcome: `slayer.ingest.datasets.added`, `.updated`, `.skipped` and `slayer.ingest.drift.entries`. `.updated` SHALL count only the existing datasets with a reported change, not the unchanged ones. Each ingest span SHALL record one `slayer.ingest.duration` point and add its non-zero dataset counts to `slayer.ingest.datasets`.

#### Scenario: Ingest of one changed dataset
- **WHEN** an idempotent ingest updates one dataset
- **THEN** the `slayer.ingest` span has `slayer.ingest.datasets.updated=1`, and the four step spans are its children

#### Scenario: CLI create with ingestion
- **WHEN** `slayer datasources create <url> --ingest` creates a datasource whose database has three tables
- **THEN** exactly one `slayer.ingest` span exists, with `slayer.ingest.datasets.added=3`, the datasource name and type, and the four step spans as its children; `slayer.ingest.duration` has one point and `slayer.ingest.datasets` counts 3 with `slayer.ingest.change=added`

#### Scenario: MCP create with ingestion
- **WHEN** the MCP `create_datasource` tool creates a datasource with auto-ingestion over a database with three tables
- **THEN** exactly one `slayer.ingest` span exists, with `slayer.ingest.datasets.added=3`; `slayer.ingest.duration` has one point and `slayer.ingest.datasets` counts 3 with `slayer.ingest.change=added`

#### Scenario: slayer ingest exports one ingest span
- **WHEN** `slayer ingest` ingests one datasource
- **THEN** exactly one span is named `slayer.ingest`, and `slayer.ingest.duration` has one point

### Requirement: Spans nest under the caller's span
If a span is current at the call into SLayer, SLayer's top-level span SHALL be its child. SLayer's other spans keep the tree that the other requirements define.

#### Scenario: Nesting under a host span
- **WHEN** a host opens the span `host.handler` and runs a query inside it
- **THEN** `slayer.query` is a child of `host.handler`

### Requirement: Standard names keep their names, other names get the slayer prefix
An attribute that an OTel semantic convention defines SHALL keep its standard name: `error.type`, `db.*`, `server.*`, `mcp.*` and `gen_ai.*`. The standard metric `db.client.operation.duration` and the standard `exception` event SHALL also keep their names. Every other span, attribute, event and metric name SHALL start with `slayer.`.

#### Scenario: Exported names
- **WHEN** a probe sets `query.rows`, `error.type` and `db.system.name`
- **THEN** they are exported as `slayer.query.rows`, `error.type` and `db.system.name`

### Requirement: Database spans follow the OTel database conventions
Database spans SHALL have kind `CLIENT`. If these values are known, they SHALL carry `db.system.name`, `db.namespace`, `server.address`, `server.port` and `db.response.returned_rows`. `db.system.name` SHALL be a value from the OTel convention. A datasource type without a standard value SHALL be `other_sql`. Credentials SHALL never be an attribute.

#### Scenario: Database system names
- **WHEN** a database span runs for the datasource types `postgres`, `mssql` and `duckdb`
- **THEN** `db.system.name` is `postgresql`, `microsoft.sql_server` and `other_sql`

#### Scenario: SQLite query
- **WHEN** a query returns 2 rows from a SQLite datasource
- **THEN** the `slayer.db.execute` span has kind `CLIENT`, `db.system.name=sqlite` and `db.response.returned_rows=2`

### Requirement: Errors are reported by class
A probe that raises SHALL set its span status to `ERROR` and SHALL set `error.type` to the exception class name. The exception SHALL propagate unchanged. Without the content capture, no exception message, exception event or stack trace SHALL be recorded. A surface that handles a failure and answers with an error SHALL mark its request span the same way: a REST response with status 500 or above, with `error.type` set to the status code, and a failed Postgres-facade query, with `error.type` set to the exception class. A GraphQL request span SHALL follow "A GraphQL request is a REST request span with GraphQL attributes" for `error.type` on an answer below 500, and SHALL carry the status code as `error.type` on an answer of 500 or above. A REST request span SHALL carry `http.response.status_code`.

#### Scenario: Unknown dataset
- **WHEN** a query names a dataset that does not exist
- **THEN** the `slayer.query` span has status `ERROR` and `error.type=DatasetNotFoundError`, and no `exception` event

#### Scenario: A GraphQL refusal answered 200
- **WHEN** a client posts `{ nonsense }` to `/graphql` with `Accept: application/json`
- **THEN** the answer is HTTP 200, and the request span has `error.type=INVALID_QUERY` and `http.response.status_code=200`

### Requirement: Duration histograms in seconds
SLayer SHALL record durations in seconds. `db.client.operation.duration` SHALL use the buckets of the OTel database convention, from 1 ms to 10 s. `slayer.request.duration`, `slayer.query.duration` and `slayer.query.prepare.duration` SHALL use buckets from 1 ms to 2 minutes. `slayer.ingest.duration` SHALL use buckets from 0.1 s to 30 minutes.

#### Scenario: Query duration
- **WHEN** a query succeeds on the datasource `test` of type `sqlite`
- **THEN** `slayer.query.duration` records one value in seconds with the labels `slayer.datasource.name=test` and `slayer.datasource.type=sqlite`

#### Scenario: Failed query
- **WHEN** a query fails with `DatasetNotFoundError`
- **THEN** `slayer.query.duration` records one value labeled `error.type=DatasetNotFoundError`

### Requirement: Counters for retries, cache and ingest
SLayer SHALL count retried transient database errors in `slayer.db.retries`. It SHALL count result-cache lookups in `slayer.cache.lookups`, labeled with `slayer.cache.hit`. It SHALL count ingested datasets in `slayer.ingest.datasets`, labeled with `slayer.ingest.change` (`added`, `updated` or `skipped`). It SHALL count drift entries in `slayer.ingest.drift.entries`.

#### Scenario: Cache lookups
- **WHEN** the same cached query runs twice
- **THEN** `slayer.cache.lookups` counts one miss and one hit

#### Scenario: Retry
- **WHEN** the database client retries a transient error
- **THEN** the database span gets a `slayer.db.retry` event with `slayer.db.attempt` and `error.type`, and `slayer.db.retries` counts 1

### Requirement: Metric labels carry no captured text
Metric labels SHALL come only from the datasource name and type, the surface and operation, the database system, namespace and server, `error.type`, `slayer.cache.hit` and `slayer.ingest.change`. A label SHALL never carry SQL or exception text, also with the content capture.

#### Scenario: Content stays off metrics
- **WHEN** a query runs with `SLAYER_OTEL_CAPTURE_CONTENT=on`
- **THEN** no metric point has the label `db.query.text`

### Requirement: Content needs the content capture
Content capture is `SLAYER_OTEL_CAPTURE_CONTENT=on` for the `slayer` command, or `otel.instrument(capture_content=True)` for a library caller. Without it, no span, event, metric or log record SHALL carry SQL text, exception text or a value from the query, such as a filter literal. Counts, such as `db.response.returned_rows`, are not content. With it, database spans, `slayer.db.explain` included, SHALL carry `db.query.text`, and a failed span SHALL record an `exception` event.

#### Scenario: Default keeps content in the process
- **WHEN** a query with the filter `region = '<sentinel>'` runs without the content capture
- **THEN** no exported span, event or metric contains the sentinel, and no span has `db.query.text`

#### Scenario: Content capture sends the SQL
- **WHEN** the same query runs with `SLAYER_OTEL_CAPTURE_CONTENT=on`
- **THEN** the `slayer.db.execute` span has `db.query.text`

#### Scenario: Content capture sends the exception
- **WHEN** a query fails with `SLAYER_OTEL_CAPTURE_CONTENT=on`
- **THEN** the `slayer.query` span has one `exception` event, its `exception.message` contains the message, and its `exception.stacktrace` is not empty

#### Scenario: A failed statement keeps its text
- **WHEN** a statement fails with `SLAYER_OTEL_CAPTURE_CONTENT=on`
- **THEN** the `exception.message` is the message that the driver and SQLAlchemy render. It can include the statement, and SQLAlchemy can shorten long parameter values.

### Requirement: Only the slayer logger is exported
When SLayer configures OTel itself, it SHALL attach one log handler to the `slayer` logger only. Records from other loggers SHALL NOT be exported. An export error SHALL never reach the code that logged.

#### Scenario: Host loggers stay untouched
- **WHEN** the loggers `uvicorn.error` and root log a warning
- **THEN** no record is exported

### Requirement: Log records leave as templates
Without content capture, a record SHALL leave as its message template, with its logger name, level, code location and the current trace and span ids. Its arguments, `extra` fields, exception message and stack trace SHALL stay in the process. An exception SHALL leave as its class in `error.type`.

#### Scenario: Template only
- **WHEN** `slayer.pg_facade` logs `"pg facade: cannot translate %r: %s"` with a sentinel argument
- **THEN** the exported body is the template, and no exported field contains the sentinel

### Requirement: Full log records need the content capture
With `SLAYER_OTEL_CAPTURE_CONTENT=on`, the full record SHALL leave: the formatted message, the `extra` fields, and the exception message and stack trace.

#### Scenario: Retry warning by default
- **WHEN** the database client logs its retry warning, with the SQL as an argument, without the content capture
- **THEN** the exported body is the template, and no exported field contains the SQL

#### Scenario: Full record with the content capture
- **WHEN** a record with an exception is logged with `SLAYER_OTEL_CAPTURE_CONTENT=on`
- **THEN** the exported body contains the argument values, and the attributes contain `exception.stacktrace`

### Requirement: Log export keeps stderr output and the level
If the `slayer` logger has no handler on its path, SLayer SHALL also attach `logging.lastResort`, so stderr output stays. If `OTEL_PYTHON_LOG_LEVEL` names a known level, it SHALL set the level of the `slayer` logger. Detaching SHALL restore the previous level and remove every added handler.

#### Scenario: Level from OTEL_PYTHON_LOG_LEVEL
- **WHEN** `OTEL_PYTHON_LOG_LEVEL=debug` is set, and the handler is attached and then detached
- **THEN** the `slayer` logger has level DEBUG while attached, and its previous level after detach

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
