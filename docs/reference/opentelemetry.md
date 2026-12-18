# OpenTelemetry

SLayer can send traces, metrics and logs to OpenTelemetry (OTel). It sends them over OTLP, the OTel protocol, to a
collector or to any backend that accepts OTLP over HTTP. It is off by default.

You turn it on with environment variables. Then every query your agent runs shows up in your backend as a trace: the
tool it called, each step SLayer took, and the database call with its time and row count. Metrics give you durations
and counts for dashboards and alerts. No SQL text or data values leave SLayer unless you opt in.

```bash
pip install 'motley-slayer[otel]'
export SLAYER_OTEL=on
export OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318
slayer mcp
```

When your agent calls the MCP `query` tool, your backend gets this trace:

```text
slayer.request              slayer.surface=mcp, gen_ai.tool.name=query
└─ slayer.query             slayer.datasource.name=jaffle_shop
   ├─ slayer.query.normalize
   ├─ slayer.query.prepare
   │  └─ slayer.query.policy
   └─ slayer.query.run
      └─ slayer.db.execute  db.system.name=postgresql, db.namespace=shop
```

## What SLayer sends

- **Traces**: one span per request, per query, per query step and per database call.
- **Metrics**: durations of requests, queries, database calls and ingest runs, and counts of retries, cache hits and ingest results.
- **Logs**: SLayer's own log records, linked to the trace that wrote them.

All three go to the same backend unless you route them apart. The [reference](#reference) lists every name.

## Turn it on

Install the `otel` extra, as above. The `all` extra includes it. Then set `SLAYER_OTEL=on` and your backend's
address. This works for every `slayer` command: `slayer mcp`,
`slayer serve`, `slayer query`, `slayer ingest` and the rest. In Docker, pass the same variables with `-e`.

```bash
export SLAYER_OTEL=on
export OTEL_SERVICE_NAME=slayer
export OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318
export OTEL_EXPORTER_OTLP_HEADERS="Authorization=Bearer%20<token>"   # if your backend needs credentials
```

`OTEL_SDK_DISABLED=true` keeps OTel off, even with `SLAYER_OTEL=on`. `SLAYER_OTEL` accepts `on`, `1`, `true` or
`yes`. Any other value means off.

## Check the setup

`slayer otel status` shows what SLayer will do, without sending anything:

```text
$ slayer otel status
OTel is on (decided by: SLAYER_OTEL).
otel extra: installed
Service: slayer 2.3.0
traces:  otlp -> http://localhost:4318/v1/traces
metrics: otlp -> http://localhost:4318/v1/metrics
logs:    otlp -> http://localhost:4318/v1/logs
Headers: Authorization (values hidden)
Protocol: http/protobuf
Sampler: parentbased_always_on (default)
Content capture: off (SLAYER_OTEL_CAPTURE_CONTENT)
Log level: Python logging (OTEL_PYTHON_LOG_LEVEL not set)
```

`slayer otel test` checks that your backend accepts the data. It sends one empty request per signal, then one span
named `slayer.otel.test`. It exits with code 1 if an endpoint fails.

```text
$ slayer otel test
traces:  ok, HTTP 200  http://localhost:4318/v1/traces
metrics: ok, HTTP 200  http://localhost:4318/v1/metrics
logs:    ok, HTTP 200  http://localhost:4318/v1/logs
Test span: sent; search your backend for the span slayer.otel.test from service slayer.
All endpoints accepted OTLP.
```

A failure says why. `HTTP 401` means the backend rejected your credentials. `HTTP 404` usually means a wrong
endpoint path.

There is no `enable` or `disable` command. The environment variables are the only switch.

## Send to your backend

Set the endpoint, and the headers if your backend needs them. SLayer adds `/v1/traces`, `/v1/metrics` and `/v1/logs`
to the endpoint.

| Backend | `OTEL_EXPORTER_OTLP_ENDPOINT` | `OTEL_EXPORTER_OTLP_HEADERS` |
|---|---|---|
| OpenTelemetry Collector | `http://<host>:4318` | none |
| SigNoz, self-hosted | `http://<host>:4318` | none |
| Grafana `otel-lgtm` | `http://<host>:4318` | none |
| OpenObserve | `http://<host>:5080/api/<org>` | `Authorization=Basic%20<base64 of email:password>` |
| Honeycomb | `https://api.honeycomb.io` | `x-honeycomb-team=<api key>` |

To send one signal elsewhere, set its own endpoint, such as `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`. SLayer uses that URL
as given.

The repository has a ready example in `examples/otel`: SLayer, Postgres and OpenObserve, started with one
`docker compose` command.

## Sensitive data

By default, SLayer sends no SQL text, query variables, filter values, row values, exception messages, stack traces or
connection strings. Spans carry names, times, counts and error types. Log records leave as their message
templates, such as `Transient DB error on attempt %d, retrying in %.1fs: %s | sql: %s`, without the values.

To debug with full detail on your own backend, turn on content capture:

```bash
export SLAYER_OTEL_CAPTURE_CONTENT=on
```

It adds all of this at once:

- `db.query.text`, the SQL that ran, on database spans.
- An `exception` event, with the message and stack trace, on failed spans.
- Full log records: the formatted message, the `extra` fields, and the exception text.
- For [GraphQL](graphql.md#observability): the document, the operation name, and each root field's alias and query.

Metrics never carry content.

!!! warning
    Content holds the literal values of filters and of row-level-security policies, such as tenant ids. Database
    error messages often repeat SQL or values. Turn content capture on only for a backend that may store this data.

Captured SQL and stack traces can be long. `OTEL_ATTRIBUTE_VALUE_LENGTH_LIMIT`, such as `4096`, cuts long values.

## With `opentelemetry-instrument`

If you already run services under `opentelemetry-instrument`, keep it and also set `SLAYER_OTEL=on`. SLayer's traces
and metrics then go to the same backend as the rest, with the settings of `opentelemetry-instrument`.

```bash
SLAYER_OTEL=on opentelemetry-instrument slayer serve
```

In this mode, SLayer does not export logs itself. If you turn on log export in `opentelemetry-instrument`, it sends
every log record in full, with its values.

`opentelemetry-instrument` also decides how long a command waits for the backend at exit. If the backend is down,
`slayer query` can wait about 13 seconds before it exits. A small `OTEL_EXPORTER_OTLP_TIMEOUT`, such as `1`, shortens
this.

## In your own Python application

Library use never turns OTel on by itself. Configure your OTel providers as usual, then call `otel.instrument()`.
SLayer sends traces and metrics through your providers. Your logging setup decides what happens to SLayer's log records.

```python
from slayer import otel

otel.instrument()  # uses your global tracer and meter providers
otel.instrument(tracer_provider=my_tracer_provider, meter_provider=my_meter_provider, capture_content=True)
```

| Function | What it does |
|---|---|
| `otel.instrument(tracer_provider=None, meter_provider=None, capture_content=False)` | Starts sending spans and metrics. Without providers, it uses the global ones. |
| `otel.uninstrument()` | Stops sending them. |
| `otel.is_active()` | Returns `True` while SLayer is instrumented. |

## Reference

### Spans

| Span | What it covers |
|---|---|
| `slayer.request` | One call from MCP, REST, Flight SQL, the Postgres endpoint, or the CLI's `query`, `ingest` and `datasources create`. |
| `slayer.graphql.root_field` | One GraphQL root field. Its query span sits under it. |
| `slayer.query` | One query. |
| `slayer.query.normalize` | Reading and checking the query. |
| `slayer.query.prepare` | Building the SQL. |
| `slayer.query.policy` | Applying row-level security. |
| `slayer.query.run` | Running the SQL. |
| `slayer.query.cache.get`, `slayer.query.cache.put` | Reading and writing the result cache. |
| `slayer.db.execute` | One SQL statement on the database. |
| `slayer.db.explain` | One `EXPLAIN` on the database. |
| `slayer.db.metadata` | One catalog read. |
| `slayer.ingest` | One ingest run of a datasource. |
| `slayer.ingest.scan.schema`, `.merge`, `.drift`, `.embeddings` | The steps of an ingest run. |
| `slayer.otel.test` | The test span from `slayer otel test`. |

Database spans have kind `CLIENT`. Request spans from Flight SQL and the Postgres endpoint have kind `SERVER`. All others
are `INTERNAL`.

A failed span has status `ERROR`. A database retry adds a `slayer.db.retry` event to its span.

### Span attributes

| Attribute | Value |
|---|---|
| `slayer.surface` | `mcp`, `rest`, `cli`, `flight` or `pg`. On every request span. |
| `slayer.operation` | The tool, route or command, such as `query` or `/datasets/{name}`. |
| `mcp.method.name` | `tools/call`, on MCP requests. |
| `gen_ai.operation.name` | `execute_tool`, on MCP requests. |
| `gen_ai.tool.name` | The MCP tool your agent called, such as `query`. |
| `http.response.status_code` | The response status, on REST requests. |
| `graphql.operation.type` | `query`, `mutation` or `subscription`, on GraphQL requests. |
| `slayer.graphql.root_field.path` | The root field's schema path, such as `jaffle_shop.orders`. |
| `slayer.datasource.name`, `slayer.datasource.type` | The datasource from your configuration. |
| `slayer.query.rows` | The rows the query returned. |
| `slayer.query.dry_run`, `slayer.query.explain` | Whether the query was a dry run or an `EXPLAIN`. |
| `db.system.name` | The database type, such as `postgresql`. `other_sql` for types without a standard name, such as DuckDB. |
| `db.namespace` | The database name. |
| `server.address`, `server.port` | The database host and port. Never the credentials. |
| `db.response.returned_rows` | The rows the statement returned. |
| `slayer.ingest.datasets.added`, `.updated`, `.skipped` | Datasets the ingest run added, changed or left alone. |
| `slayer.ingest.drift.entries` | Schema changes the ingest run found. |
| `error.type` | The exception class, or the status code of a REST answer of 500 or above. |

Content capture adds `db.query.text`, `graphql.document`, `graphql.operation.name`, `slayer.graphql.root_field.alias`
and `slayer.graphql.root_field.query`.

Every signal carries the resource attributes `service.name`, default `slayer`, and `service.version`, the SLayer
version.

### Metrics

"datasource" means `slayer.datasource.name` and `slayer.datasource.type`.

| Metric | Type | Labels |
|---|---|---|
| `slayer.request.duration` | histogram, seconds | `slayer.surface`, `slayer.operation`, `error.type` |
| `slayer.query.duration` | histogram, seconds | datasource, `error.type` |
| `slayer.query.prepare.duration` | histogram, seconds | datasource, `error.type` |
| `db.client.operation.duration` | histogram, seconds | `db.system.name`, `db.namespace`, `server.address`, `server.port`, `slayer.datasource.name`, `error.type` |
| `slayer.ingest.duration` | histogram, seconds | datasource, `error.type` |
| `slayer.db.retries` | counter | datasource, `error.type` |
| `slayer.cache.lookups` | counter | datasource, `slayer.cache.hit` |
| `slayer.ingest.datasets` | counter | datasource, `slayer.ingest.change`: `added`, `updated` or `skipped` |
| `slayer.ingest.drift.entries` | counter | datasource |

Database durations use buckets from 1 ms to 10 s. Request and query durations go up to 2 minutes, and ingest up to
30 minutes. Metrics are cumulative. For a backend that needs delta values, set
`OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE=delta`.

### Logs

| What | Behaviour |
|---|---|
| Which records | Only SLayer's own loggers. Your application's and other libraries' logs are not sent. |
| Body | The message template, without its values. The full message with content capture. |
| Errors | The exception class, as `error.type`. |
| Trace link | Each record carries the trace and span ids of the request that wrote it. |
| Level | `slayer serve` and `slayer mcp` send INFO and above. Other commands send WARNING and above. `OTEL_PYTHON_LOG_LEVEL` changes it. |
| Terminal | Your terminal output does not change. |
| Off | `OTEL_LOGS_EXPORTER=none` stops log export. |

### Environment variables

| Variable | What it does |
|---|---|
| `SLAYER_OTEL` | `on` turns OTel on for `slayer` commands. |
| `SLAYER_OTEL_CAPTURE_CONTENT` | `on` also sends SQL text, exception text and full log records. |
| `OTEL_SDK_DISABLED` | `true` keeps OTel off. |
| `OTEL_SERVICE_NAME` | The service name. Default `slayer`. |
| `OTEL_RESOURCE_ATTRIBUTES` | Extra resource attributes, such as `deployment.environment.name=prod`. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | The backend's base URL. Default `http://localhost:4318`. |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`, `..._METRICS_...`, `..._LOGS_...` | A full URL for one signal. |
| `OTEL_EXPORTER_OTLP_HEADERS` | Headers such as credentials, as `key=value` pairs. A per-signal variable overrides it. |
| `OTEL_EXPORTER_OTLP_CERTIFICATE`, `..._CLIENT_CERTIFICATE`, `..._CLIENT_KEY` | Certificate files for HTTPS. |
| `OTEL_EXPORTER_OTLP_TIMEOUT` | Seconds per export request. Default 10. |
| `OTEL_EXPORTER_OTLP_COMPRESSION` | `gzip` or `deflate`. |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | Only `http/protobuf`. SLayer ignores `grpc`. |
| `OTEL_TRACES_EXPORTER`, `OTEL_METRICS_EXPORTER`, `OTEL_LOGS_EXPORTER` | `otlp` (default) or `none`. SLayer ignores `console`. |
| `OTEL_TRACES_SAMPLER`, `OTEL_TRACES_SAMPLER_ARG` | Sampling, such as `parentbased_traceidratio` and `0.1`. |
| `OTEL_METRIC_EXPORT_INTERVAL` | Milliseconds between metric exports. Default 60000. |
| `OTEL_BSP_SCHEDULE_DELAY`, `OTEL_BSP_MAX_EXPORT_BATCH_SIZE`, `OTEL_BSP_MAX_QUEUE_SIZE` | Span batching. Defaults 5000 ms, 512 spans, 2048 spans. |
| `OTEL_ATTRIBUTE_VALUE_LENGTH_LIMIT` | The longest attribute value. |
| `OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE` | `delta` for backends that need delta metrics. |
| `OTEL_PYTHON_LOG_LEVEL` | The level of SLayer's log records, such as `info` or `warning`. |

`slayer otel status` names every value SLayer ignores.

## Worth knowing

- **OTel never changes results.** Commands print the same output and exit the same way with OTel on or off.
- **Sending does not hold up a request.** SLayer sends the data in the background. Turned on, it adds a few percent
  to a query on a local database, and nothing you can see on a remote warehouse.
- **A short command can lose its last data.** At exit, SLayer waits at most 1 second for the backend.
- **A down backend never breaks SLayer.** You see the export errors on stderr, and your commands still work.
- **The endpoint is a base URL.** If it ends with `/v1/traces`, remove that part. SLayer adds it.

## See also

- [GraphQL](graphql.md#observability): what a GraphQL request records.
- [Usage reporting](usage-reporting.md): SLayer's anonymous usage counts, a separate switch.
- [Row-level security](../concepts/row-level-security.md): the policies that content capture can expose.
