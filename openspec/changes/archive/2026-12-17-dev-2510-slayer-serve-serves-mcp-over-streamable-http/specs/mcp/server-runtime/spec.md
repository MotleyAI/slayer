## ADDED Requirements

### Requirement: slayer serve serves MCP over Streamable HTTP
The REST server SHALL serve its MCP server over the Streamable HTTP transport at `/mcp`, and at `/mcp/`, each
answering directly with no redirect. Sessions SHALL be stateful: the server assigns a session id at `initialize` and
the client sends it on every later request of the session; a `DELETE` with the session id ends the session.

#### Scenario: Client lists the tools and runs a query
- **WHEN** an MCP client connects over Streamable HTTP to `/mcp` of a running REST server whose datasource holds a dataset `orders`, initializes, lists the tools and calls `query` for `orders` with the metric `count(*)`
- **THEN** the tool list includes `query`, and the call returns the row count of `orders`

#### Scenario: Trailing slash
- **WHEN** an MCP client posts its `initialize` request to `/mcp/`
- **THEN** the server answers it directly with a session id, with no redirect

#### Scenario: Exact path without redirect
- **WHEN** an MCP client posts its `initialize` request to `/mcp`
- **THEN** the server answers it directly with a session id, with no redirect

#### Scenario: Session ends on DELETE
- **WHEN** a client deletes its session at `/mcp` and then posts a request with the same session id
- **THEN** the later request is refused as naming an unknown session

### Requirement: One MCP server on every transport
Both transports of the REST server SHALL serve the same embedded MCP server: the same server identity, the same tool
set (the read-only tool set under read-only storage) and the same save warnings. A tool call over either transport
SHALL be counted once under `mcp` and never under a REST route, and SHALL open one MCP request span and no REST
request span.

#### Scenario: Same tools on both transports
- **WHEN** one client lists the tools over Streamable HTTP and another over SSE, on the same REST server
- **THEN** the two tool lists are identical

#### Scenario: Read-only server on Streamable HTTP
- **WHEN** a client lists the tools over Streamable HTTP of a REST server started with read-only storage
- **THEN** the tool names are exactly the read-only rows of `mcp/tool-surface`'s annotation table

#### Scenario: Counted once over Streamable HTTP
- **WHEN** usage reporting is active and a client calls `query` over Streamable HTTP
- **THEN** the call is counted once under `mcp:query`, and no REST route is counted for any request of the session

#### Scenario: Counted once over SSE
- **WHEN** usage reporting is active and a client calls `query` over SSE
- **THEN** the call is counted once under `mcp:query`, and no REST route is counted for any request of the session

#### Scenario: One MCP span over Streamable HTTP
- **WHEN** OTel is on and a client calls `query` over Streamable HTTP
- **THEN** one `slayer.request` span has `slayer.surface=mcp` and `slayer.operation=query`, and no span has `slayer.surface=rest`

### Requirement: SSE is a deprecated alias
The REST server SHALL keep serving MCP over SSE at `GET /mcp/sse`, with client messages posted to `/mcp/messages/`,
until SLayer 3.0. Every response on those two paths SHALL carry the header `Deprecation: true`; no Streamable HTTP
response SHALL carry it. Each SSE connection SHALL emit a deprecation through the shared removal marker, with removal
version 3.0, naming the Streamable HTTP endpoint `/mcp` as the replacement; `slayer serve` SHALL print it as one
`Deprecated: …` line on stderr.

#### Scenario: SSE still connects
- **WHEN** an MCP client connects over SSE to `/mcp/sse`, initializes, lists the tools and calls `query`
- **THEN** the call returns rows, as over Streamable HTTP

#### Scenario: Deprecation header on SSE paths
- **WHEN** a client opens `/mcp/sse` and posts a message to `/mcp/messages/`
- **THEN** both responses carry `Deprecation: true`

#### Scenario: No deprecation header on Streamable HTTP
- **WHEN** a client posts its `initialize` request to `/mcp`
- **THEN** the response carries no `Deprecation` header

#### Scenario: One deprecation per SSE connection
- **WHEN** a client opens `/mcp/sse`
- **THEN** exactly one `FutureWarning` is recorded, naming SSE, `/mcp` and SLayer 3.0

#### Scenario: Printed once by slayer serve
- **WHEN** `slayer serve` runs and two clients connect over SSE
- **THEN** stderr carries the deprecation as exactly one `Deprecated: <message>` line

### Requirement: The MCP mount follows the app's lifecycle
Each start of the REST app SHALL run a new Streamable HTTP session manager for that run, beside the engines' cleanup
and the GraphQL schema lifecycle; stopping the app SHALL end every open Streamable HTTP session and close the
engines, each step running even when an earlier one fails. The same app object SHALL be startable again after it
stopped. A Streamable HTTP request that arrives while the app is not running SHALL be answered with HTTP 503.

#### Scenario: Shutdown ends open sessions
- **WHEN** a client holds an initialized Streamable HTTP session and the app stops
- **THEN** the session's open stream ends, and the engines are closed

#### Scenario: Restart on the same app
- **WHEN** an app is started, a client opens a Streamable HTTP session, the app is stopped and started again, and a client opens a new session and calls `query`
- **THEN** the call returns rows, and a request carrying the first run's session id is refused as naming an unknown session

#### Scenario: Not running
- **WHEN** a Streamable HTTP request reaches the app while no run is active
- **THEN** it is answered with HTTP 503

## RENAMED Requirements

- FROM: `### Requirement: SSE mount follows the bind host`
- TO: `### Requirement: MCP mount follows the bind host`

## MODIFIED Requirements

### Requirement: MCP mount follows the bind host
The MCP server mounted under the REST server SHALL, on both transports, refuse requests whose `Host` header is not a
loopback address with HTTP 421 when the server is bound to a loopback address (`127.0.0.1`, `localhost`, `::1`), and
SHALL NOT check the `Host` header when the server is bound to any other address. `slayer serve` SHALL apply its
`--host` value to the mounted MCP server.

#### Scenario: Non-loopback bind
- **WHEN** `slayer serve --host 0.0.0.0` runs and a client posts an MCP message with `Host: slayer.example.com:5143`
- **THEN** the request is not refused for its `Host` header

#### Scenario: Loopback bind
- **WHEN** the REST server is bound to `127.0.0.1` and a client posts an MCP message to `/mcp/messages/` with `Host: evil.example:5143`
- **THEN** the request is refused with HTTP 421

#### Scenario: Non-loopback bind over Streamable HTTP
- **WHEN** the REST server is bound to `0.0.0.0` and a client posts its `initialize` request to `/mcp` with `Host: slayer.example.com:5143`
- **THEN** the request is not refused for its `Host` header

#### Scenario: Loopback bind over Streamable HTTP
- **WHEN** the REST server is bound to `127.0.0.1` and a client posts its `initialize` request to `/mcp`, and another to `/mcp/`, each with `Host: evil.example:5143`
- **THEN** both requests are refused with HTTP 421
