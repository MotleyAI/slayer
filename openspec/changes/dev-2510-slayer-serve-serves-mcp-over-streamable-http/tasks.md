## 1. Tests (pr-tests)

- [x] 1.1 End-to-end Streamable HTTP test with the SDK's own client against an in-process app (uvicorn on a free port or an httpx ASGI transport that streams): initialize, list tools (assert `query` is among them — never the exact list, DEV-2695/2698 change it), call `query` on `orders` with `count(*)`, get the row count; verify it fails before the implementation
- [x] 1.2 Same end-to-end flow over SSE (`/mcp/sse`) still returns rows; same tool list as over Streamable HTTP
- [x] 1.3 `POST /mcp` and `POST /mcp/` each answer `initialize` directly with an `mcp-session-id` (no 3xx); `DELETE` with the session id ends it and a later request with that id is refused
- [x] 1.4 `Deprecation: true` on `/mcp/sse` and `/mcp/messages/` responses; absent on `/mcp` responses
- [x] 1.5 One `FutureWarning` per `GET /mcp/sse` connection naming SSE, `/mcp` and SLayer 3.0; under the CLI's `deprecations_on_one_line`, two SSE connections give exactly one `Deprecated:` stderr line
- [x] 1.6 Tripwire: pin the SSE marker site in `tests/test_law_removal_tripwire.py` `PINNED` at `"3.0"`; patched-to-3.0.0 run names it
- [x] 1.7 Bind host: loopback bind refuses `Host: evil.example:5143` with 421 on exact `/mcp`, `/mcp/` and `/mcp/messages/`; `0.0.0.0` bind does not refuse `Host: slayer.example.com:5143` on `/mcp`
- [x] 1.8 Counting: with usage reporting active, a `query` call over each transport counts once under `mcp:query`, no `rest:*` count for any request of the session, and the client is counted once per Streamable HTTP session (extend `tests/test_usage_reporting_counting.py`)
- [x] 1.9 OTel: a `query` call over Streamable HTTP opens one `slayer.request` span with `slayer.surface=mcp`, `slayer.operation=query`, and no `rest` span (extend `tests/test_otel_scope.py`)
- [x] 1.10 Read-only server: tools listed over Streamable HTTP are exactly the read-only rows of `mcp/tool-surface`
- [x] 1.11 Lifecycle: shutdown with an initialized Streamable HTTP session open ends its stream and closes both engines (`aclose` before `close`); restart of the same app object serves a new session whose `query` returns rows, and the first run's session id is refused; a Streamable HTTP request with no run active gets 503
- [x] 1.12 Readiness: a tool call over Streamable HTTP under `slayer serve`'s embedded server is not held by `StartupPreparation`

## 2. Implementation (pr-implement)

- [x] 2.1 In `slayer/api/server.py`: a Streamable HTTP dispatcher ASGI app (503 when no handler installed) served at exact `/mcp` (outer route, all methods) and as `/` of the `/mcp` mount; verify 1.1, 1.3
- [x] 2.2 Build per lifespan a `StreamableHTTPSessionManager` (stateful, streamed responses, the `TransportSecuritySettings` the SDK builds for a loopback `host`, none otherwise) and a `StreamableHTTPASGIApp`; enter `run()` on the lifespan's `AsyncExitStack` beside engine cleanup and `live_schema`; never build the SDK's `streamable_http_app()` sub-app; verify 1.7, 1.11, 1.12
- [x] 2.3 Mount SSE (`mcp.sse_app(host=host)`) under the same `/mcp` sub-app at `/sse` + `/messages/` behind an ASGI wrapper adding `deprecation: true` at response start and calling `warn_deprecated(…, removal="3.0")` per `GET /mcp/sse`; verify 1.2, 1.4, 1.5, 1.6
- [x] 2.4 Keep `_UsageMiddleware` / `otel.RequestMiddleware` `mounted=_MCP_MOUNT` covering exact `/mcp` and everything under it; verify 1.8, 1.9, 1.10
- [x] 2.5 Update the `create_app` docstring and the mount comment (concise)

## 3. Docs

- [x] 3.1 `docs/reference/mcp.md` Transports section only: Streamable HTTP (remote) subsection with `http://localhost:5143/mcp`, `mcpServers` JSON (`"type": "http"`, `"url"`), `claude mcp add --transport http slayer-remote http://localhost:5143/mcp`, bind-host note for `/mcp`; SSE as a "Deprecated" subsection (URL, `Deprecation` header, removal in 3.0); fix the "SSE/remote" pointer at the top
- [x] 3.2 `docs/getting-started/mcp.md` "Remote / shared server": Streamable HTTP URL and snippets; anchor to the new reference subsection
- [x] 3.3 README: Streamable HTTP URL and a `claude mcp add --transport http` snippet
- [x] 3.4 `docs/getting-started/rest-api.md` and `docs/reference/cli.md`: `/mcp` (Streamable HTTP), `/mcp/sse` deprecated
- [x] 3.5 Grep docs and README for `/mcp/sse`, `--transport sse` and "SSE" and update every remaining user-facing mention; `tests/test_doc_examples.py` stays green

## 4. Gates

- [ ] 4.1 Tests in the local scope (`la-affected-tests --base main` + the files above) pass; `poetry run ruff check slayer/ tests/`; `poetry run basedpyright` (no new errors vs baseline); `poetry run la-arch-check`; `openspec validate dev-2510-slayer-serve-serves-mcp-over-streamable-http --strict`
