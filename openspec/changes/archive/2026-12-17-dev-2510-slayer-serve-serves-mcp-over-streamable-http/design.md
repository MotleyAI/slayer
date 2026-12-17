## Context

`create_app` (`slayer/api/server.py`) builds one embedded MCP server and mounts `mcp.sse_app(host=host)` at `/mcp`,
so SSE lives at `GET /mcp/sse` + `POST /mcp/messages/`. `_UsageMiddleware` and `otel.RequestMiddleware` skip every
path equal to or under `/mcp` (`mounted=_MCP_MOUNT`); MCP calls are counted and traced by the MCP server itself
(`CountedMCPServer.call_tool`). Mounted sub-app lifespans do not run under FastAPI.

mcp SDK 2.3.0 facts (verified in `.venv`):
- `Server.streamable_http_app()` builds and stores ONE `StreamableHTTPSessionManager`, and returns a Starlette app
  whose own lifespan is `session_manager.run()`; its inner route defaults to `/mcp`.
- `StreamableHTTPSessionManager.run()` may be entered only once per instance; it enters the MCP server's lifespan
  once for the manager's lifetime (SSE enters it per connection) and cancels all sessions on exit.
- Both `sse_app` and `streamable_http_app` auto-build loopback `TransportSecuritySettings` only when `host` is exactly
  `127.0.0.1`, `localhost` or `::1`.

## Goals / Non-Goals

**Goals:**
- Streamable HTTP at `/mcp` and `/mcp/`, stateful, no redirect; SSE kept as a deprecated alias until 3.0.
- Counting, tracing and the bind-host check identical on both transports.
- A restartable app lifecycle with the session manager inside `create_app`'s lifespan.

**Non-Goals:**
- Streamable HTTP for standalone `slayer mcp` (stays stdio).
- A stateless or JSON-response mode (e.g. load-balanced deployments without sticky sessions).
- Any MCP tool argument or tool-list change (DEV-2695, DEV-2698 own those).

## Decisions

1. **URL layout** — Streamable HTTP at `/mcp` and `/mcp/`; SSE stays at `/mcp/sse` + `/mcp/messages/`. Alternatives
   (SSE moved, or Streamable HTTP at `/mcp/mcp`) break existing SSE client configs or give an odd URL. (default)
2. **Stateful sessions, streamed responses** — the SDK default; stateless mode would count a client per request in
   `_observe_session` and lose the readiness gate's progress notifications. (default)
3. **A fresh session manager per app start** — the SDK's `run()` is single-use, so `create_app` mounts a small
   dispatcher ASGI app; each lifespan builds a new `StreamableHTTPSessionManager` (same security settings the SDK
   would build for `host`) and a `StreamableHTTPASGIApp` over it, installs it in the dispatcher, and uninstalls it on
   exit; with none installed the dispatcher answers 503. (default; codex)
4. **Never enter the manager twice** — the SDK's `streamable_http_app()` sub-app is not built; only `create_app`'s
   lifespan calls `run()`, registered on its `AsyncExitStack` so engine cleanup and GraphQL stop still run when it
   fails. (codex)
5. **Both route scopes** — the dispatcher serves exact `/mcp` (an outer route, so `POST /mcp` is not redirected) and
   `/mcp/` (the mounted sub-app's `/`), for `POST`, `GET` and `DELETE`. (codex)
6. **SSE deprecation** — the shared removal marker (`slayer.core.deprecation`, `removal="3.0"`), pinned in
   `tests/test_law_removal_tripwire.py`, plus `Deprecation: true` on every `/mcp/sse` and `/mcp/messages/` response
   and one `Deprecated:` stderr line. Weighed against: no scheduled removal (breaks `compatibility/removal-tripwire`'s
   one-marker rule, lingers forever); a note in `initialize` instructions for SSE sessions (instructions are
   server-wide; the agent cannot act on transport advice). (user)
7. **Where the SSE signal lives** — `_DeprecationHeaderMiddleware` marks only deprecated `APIRoute`s, so the SSE
   sub-app gets its own ASGI wrapper: it appends `deprecation: true` at `http.response.start` for both SSE paths and
   calls `warn_deprecated(…, removal="3.0")` once per `GET /mcp/sse` connection. (codex)
8. **Stderr line once per process** — `deprecations_on_one_line` (wrapping every CLI command) shows each distinct
   text once, so `slayer serve` prints one line however many SSE connections arrive. (default)
9. **Bind-host check on every route** — the fresh manager gets the `TransportSecuritySettings` the SDK builds for a
   loopback `host`, plus the portless loopback hosts and origins its wildcard-port patterns miss; 421 scenarios cover
   exact `/mcp`, `/mcp/` and the SSE paths. (codex)
10. **Alignment with DEV-2695..2698** — end-to-end tests assert `query` is among the listed tools, never the exact
    list (DEV-2698 may add an `ai_context` edit tool; DEV-2695 changes dataset tool arguments); docs edits stay in the
    Transports section of `docs/reference/mcp.md`; the SSE deprecation follows the same 2.0-deprecation /
    3.0-tripwire pattern DEV-2695 uses; `mcp/tool-surface` is untouched. (user brief + default)
11. **Usage and OTel specs unchanged** — `usage-reporting/collection` and `otel/collection` already speak of "the
    mounted MCP endpoint" transport-agnostically; the per-transport counting and span scenarios live in
    `mcp/server-runtime`. (default)
12. **Lifecycle tests exercise live sessions** — shutdown is tested with an initialized session open (its stream
    ends, engines closed), restart by opening a new session on the restarted app, which only works with a recreated
    manager. (codex)

Principles that apply (`architecture/system.arc42.md` §3): 5 async-first, 6 Pydantic not dataclasses;
`python.usage_reporting` 1–3 (fail-silent, no user content or user-derived values); `python.otel` 2 and 5 (fail-silent,
observing changes nothing). All code stays in the `surfaces` bucket; `slayer.core.deprecation` is reached through the
existing `surfaces -> core` arrow — no model, arc42 or index edit. Specs stay where they attach today (`mcp` on
`surfaces`; `compatibility/removal-tripwire` unchanged in place).

## Risks / Trade-offs

- [Readiness gate entered once per manager run, not per connection] → under `slayer serve` the embedded server has no
  demo or startup ingest, so preparation is `ready` at once; a test pins that tool calls over Streamable HTTP are not
  held.
- [SDK private-ish surface: `StreamableHTTPSessionManager`, `StreamableHTTPASGIApp`, `TransportSecuritySettings`] →
  all are public module-level names in mcp 2.x; the declared range `>=2.3,<3` bounds them.
- [Stateful sessions need sticky routing behind a load balancer] → stated as a non-goal; SSE had the same constraint.
- [`_observe_session` keys the client by `context.session._connection`] → a counting test over Streamable HTTP pins one
  client count per session.
