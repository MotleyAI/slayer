## Why

`slayer serve` mounts the MCP server at `/mcp` over SSE only. The MCP spec has replaced the SSE transport with
Streamable HTTP, and directories, server cards and newer clients expect a `streamable-http` remote.

## What Changes

- `slayer serve` serves MCP over Streamable HTTP at `/mcp` (and `/mcp/`, no redirect), with stateful sessions.
- SSE (`GET /mcp/sse`, `POST /mcp/messages/`) keeps working as a deprecated alias: its responses carry
  `Deprecation: true`, each SSE connection emits a deprecation through the shared removal marker (removal 3.0), and
  the 3.0 removal tripwire pins it.
- The loopback DNS-rebinding check, usage counting and OTel request spans apply to both transports alike.
- `create_app`'s lifespan runs a fresh Streamable HTTP session manager per app start, beside the engine and GraphQL
  schema lifecycle.
- Docs (`docs/getting-started/mcp.md`, `docs/reference/mcp.md`, README, `docs/getting-started/rest-api.md`,
  `docs/reference/cli.md`) show the Streamable HTTP URL and client config; SSE moves to a deprecated subsection.

## Capabilities

### New Capabilities

(none)

### Modified Capabilities

- `mcp/server-runtime`: adds Streamable HTTP at `/mcp`, one server on both transports, SSE as a deprecated alias and
  the mount's lifecycle; the bind-host requirement covers both transports.
- `compatibility/removal-tripwire`: the covered workarounds gain the MCP SSE transport of `slayer serve`.

## Impact

- Code: `slayer/api/server.py` (`create_app` mount and lifespan), a small Streamable HTTP dispatcher and SSE
  deprecation wrapper beside it; `tests/test_law_removal_tripwire.py` pin.
- No new dependency: mcp `>=2.3,<3` already ships the Streamable HTTP session manager.
- No architecture model change: everything stays in the `surfaces` bucket and reaches `slayer.core.deprecation`
  through the existing `surfaces -> core` arrow.
- Clients: existing SSE configs keep working; new configs use `http://<host>:5143/mcp` with transport `http`.
