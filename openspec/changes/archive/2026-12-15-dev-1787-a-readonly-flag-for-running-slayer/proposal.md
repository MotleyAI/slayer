## Why

Agents and BI tools that should only query need a server that cannot change the semantic layer. Today the only
option is filtering tools on the client side; a server-side flag removes the write surface itself and guarantees
the store is never written.

## What Changes

- `slayer serve` and `slayer mcp` take `--read-only-storage` (env `SLAYER_READ_ONLY_STORAGE`). With it the server
  serves only the read surface and writes nothing to the store `--storage` names.
- Combined with `--demo` or `--ingest-on-startup` (flag or env), the command is refused before any storage opens.
- REST registers no write route: a request to one is answered 404, or 405 where the path also serves a read; none
  is in the OpenAPI schema. Every route declares whether it writes; an unclassified route fails the app build.
- MCP (standalone and the copy mounted in REST) lists only the tools whose `readOnlyHint` is true; no server text,
  tool description or tool result names a tool that is not served.
- Opening a YAML or SQLite store read-only writes nothing; a missing store or one that needs an open-time migration
  is refused at startup, naming `slayer storage upgrade`.
- Reads persist nothing: lazily sampled values are held in memory for the process, help topics are served from the
  bundle without seeding, embeddings are never saved.
- A store opened read-only refuses every write primitive with `ReadOnlyStorageError`, in every backend and every
  view over it, so a missed write path fails loudly.
- `pg-serve` and `flight-serve` are unchanged: they already refuse write statements and never write to storage.

## Capabilities

### New Capabilities
- `cli/read-only-storage`: what a server started with `--read-only-storage` serves, refuses and never writes.

### Modified Capabilities
- `cli/commands`: `serve` and `mcp` take `--read-only-storage`.
- `mcp/tool-surface`: under read-only storage the tool set is the table's read-only rows.

## Impact

- Code: `slayer/cli.py`, `slayer/api/server.py`, `slayer/mcp/server.py`, `slayer/storage/` (base write guard,
  YAML/SQLite read-only open, sidecar reader), `slayer/engine/profiling.py` (process-held samples),
  `slayer/memories/help_seed.py` (bundled help view), `slayer/inspect/collection_render.py`, `slayer/core/errors.py`.
- APIs: `create_app(..., read_only_storage=...)`, `create_mcp_server(..., read_only_storage=...)`, a read-only open
  of the storage backends.
- Architecture: `architecture/index.yaml` `cli` touches gain `python.storage`, `python.engine`, `python.memories`.
- Docs: `docs/reference/cli.md`, `docs/reference/rest-api.md`, `docs/reference/mcp.md`, the getting-started pages.
