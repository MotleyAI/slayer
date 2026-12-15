## Context

See proposal.md for the motivation. The write surface today:

- **REST** (`slayer/api/server.py` `create_app`): one FastAPI app with `@app.<verb>` closures. Pre-2.0 twins are
  copied by `_add_old_routes`, MCP is mounted at `/mcp`, and GraphQL (query-only, `slayer/graphql/route.py`) is
  attached.
- **MCP** (`slayer/mcp/server.py` `create_mcp_server`): every tool goes through `_tool_registrar`, which already
  refuses a tool without a title or all four hints. Nine tools are `readOnlyHint=true`.
- **Hidden writes:**
  - help seeding at REST/MCP startup (`seed_help_memories`);
  - lazy sample writes in `ensure_samples_fresh` via `update_field_sampled`, reached from `search` and non-compact
    `inspect`;
  - embedding saves on write paths and seeding;
  - backend constructors: YAML makedirs, layout and memories migrations, legacy renames, sidecar `CREATE TABLE`;
    SQLite schema migration, memories PK rebuild, `CREATE TABLE IF NOT EXISTS`.
- **Not writes:** loads never write back (storage arc42 §3.3.1), and GraphQL, pg-serve and Flight make no storage
  writes.

Applicable principles:

- From `system.arc42.md`: §3.5 async-first, §3.6 Pydantic only.
- From `python.storage.arc42.md`:
  - §3.2 "Access is a view": the read-only state composes with `AccessFilteredStorage` and `EngineStorage`
    unchanged, and code downstream of storage takes no caller context.
  - §3.3.1 "A load never writes": this change extends it to opening a store read-only.
- The import law: no new arrows. Surfaces → storage, engine, memories and memories → storage already exist.

## Goals / Non-Goals

**Goals:**
- One source of truth per surface for "this writes", and a fail-closed storage guard behind it, so the whole class
  "a write path the read-only mode missed" cannot persist anything.
- Read results identical to a writable server over the same store.

**Non-Goals:**
- `pg-serve` / `flight-serve` flags: they have no storage write path.
- Database-side read-only connections (done by DEV-2254).
- Per-user or per-role access control.
- Making custom (third-party) backends' own constructors write-free: the base write guard covers their writes, but
  their opening is their own.
- Rewriting the help topics' reference text per mode.

## Decisions

Decisions log; the tag says who took each.

1. **Flag `--read-only-storage`, env `SLAYER_READ_ONLY_STORAGE`.** Rejected names:
   - `--readonly` reads as database safety, which DEV-2254 already guarantees, and is ClickHouse's term in SLayer;
   - `--no-edit-models` undersells what is locked (datasources, priority, memories).
   
   (user)
2. **Only `serve` and `mcp` get the flag.** `pg-serve` and `flight-serve` already refuse write statements and never
   write to storage; their one write is `--demo`. This matches the reviewer comment on the issue. (default)
3. **`--read-only-storage` with `--demo` or `--ingest-on-startup` (flag or env) is refused**, rather than writing
   first and then serving read-only. The guarantee then holds for the whole process and on read-only mounts. A
   read-only demo takes two runs. (user)
4. **The spec attaches at `cli/read-only-storage`** (precedent: `cli/server-shutdown` specifies server-command
   behaviour in the `cli` group). The `cli` touches in `architecture/index.yaml` gain `python.storage`,
   `python.engine` and `python.memories`. (user)
5. **The env var sits beside the flag**, read by `_server_flags` like `SLAYER_INGEST_ON_STARTUP`. (default)
6. **Write surfaces are hidden, not refused.** REST leaves the route unregistered, so Starlette answers 405 or 404
   and OpenAPI omits it; MCP doesn't register the tool. (default, from the issue)
7. **One source of truth per surface:**
   - MCP keeps a tool iff its `readOnlyHint` is true, decided inside the registrar;
   - every REST route is registered through one helper that requires a writes/reads declaration, and the build
     fails on an undeclared route; `_add_old_routes` copies the declaration.
   
   No hand-kept second list. (default, structural)
8. **The write guard lives in `StorageBackend` itself, not in an outer wrapper.** A store opened read-only refuses
   at every write primitive:
   - the abstract and optional write hooks;
   - `_write_folder` and the pending-journal writes;
   - the raw-dict writes;
   - `update_field_sampled`, `save_embedding`, `delete_embeddings_for_canonical` and `_next_memory_seq`.
   
   `StorageBackend.__init_subclass__` applies the check to every subclass, the same mechanism that already wraps
   document reads. Every backend, every view over it (`EngineStorage`, `AccessFilteredStorage`, overlays) and every
   internal cascade (`delete_datasource` → memories and embeddings, `store_upgraded_model`,
   `_write_raw_if_unchanged`, `save_dataset_extensions`, `strip_dangling_entities_from_memories`) is covered.
   (codex)
9. **`ReadOnlyStorageError` is a SLayer error, not a `ValueError`**, so the existing `ValueError` → 400 handlers
   never swallow it. An app-level REST handler maps it to 403; MCP reports it as a tool error. On correct code paths
   it never fires. (default + codex)
10. **The flag is checked against `--demo` / `--ingest-on-startup` right after parsing**, before `_resolve_storage`
    or demo setup, so a refused start leaves the store untouched. (codex)
11. **YAML and SQLite take a read-only open mode at construction:**
    - a check finds a missing store, or one needing a layout or schema migration, without opening it for writing,
      and refuses with a message naming `slayer storage upgrade`;
    - no makedirs, migration, rename or `CREATE TABLE` runs;
    - SQLite opens with a read-only URI;
    - when `embeddings.db` is absent, no `SidecarEmbeddingStore` is built, and a non-creating reader answers "no
      embeddings".
    
    (default + codex)
12. **Lazily sampled values in read-only mode:**
    - stored samples are served;
    - a field without one is profiled as today;
    - the result is held in the engine's in-memory sample table, keyed by the dataset and field fingerprints, for
      the process lifetime (no TTL), and never saved;
    - the failure cache and breaker keep their TTL;
    - a sample stored later by another process wins.
    
    This is a third mode next to writable (persist) and session-policy (memory-only, stored hidden, 1 h TTL).
    (default; the no-TTL choice is (user))
13. **Help topics in read-only mode are served from the bundle**, through an in-memory memory view, not seeded:
    - memory reads (`get_memory_row`, the listing, `inspect`) and the search index see the bundled topics in place
      of the stored rows under their ids;
    - retired help ids read as absent;
    - nothing is persisted or embedded.
    
    The help call that the instructions name works on any store. (default + codex)
14. **Agent-facing text is chosen per mode before registration:**
    - the server description, the instructions, the `describe_datasource` description and its trailing ingest hint,
      the `set_datasource_priority` hint in ambiguity errors, and `inspect`'s empty-datasources message;
    - the budget check runs on the text actually served;
    - help topics keep their text.
    
    (default + codex)
15. **GraphQL is unchanged** (query-only), and usage-reporting files are outside the store. (default)
16. **Library API:** `create_app(..., read_only_storage=False)`, `create_mcp_server(..., read_only_storage=False)`;
    the CLI opens the store read-only and passes it in. (default)
17. **The no-write test snapshots the whole store tree:** every file and directory with bytes and mtimes, no new
    `.legacy`, SQLite `-journal`, `-wal` or `-shm` files, and the SQLite schema. (codex)

## Risks / Trade-offs

- [Each read-only process re-profiles unsampled fields after a restart, and each replica profiles on its own] →
  documented. Run `slayer datasources refresh-samples` on the writable store first to avoid it.
- [Search over help topics in read-only mode has no stored embeddings for bundled text that differs from the
  stored rows] → the lexical retriever still finds them. Embedding retrieval matches only rows whose stored embedding
  hash still matches.
- [The `__init_subclass__` guard must enumerate every write primitive; a primitive added later could be missed] →
  a test enumerates the storage interface's write operations and asserts each refuses; adding a write primitive
  without the guard fails it.
- [A store needing migration can't be served read-only until upgraded] → the error names `slayer storage upgrade`.
