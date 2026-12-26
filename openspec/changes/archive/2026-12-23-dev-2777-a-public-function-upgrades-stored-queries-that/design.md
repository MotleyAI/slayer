## Context

A memory's query upgrades on load in `StorageBackend._upgraded_memory` (`slayer/storage/base.py`): granularity renames
of the datasource it reads (`_memory_with_granularities_renamed`), custom bucket calls below Memory v9
(`rewrite_memory_doc` + `_custom_bucket_calls`), then `_converted_queries` (`_mig.migrate`, literal typing over
`_typed_queries`, `inline_extension_fields`, `_qualified_queries`). A query-backed dataset's `source_queries` take the same
`_converted_queries` from `_migrated_dataset`, with bucket calls rewritten at the dataset level. Gates come from the
stage's own version, else its document's (`_stage_below`, `_QUALIFIED_AT`, `UPGRADED_AT`). Version-less stored dicts
are stamped v1 (`migrations.stamp_stored`).

The first host, Storyline (DEV-2762), calls from two places: a sync worker thread through `engine.run_sync(...)`, where
the store is a dict-backed snapshot of loaded datasets and datasource configs (no raw-dict hooks, empty priority, no
memories, 1.8.4 hook names such as `get_model`); and an async path where the store is an `AccessFilteredStorage` over a
loop-bound SQLAlchemy `AsyncSession` store. A Storyline payload is one multi-stage query (later stages name earlier ones,
the last is the main query) and records no datasource; dataset names are unique per organisation, so a population names
one datasource.

Principles that apply: storage 3 / 3.1 (versioned persistence; a load never writes), storage 2 (access is a view:
inaccessible ≡ deleted), system 5 (async-first), 6 (Pydantic, no dataclasses), 8 (Mode B read and written only by
`core.syntax`; every text rewrite here reuses the existing rewrites). The spec delta attaches to the cross-cutting
`models` spec (`architecture/index.yaml`). No arc42 or `.c4` edit; no new import edge (`slayer.storage` →
`slayer.core.errors` exists).

## Goals / Non-Goals

**Goals:**
- One routine upgrades a stored stage list for memories, `upgrade_queries` and their callers, so the paths cannot drift.
- `upgrade_queries` works on any `StorageBackend` that reads loaded datasets, without raw hooks.

**Non-Goals:**
- No bulk rewrite of a host's tables; the host decides when to save the result.
- No sync twin (decision 2).
- `qualified_stored_queries` is not reimplemented on the new routine (decision 7).
- A stored `to_many_handling: "broadcast"` is dropped, as on load (decision 12).

## Decisions

1. **Input and result keyed by the host's id**, `Mapping[str, dict | list[dict]]` → `UpgradedQueries(queries: dict[str,
   dict | list[dict]], refused: list[Refusal])`, reusing `upgrade_datasets`' `Refusal(name, reason)`; the id labels the
   document in every conversion warning and error. Over positional input (holes in a list, a second refusal shape,
   warnings naming "query 3"). (user)
2. **Async only**: `async def upgrade_queries(...)`. A sync `run_sync` twin would read a loop-bound store on SLayer's
   bridge loop; Storyline bridges itself (`engine.run_sync(upgrade_queries(...))`) where it is sync. Over sync-only and
   both. (DEV-2762 session)
3. **A stage without `version` is read as version 1**, the `stamp_stored` rule of every stored dict; every returned stage
   carries the current version, so a saved result is never upgraded again. Storyline's 1.10 queries carry `version: 6`.
   (default; DEV-2762 session agreed)
4. **`data_source: str | None = None`.** With a name, every value reads only that datasource (+ spine); the call raises
   `DatasourceNotFoundError` up front when the store, as the caller sees it, holds no dataset there — an access-filtered
   view hiding all of them included (storage principle 2). Without one, each value is read as a memory's query with a
   population is: every datasource, the priority applied, which is what `engine.execute` infers; an unknown population or
   an undeterminable datasource refuses that id. Over a required name (Storyline records none) and over refusing every
   value of an empty datasource (Storyline wants one catchable per-call error). (DEV-2762 session; codex for the
   access-filtered precedence)
5. **A value may be a stage list**, upgraded as one list like stored `source_queries`: earlier stage names in scope, never
   stored-dataset lookups; a dict is a list of one. (DEV-2762 session)
6. **Raw stored dicts as input**, not validated `SlayerQuery` objects plus versions: validation loses extension fields and
   the stored spelling the gates read. (DEV-2762 session; default)
7. **`qualified_stored_queries` is deprecated**, keeping its exact semantics (version-less stage = current) and emitting a
   3.0 `FutureWarning` naming `upgrade_queries`; no delegation. Removal would break a public API in a minor release; no
   caller exists in SLayer or Storyline. (default; codex for "exact semantics")
8. **One stored-stage-list upgrade routine** factored out of `_upgraded_memory` (structural fix: two hand-agreeing paths
   otherwise). Per stage, in this order: granularity renames of the datasource it reads, gated by the stage's version
   (`gated(..., written=("SlayerQuery", v))`); custom bucket calls → `date_trunc` below SlayerQuery v11 (new
   `_CUSTOM_BUCKET_CALLS_BELOW["SlayerQuery"]`, keyed by `keys_for(entity="SlayerQuery", version=v)`); then
   `_converted_queries` (migrate, literal typing, inlining, qualification). Memory-only inputs stay with the memory: its
   datasource from entities (`_memory_upgrade_data_source`), its version for a version-less nested query, its own legacy
   and bucket gates. `upgrade_queries` supplies the stage's own versions and the datasource of decision 4. (default;
   codex for the per-stage bucket rewrite and the query-level rename)
9. **Gates from each stage's own version**: qualification below v17 (`_QUALIFIED_AT`), whole-day typing below v15
   (`UPGRADED_AT`), legacy-literal repair where qualification is pending (the stage rule of `_migrated_dataset`), bucket
   calls below v11, extension inlining by form (`holds_removed_forms`). v11 is the SlayerQuery version of the merge that
   introduced the bucket rewrite at SlayerModel 20 / Memory 9 (`5aa49de54`); a test pins v10 rewritten, v11 left.
   (default)
10. **Readers without raw dicts fall back to loaded objects** in the base class (structural fix: a store without raw
    access otherwise loses the whole-day reading and the renames silently, for memories too): `_stored_datasets` reads
    `dataset_in(loaded.model_dump(), LEGACY_KEYS)` where `_cached_raw_dataset_dict` gives `None`, skipping datasets in
    `_INLINING` so a dataset's own upgrade never re-enters it; a stored query's (a memory's or `upgrade_queries`')
    granularity renames read the loaded `DatasourceConfig` of each datasource it reads, through `get_datasource` only,
    where `_raw_datasource_dicts` is empty and the query is written below a rename gate; `list_datasources` is never
    called, so a backend building its datasources pays nothing for current documents (`storage/custom-backends`).
    (default; codex for the recursion guard; user for the scope)
11. **`DatasourceNotFoundError(SlayerError)`** in `slayer.core.errors`, carrying `.data_source`, message `datasource
    '<x>' holds no dataset in this store`. (codex)
12. **Warnings**: no stored-upgrade warning and no 3.0 deprecation (as `upgrade_datasets`); the conversion's own
    per-construct warnings (`SlayerExtensionFieldInlinedWarning`, untypable literals) are kept and name the id. A stored
    `to_many_handling: "broadcast"` is dropped as on load. (default; codex for the scope of "quiet"; DEV-2762 session
    accepted the drop)
13. **Docs**: `docs/upgrading/2.0.md` › Python API (`#stored-documents`), after `upgrade_datasets`: a paragraph and
    example (catching `DatasourceNotFoundError`), plus one line on the deprecation. **Tests**: the spec scenarios in the
    stored-upgrade suite; the integrator suite gains `tests/test_integrator_1x_stored_queries.py`, running a 1.x (v6)
    query set through the integrator's `ReadOnlyStorage`, through `AccessFilteredStorage` over a YAML store of the same
    documents (an access view lists memories, which `ReadOnlyStorage` refuses), and through a snapshot-style store of
    loaded datasets only. (default; user for the split)

## Risks / Trade-offs

- [Factoring `_upgraded_memory` changes memory loads] → the existing memory stored-upgrade tests stay as they are and must
  pass unchanged; scenario "The result equals a memory's load" pins equality.
- [The loaded-object fallback changes what stores without raw access read] → only where they read nothing today; stores
  with raw dicts keep the raw path.
- [v11 bucket gate derived from history] → pinned by a v10/v11 test.
