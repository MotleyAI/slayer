## Context

See proposal.md for the motivation. Facts that shape the approach, measured on the comparison suite's dataset with the embedding channel off:

- The help topics are packaged files (`slayer/memories/help_content/*.md`) that `seed_help_memories` writes into the store as memories with ids `help.<topic>`. `BundledHelpStorage` fakes them for read-only stores. `inspect` never compacts a `help.*` memory.
- `SearchService._fuse_all_hits` fuses every retriever's memory ranking and entity ranking as separate lists. The best memory and the best entity both score 1/61, and memories win ties.
- The index uses tantivy's `en_stem` analyzer, which keeps stop words. For "which city does a customer live in", `probe.time_spine` scores 5.01 on "in" and "a" alone; `probe.customers.city` scores 4.90. All eight help topics match on stop words.
- With stop words dropped and one ranking, the same question returns `customers.city`, `orders_flat.city`, `customers`. With stop words dropped but per-kind lists, an unrelated note still takes the first place.
- `cypher_filter` without the graph extra is already reduced to a set of kinds (`kind_filter`); `kinds` is a direct door to that.
- Skills over MCP (SEP-2640) is an optional extension at Beta stage; the Python `mcp` SDK has not released its support. See DEV-2728.

Principles that apply: system 1–3 (package ownership, model truth, no new `#legacy` arrow), 5 (async-first), 6 (Pydantic, no dataclasses); storage 2 (access is a view), 3.1 (a load never writes), 3.2 (no newly reserved name without a migration: none is reserved here).

## Goals / Non-Goals

**Goals:**
- Help is one read-only kind with one carrier (the catalog), read the same way on MCP, REST, CLI and the Python client.
- Search returns hits by relevance across kinds and can be restricted by kind.
- Stores and integrations written against the earlier behaviour keep working until 3.0.

**Non-Goals:**
- The skills-over-MCP projection of the help kind (DEV-2728).
- A wider evaluation of the two fusion methods; this change only keeps both selectable.
- Removing `cypher_filter`, the label-only parser or the graph dependency (3.0).
- A persistent full-text index.
- A `Help` label in the search graph.

## Decisions

1. **Help is its own read-only kind, served from the package, out of memories and storage.** Weighed: keeping it as memories with a search exclusion. Taken because the exclusion would be one more special case on top of the existing ones. `(default)`
2. **Skills-over-MCP projection later, on the SDK's implementation.** Weighed: shipping it now, hand-written on the SDK's generic extension class. Filed as DEV-2728. `(user)`
3. **Old spelling `memory:help.<topic>` is deprecated until 3.0**, not refused. `(user)`
4. **`search` gains `kinds`; the default is every kind except `help`; `kinds` including `help` searches the topics; `inspect` also lists them.** Replaces an earlier answer that help would not be searchable at all. `(user)`
5. **With `kinds` unset, a help topic named in `entities` is not returned either**; the memories linked to it are, with a warning naming `kinds`. Weighed: named entities surfacing whatever their kind. One rule for the default was preferred. `(user)`
6. **`cypher_filter` is deprecated until 3.0.** Weighed: keeping it unchanged; narrowing it to the graph path. `(user)`
7. **One ranking per retriever by default, the per-kind interleave kept behind a flag** for later evaluation. `(user)`
8. **The flag is a `SearchService` constructor argument defaulting from `SLAYER_SEARCH_FUSION`**, the pattern of `SLAYER_EMBEDDING_MODEL`; not a per-call parameter, so agents never see it. `(default)`
9. **English stop-word filter in the lexical analyzer**, for the `text` and `synonyms` fields and for the question. Known consequence: a field whose name is only a stop word is not matched by that word in a question; exact canonical lookup is unaffected. `(default)`
10. **Host entry point: `seed_help_memories` stays as a deprecated form that sets a process default catalog**, not removed. The catalog argument on the surface factories is the documented way. `(user)`
11. **The other names of `slayer.memories.help_seed`, `with_bundled_help` and `_seed_help` also stay as deprecated forms**, following decision 10. `(default)`
12. **Old help rows read as deleted; `slayer storage upgrade` deletes them; no delete at load** (storage 3.1). The view that hides them lives in `slayer.memories` and is applied by the surfaces, so `slayer.storage` does not import `slayer.help`. `(default)`
13. **No reserved `help.` memory-id prefix**: a user memory named `help.something` that is not a catalog topic stays a memory. `(default)`
14. **Model edit.** `(user, approved wording)`:
    ```
    help = node 'Help topics' {
      metadata {
        package 'slayer.help'
        specs ['help']
      }
    }
    ```
    ```
    surfaces -> help
    search -> help
    memories -> help
    help -> core
    ```
    The diagram embedded in `architecture/system.arc42.md` is regenerated; `architecture/views.c4` changes only if validation requires the node in a view. If the measured imports need a different relation, the exact change goes back to the user first.
15. **Help embeddings live in a disk cache under `$XDG_CACHE_HOME/slayer/`**, keyed by embedding model and text hash, with an in-memory fallback; shared by host topics. Weighed: in memory only; in the store's embedding table. `(user)`
16. **`help:` ids are entities**: resolvable, linkable from memories, live while the catalog holds the topic. `(user)`
17. **`kinds` together with `cypher_filter` intersect.** `(default)`
18. **Help is excluded under a `datasource` filter**, as untagged memories are, with a warning. `(default)`
19. **The no-input fallback needs `memory` among the kinds**; otherwise an empty result with a warning. `(default)`
20. **`kinds` reads the pre-2.0 kind names with a deprecation warning**, because `compatibility/ossie-vocabulary` already requires it of "a kind filter". `(default)`
21. **A read-only server reads the cache but never writes it**; missing vectors stay in memory. Its guarantee of creating no file or directory comes first. `(codex)`
22. **A catalog given to a surface is held per instance and always wins over the process default**; a test runs two servers with different catalogs. `(codex)`
23. **Under a `cypher_filter` no help hit is returned**, with a warning when help was asked for; the graph has no help node. `(codex)`
24. **"One ranking per retriever" means over the documents that retriever scores**: full-text and embeddings score every kind in force, the entity-overlap channel scores memories only, named entities stay their own ranking. `(codex)`
25. **Tests added for the ranking invariants**: prefix stability under both methods, deterministic ties across kinds, exact canonical lookup, synonym weighting with stop words, stop-word sampled values. `(codex)`

## Risks / Trade-offs

- [The process default catalog is global state] → Only the deprecated seeding form sets it; an explicit catalog always wins; it goes at 3.0.
- [Lexical scores compare long notes with short field entries] → Measured on the probe dataset; the per-kind method stays selectable for evaluation.
- [A note that matches weakly can fall below the cap] → `kinds=['memory']` asks for notes alone.
- [Two processes may embed the same topic on a cold cache] → Same key and content; writes are atomic.
- [Stores keep old help rows until upgraded] → They read as deleted meanwhile; `slayer storage upgrade` removes them.
- [`architecture/model.c4` cannot name `slayer.help` before the package exists, and the change's `specs/help` folder is unmapped until it does] → `la-arch-check` passes only once the package, the model edit and the regenerated diagram land together; see tasks.md group 1.

## Migration Plan

- Stock servers and CLI: no action. Old help rows are ignored; `slayer storage upgrade` deletes them.
- Hosts: pass the catalog to the server factories. `seed_help_memories` keeps working with a warning until 3.0.
- Agents and prompts: `memory:help.<topic>` keeps resolving with a warning until 3.0.
- Rollback: reverting the change restores seeding; a store that was upgraded is re-seeded at the next start.
