## Context

The memory lookup lives only in the full dataset render (`slayer/inspect/dataset_render.py`: the `Learnings` block,
`_linking_sections`, `_learning_entry`). It builds `wanted` (the dataset plus every field, metric and aggregation id),
calls `storage.list_memories(entities=wanted)` and keeps `query is None`. No other `InspectService` path
(`slayer/inspect/service.py`: `_inspect_leaf`, `_inspect_model_scoped`, `_render_datasource`, `_inspect_memory`,
`_inspect_help`, `_compact_dataset`) looks memories up. MCP, REST, the CLI and the Python client all go through
`InspectService`. `save_memory` takes `linked_entities` as a list or a query, never both: a query memory's stored
`entities` are all extracted from its query, and its text links live only in its text (`Memory.link_entities`).

`resolve_entity` (`slayer/memories/resolver.py`) knows datasources, datasets and their members, memories and help
topics, but not model-scoped metrics: `save_memory` refuses `arpu` and `shop.arpu` both as a tag and as a link, so no
surface can save a memory that references one. `live_entity` reads `shop.arpu` as dangling, the access view reads it
as the id of a dataset `arpu`, and removing the metric strips nothing.

Architecture: `slayer.inspect` is in the `surfaces` bucket and `slayer.memories` in the `memories` bucket; neither has an
arc42 file, and no new import edge between nodes is needed (`surfaces -> memories` exists). System principles that
apply: §3.5 async-first, §3.6 Pydantic only, §3.7 fail closed — memories are read through the access-filtered storage,
so a hidden memory never shows and a withheld link never counts. No harness edit.

## Goals / Non-Goals

**Goals:**
- One code path decides which memories an inspect lists and renders them, for every kind and both formats.
- A query memory's query is readable from `inspect`, in its Learnings entries and its own view.

**Non-Goals:**
- Learnings on semantic models, ontologies, ontology mappings, section reads, collection views, or the datasets shown
  inside a datasource's view.
- Any change to `search`, listing memories by entity, the access view's hiding rule or the deletion cascade: they keep
  reading all of a memory's entities.
- Tagging a query memory with the model-scoped metrics its query reads: query extraction is unchanged.

## Decisions

Structural cause: the lookup and its render were written inside one kind's renderer, so every other kind would need a
copy that agrees with it by hand. Fix: one shared Learnings component in `slayer.inspect` taking the inspected ids, the
caller's storage, `compact`, the format, `descriptions_max_chars` and the id of a memory to leave out; it reads
`list_memories(entities=wanted)`, keeps the memories whose explicit entities meet `wanted`, and returns the markdown
block or the JSON list. The full dataset render and every `InspectService` kind call it; `_linking_sections` and the
matched-entities computation move into it and read the explicit set (the visible link destinations, never raw
`link_targets`). One query serializer is shared by the Learnings entry and `_inspect_memory`, producing the shape a
`search` memory hit's `query` serializes to.

Decisions log:

1. One shared Learnings component for every kind, the dataset render included, rather than a lookup added per kind.
   (default) — the structural fix.
2. Compact (the default) previews each memory in one line; full shows the body. Weighed: learnings only with
   `compact=False`; the full body in compact. (user)
3. Ignore whether a memory carries a query; count only its explicit references — its text links, plus its tags when it
   carries no query. Weighed: keep the `query is None` filter; show query memories under every tag. Consequence: dataset
   `Learnings` now also show query memories whose text links the dataset or its members — an approved change to the
   issue's "the dataset inspect behaves as it does today". (user)
4. A query memory's full Learnings entry shows its query; compact does not. Weighed: never show the query. (user)
5. Help topics are in scope, shown in full since a help inspect is always whole. Weighed: leave them out, as the issue's
   list did. Approved extension. (user)
6. A full memory inspect shows its own query. A gap found while planning; no Linear issue covers it (searched). Weighed:
   a separate issue. Approved extension. (user)
7. No Learnings on semantic models, ontologies, mappings, section reads, collection views, or inside a datasource view's
   dataset skeletons: the first three cannot be referenced, the rest are not a read of one entity. (default)
8. A memory is never listed on its own inspect. (default)
9. Whole-memory entries are labelled `memory:<id>`, replacing `M<id>`: it is the reference `inspect` accepts, and
   section entries already use that form. (default)
10. The full entry's text is cut by `descriptions_max_chars`, matching that parameter's documented contract ("every
    description, and a memory's body"). (default)
11. No `learnings` JSON key when nothing matches, as the dataset view does today. (default)
12. On a dataset, `sections` without `learnings` drops the block in compact too; other kinds keep ignoring `sections`
    with their warning. (default)
13. Spec placement: new capability `memories/learnings` in the `memories` spec group (owned by the `memories` bucket),
    plus two modified `memories/links` requirements; no `index.yaml` change. (default)
14. The compact dataset view's "without database calls" means no query against the datasource; the memory lookup reads
    the store, and the spec and descriptions say "runs no query against the datasource". (codex)
15. Section matching reads the visible link set, never raw `link_targets`. A withheld destination names a dataset the
    caller cannot see, so it is never an inspected id and no scenario can observe the difference; the rule holds by
    construction. (codex)
16. Self-exclusion is tested with a self-tagged memory and with another memory tagged with the inspected one. (codex)
17. Dataset `sections` gating is tested with `["fields"]`, `["learnings"]` and none, compact and full. (codex)
18. One query serializer, the shape of a `search` memory hit's `query`, used by both the Learnings entry and the memory
    inspect; tests pin it in both formats. (codex)
19. One parameterised test matrix over kind × format × compact × single/batch, plus sibling, self, truncation, help
    spellings, store order, access view and the views without Learnings. (codex)
20. Rejected (codex): "a query memory can hold text-link entities in its tags" — `save_memory` rewrites links in the
    text only and stores the query's extraction as the tags (`slayer/memories/service.py`).
21. Rejected (codex): "`tests/test_memories_inspect.py` query-memory test contradicts the plan" — that memory has no
    text link, so under decision 3 it is still not listed; the test stands, and the linked case is added beside it.
22. A memory can reference a model-scoped metric, in `linked_entities` and in text links, stored as `<ds>.<name>`.
    Found while writing the tests; no Linear issue covers it (searched). Weighed: tag through storage in the tests
    only and file the resolver gap separately; xfail (no issue to point at). (user)
23. A bare name that names no dataset resolves to a model-scoped metric before a field, metric or aggregation of that
    name, in the first datasource in priority order that declares one, names matching as `queries/identifier-case`
    specifies: the order in which a query reads a bare name (`queries/references`). (default)
24. For a caller who cannot see a model-scoped metric (`visible_model_metrics`), `<ds>.<name>` counts as hidden, as an
    id of a hidden dataset does: it counts toward hiding a memory and reads as dangling. §3.7 fail closed. (default)
25. Removing a model-scoped metric, from its document or by deleting the document, strips `<ds>.<name>` from memory
    tags, as removing a field strips the field's id. (default)
26. `inspect` of a memory lists a live model-scoped metric it references with kind `metric` and the metric's
    description. (default)

## Risks / Trade-offs

- [A dataset with many tagged members gets a long compact block] → one line per memory, each cut by
  `descriptions_max_chars`; `sections` can drop it.
- [A batch inspect makes one memory lookup per reference] → the same cost the full dataset view already pays per
  dataset; memories are read from the store, not the datasource.
- [Existing tests pin `M<id>` labels, the dataset-only Learnings, or compact views without Learnings] → `pr-tests`
  lists each such test for approval to align it with this plan.
