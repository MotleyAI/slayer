## Context

See proposal.md for the motivation. Facts that shape the approach:

- MetricFlow v2 declares document indexes and pages in its open format, but builds and searches indexes only on the dbt platform (a refresh request after a deployment job); locally its search covers object names. Nothing public says whether it uses embeddings.
- On YAML storage a memory is already a markdown file (`memories/<id>.md`, frontmatter plus the learning as body), and memories are searched and inspected. They cannot link entities from their text, and a long memory is one search document.
- DEV-2718 (merged into this branch, archived) made help its own read-only kind `help:<topic>` served from a per-surface catalog, added `kinds`, one ranking per retriever by default, stop words, and a per-machine disk cache for help embeddings. `resolve_entity` takes the surface's help catalog.
- The search index is rebuilt in memory on every search; embeddings persist in the store's sidecar, hash-skipped per canonical id.
- Readers of `Memory.entities` today: the SQLite `memory_entities` index and YAML listing by entity, `_filter_memories_by_datasource`, the BM25 entity-overlap channel, `matched_entities`, dataset `Learnings`, `AccessFilteredStorage` (hide set, withheld entities, write merge), `strip_dangling_entities_from_memories`, and the search graph's `MENTIONS` edges.
- The embedding cascade deletes `canonical_id = p OR LIKE p.%`; memory ids may contain dots, so forgetting `notes` deletes `notes.q1`'s embedding (reproduced on this branch).

Principles that apply: system 1–3 (package ownership, model truth, no new `#legacy` arrow), 5 (async-first), 6 (Pydantic, no dataclasses), 7 (row-level security fails closed: links follow the access view), 11 (fail at save time: link and document-index checks); storage 2 (access is a view), 3.1 (a load never writes: hand-edited links are not rewritten on load).

## Goals / Non-Goals

**Goals:**
- One representation of authored markdown (memories and help): links and sections parsed in one place, read by every consumer.
- No new database query on any search or save path; per-section embedding refresh proportional to what changed.

**Non-Goals:**
- Building, refreshing or searching document indexes; any surface for the declaration (later work).
- A separate "page" kind, path-style memory names, or protecting human-written memories from agents.
- Redacting names of inaccessible entities from memory text.
- Section anchors as a second reference grammar beyond `<id>#<anchor>`.
- A persistent full-text index.

## Decisions

1. **The document index is declared on the dataset**, in its SLAYER payload, one per dataset by construction. Weighed: a top-level `indexes` list in the document (MetricFlow's shape). `(user)`
2. **Document indexes are declaration only**: data model, storage, save-time checks; no surface, no rows read, no search. Weighed: the full build-and-search design (snapshot into a sidecar plus a cached index). `(user)`
3. **Pages are memories**: memories gain inline links and per-section search; no new kind, no path names, no human-owned protection. `(user)`
4. **Link destinations are SLayer canonical ids**; a link to another memory is the entity link `memory:<id>`. `(user)`
5. **Section anchors `<id>#<anchor>` are included.** `(user)`
6. **Destinations are resolved at save and stored canonical**; the text is the one source of the link entities, and reading never resolves. Weighed: canonical-only input; resolving at save into the tag list with the text left as written. `(user)`
7. **One hit per memory or help topic, carrying its best section.** Weighed: a hit per section. `(user)`
8. **`Learnings` shows only the linking sections of a sectioned memory.** Weighed: whole text; description and anchors only. `(user)`
9. **A new `memories` spec group owned by the memories bucket.** `(user, approved wording)`:
   ```
       memories = bucket 'Agent memories' {
         metadata {
           packages ['slayer.memories']
           specs ['memories']
         }
       }
   ```
10. **An unresolvable link refuses the save on every surface**: MCP's forgiveness covers interpreting a call, never saving invalid data. `(user)`
11. **Built on DEV-2718**, merged into this branch; this change merges after it. `(user)`
12. **Help topics get the same links and sections**, their links checked at catalog composition. `(user)`
13. **A link to an entity the caller cannot see reads as dangling**, the text shown as stored. Weighed: stripping the destination in the view and merging it back on write. `(user)`
14. **The markdown link and section parser lives in `slayer.core`**, reachable from memories, help, search, inspect and storage through existing arrows. `(default)`
15. **Deletes never rewrite text.** `(default)`
16. **In-text `#anchor` links and reference definitions follow the same rules.** `(user)`
17. **`linked_entities` may be omitted when the text links an entity.** `(user)`
18. **The embedding cascade for a memory matches `memory:<id>` and `memory:<id>#…` only**; dataset entities keep exact-or-dotted-descendant. `(default)`
19. **A section-indexed memory's stale section embeddings are deleted on its next save**, in one batch with the new rows. `(codex)`
20. **Each channel reduces to its best section per memory or help topic before fusion**, ties going to the section first in the text, so fusion keys, `text_by_id` and RRF ranks keep one entry per memory. `(codex)`
21. **One effective-entities derivation (tags ∪ link destinations without anchors)**, read by every consumer listed in Context. `(codex)`
22. **The access view uses effective entities for its hide set and withheld entities; a caller's save keeps a destination already in the stored text that the caller cannot see.** Weighed: refusing such a save, which would make the memory uneditable for that caller. `(codex)`
23. **The parser returns exact destination spans** (angle brackets, escapes, titles, nested brackets, reference definitions), so canonicalisation edits only the destination. Its tests round-trip every form plus code spans, fences and images. `(codex)`
24. **The search graph reads effective entities; help links stay out of it** (no help node, per DEV-2718). `(codex)`
25. **The cascade does not strip link destinations from text** (a Codex suggestion), because deletes never rewrite text (decision 15). `rejected (codex)`
26. **Help links resolve against the surface's help catalog**, as `resolve_entity` does since DEV-2718's last commits; a `help:` link is live while that catalog holds the topic and anchor. `(default)`

## Risks / Trade-offs

- [SLayer edits the author's link destinations at save] → Only the destination changes; the response lists each rewrite.
- [A host catalog override drops a heading a memory links] → The link reads as dangling on that surface; the next save of the memory refuses it.
- [Hand-edited files hold non-canonical links until saved] → `inspect` flags them; a load never writes (storage 3.1).
- [Link targets reveal names of entities a caller cannot see] → The same exposure as prose mentions today; redaction is a non-goal.
- [Per-section lexical documents add tantivy documents per search] → Same text volume, rebuilt per search as today.
- [Tool-description budget] → The link syntax note in `save_memory` must fit the MCP surface budget DEV-2718 tests.

## Migration Plan

- Stored memories and documents need no migration: a memory without links or headings behaves as before; a dataset without a document index stores nothing new.
- Embeddings of memories with headings are refreshed per section on their next save; until then their whole-memory row serves the embedding channel.
- Rollback: links stay valid markdown text; reverting drops their entities and the section hits.
