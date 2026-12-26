## 1. Architecture

- [x] 1.1 Apply design decision 9's `architecture/model.c4` edit verbatim (`specs ['memories']` on the `memories` bucket); verify `poetry run la-arch-check` maps `openspec/changes/<id>/specs/memories` and passes
- [x] 1.2 Confirm the parser in `slayer.core` and every new import fit existing arrows (no new arrow, no `#legacy`); verify `la-arch-check` model-truth passes. Any needed arrow change goes back to the user first

## 2. Markdown links and sections (slayer.core)

- [x] 2.1 Parser: CommonMark inline links and reference definitions with exact destination spans (angle brackets, escapes, titles, nested brackets), skipping code spans, code blocks and images; classify destinations (external, in-text anchor, entity). Verify round-trip tests for every form (`memories/links` › Which markdown links are entity links; Every destination form is rewritten in place)
- [x] 2.2 Sections: ATX and setext headings outside code blocks, slug and duplicate-suffix rule, preamble, heading trail, a section's own text and its subtree. Verify `search/sections` › Anchors from headings; A heading in a code block
- [x] 2.3 One effective-entities derivation (tags ∪ link destinations without anchors) on `Memory`; no resolver on read. Verify `memories/links` › Tags and links together

## 3. Memory links at save (slayer.memories, slayer.storage)

- [x] 3.1 `save_memory` resolves each entity link through `resolve_entity` with the surface's help catalog, validates anchors (target sections; in-text anchors against the memory's own headings), rewrites only the destinations, reports rewrites, and refuses unresolvable, ambiguous or unknown-anchor links with a typed error on every surface. Verify `memories/links` › A short form is stored canonical; A bad link refuses the save everywhere; An ambiguous link names the candidates; An unknown anchor is refused
- [x] 3.2 `linked_entities` optional when the text links an entity (MCP tool schema, REST body, CLI, Python client); still refused with neither. Verify `memories/links` › A link-only memory is found by its entity; Neither tags nor links
- [x] 3.3 Route every reader through effective entities: SQLite `memory_entities` index and YAML listing by entity, `_filter_memories_by_datasource`, BM25 channel, `matched_entities`, `Learnings` lookup, the search graph's `MENTIONS`. Verify tag-only, link-only and mixed memories in each (`memories/links` › A memory's entities are its tags and its links scenarios)
- [x] 3.4 Access view: hide set and withheld entities from effective entities; a caller's save keeps a stored destination the caller cannot see and refuses a new one. Verify `memories/links` › Links follow the access view scenarios
- [x] 3.5 Deletes and loads never rewrite text; dangling and not-canonical links stay in text and drop from live entities. Verify `memories/links` › A deleted entity leaves the text alone; A hand-edited file

## 4. Sections in search (slayer.search)

- [x] 4.1 Index each memory and help section as its own document (trail + own text, + description for memories); each channel reduces to best section per memory/help topic before fusion, ties to the first section. Verify `search/sections` › The matching section wins; A long memory does not flood the results; A smaller cap is a prefix, with sections; and the existing `search/ranking` and `search/kinds` tests stay green
- [x] 4.2 `SearchHit` gains `section` and `heading_trail`; full `text` is the section text; compact carries description and trail, on MCP, REST, CLI and the client. Verify `search/sections` › A full section hit
- [x] 4.3 Section embeddings: store sidecar rows `memory:<id>#<anchor>` hash-skipped; a save deletes rows of sections no longer present; help sections through DEV-2718's disk cache. Verify `search/sections` › One edited section is embedded again; A renamed heading leaves no stale embedding
- [x] 4.4 Embedding cascade: forgetting `memory:<id>` deletes `memory:<id>` and `memory:<id>#…` only; dataset cascades unchanged. Verify `search/sections` › Forgetting a memory spares its dotted neighbour fails before the fix and passes after

## 5. Inspect (slayer.inspect)

- [x] 5.1 `inspect` of `memory:<id>#<anchor>` and `help:<topic>#<anchor>` returns the section subtree; unknown anchor lists anchors. Verify `search/sections` › Reading a section; An unknown anchor
- [x] 5.2 Memory inspect lists linked entities with kind, description and dangling / not-canonical flags, markdown and JSON. Verify `memories/links` › Linked entities are listed
- [x] 5.3 Dataset `Learnings` shows the linking sections of a link-matched sectioned memory, whole text otherwise. Verify `memories/links` › A glossary shows its matching section; A tagged memory stays whole

## 6. Help (slayer.help)

- [x] 6.1 Catalog composition refuses links to unknown topics, unknown anchors or non-help destinations, naming topic and link. Verify `help/links-and-sections` › A broken link refuses the catalog
- [x] 6.2 Convert the built-in topics' backticked cross-references to inline `help:` links; `inspect` of a topic lists its linked topics. Re-bless any golden or test pinning the old help text mechanically. Verify `help/links-and-sections` › The built-in catalog composes; The intro's links
- [x] 6.3 Help links stay out of the search graph. Verify `help/links-and-sections` › A memory linking help under a Cypher filter

## 7. Document index declaration (slayer.core, slayer.storage)

- [x] 7.1 `SlayerDataset.document_index` (model named to avoid `storage.semantic_models.DocumentIndex`), stored in `DatasetPayload`, absent ⇒ no key. Verify `models/document-indexes` › The declaration round-trips; No index, no change
- [x] 7.2 Save-time checks on every dataset save path (create, edit, ingest refresh, import, schema-drift rewrites): fields exist, id defaults to a single-field primary key, removing or renaming an indexed field refused. Verify `models/document-indexes` › A document index is checked when its dataset is saved scenarios
- [x] 7.3 No surface accepts or shows it; no rows read. Verify `models/document-indexes` › An indexed dataset looks unchanged to agents

## 8. Docs and surfaces

- [x] 8.1 `save_memory` tool description gains the link and anchor syntax within the MCP surface budget (DEV-2718's budget test); `search` result docs gain `section` and `heading_trail`. Verify the budget test and the tool-surface tests pass
- [x] 8.2 Update `docs/concepts/memories.md` (links, anchors, sections, `Learnings`) and `docs/concepts/search.md` (section hits); `zensical.toml` nav only if a page is added. Verify the docs build lists no orphan page

## 9. Verification

- [x] 9.1 Run the local test scope (`la-affected-tests --base main` plus goldens, help-text pins and search ranking tests), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors), and the enforcement bundle (`la-arch-check`, LikeC4 validation); all pass
