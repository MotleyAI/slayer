## 1. Tests (pr-tests)

- [x] 1.1 Add the parameterised matrix for `memories/learnings` "An inspect lists the memories that reference the
  inspected entity": every kind in its table × markdown/JSON × compact/full × single/batch, plus sibling, text-link,
  query-memory (linked and unlinked), self-exclusion (self-tagged, and tagged by another), help spellings, the views
  with no Learnings, the access view and store order; verify each new test fails on the current code
- [x] 1.2 Add tests for "Compact views preview each memory and full views show it": compact line and JSON entry, the
  first-paragraph fallback, the full whole-memory entry, `descriptions_max_chars` on both, compact dataset with no
  datasource query, dataset `sections` `["fields"]`/`["learnings"]`/none in compact and full, no block / no key, help
  in full; verify they fail on the current code
- [x] 1.3 Add tests for a query memory's full entry and for a memory inspect showing its query, pinning the JSON shape
  against the `query` of the memory's `search` hit, in markdown and JSON; verify they fail on the current code
- [x] 1.4 Add the surface test (MCP, REST, CLI, Python client) and the batch test; verify they fail on the current code
- [x] 1.5 Add the `memories/links` scenarios "A field shows its matching section" and the `compact=false` glossary
  scenarios; verify the field one fails on the current code
- [x] 1.6 List every existing test that pins the old shape (`M<id>` labels, query memories never listed, compact views
  without Learnings, the MCP/CLI `compact` wording) and get approval to align each; keep
  `tests/test_memories_inspect.py::test_section_pruned_when_only_query_bearing_memories_match` as is (its memory has no
  text link)
- [x] 1.7 Add tests for `memories/links` "A memory can reference a model-scoped metric": tag and link, bare and
  `<ds>.<name>`, on every surface; the bare name preferred over a same-named field; Linked entities kind and
  description; `search(entities=["arpu"])`; the access view; removal by editing and by deleting the document; verify
  they fail on the current code

## 2. Implementation (pr-implement)

- [ ] 2.1 Add the shared Learnings component in `slayer/inspect/` (explicit entities, lookup, self-exclusion,
  matched entities, linking sections over visible links, compact and full renders, one query serializer); verify the
  1.1–1.3 tests for datasets pass with the dataset render switched to it
- [ ] 2.2 Call it from every `InspectService` kind (leaf, model-scoped metric, compact dataset with `sections`,
  datasource, memory, help in all spellings) and not from the views with no Learnings; verify 1.1, 1.2 and 1.4 pass
- [ ] 2.3 Render a full memory inspect's query with the shared serializer; verify 1.3 passes
- [ ] 2.4 Resolve model-scoped metrics in `resolve_entity` (bare and `<ds>.<name>`), read them in `live_entity`, count a
  hidden one as hidden in the access view, strip its memory tags when it is removed; verify 1.7 and the model-scoped
  rows of 1.1 pass
- [ ] 2.5 Update the MCP `inspect` `compact` description and the CLI `--no-compact` help, regenerate the CLI reference
  with `scripts/gen_cli_reference.py`; verify the MCP description-budget tests and the CLI reference check pass
- [ ] 2.6 Update `docs/concepts/memories.md` (intro and the "Worth knowing" bullet) and the `compact` rows of
  `docs/reference/mcp.md`, `docs/reference/rest-api.md` and `docs/reference/python-client.md`; verify
  `tests/test_docs_guards.py` passes
- [ ] 2.7 Run the local test scope, `ruff`, `basedpyright` and `la-arch-check`; verify all green
