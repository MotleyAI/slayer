## Context

See proposal.md for the motivation. Current state:

- The old keys are read separately at each site: `Ontology.of` and `ontology_problems` and its helpers (`slayer/ontology/ontology.py`), `document_kind`, `ontology_reasons` and the edit helpers (`slayer/ontology/documents.py`), the inspect renderer (`slayer/inspect/ontology_render.py`), `"ontology" in data` in `StorageBackend.save_ontology_text`, and the OSI importer. Nothing makes them agree.
- Stored ontologies are not re-checked on load: `ontology_use` (`slayer/storage/base.py`) adds every parsed stored ontology to the scope, and inspect reports problems for mappings only.
- Ontology text carries no SLayer `version`, and upstream did not bump Ossie's (`0.3.0.dev0`), so the old and new shapes differ only by their keys.
- Mapping saves check one mapping against its references; nothing compares two stored mappings. Concept queries read every resolving mapping of one datasource (`slayer/ontology/readable.py`).
- Importing an ontology with embedded `ontology_mappings` is all-or-nothing (`slayer/osi/importer.py`, `_embedded`).
- The DEV-2662 re-vendor left the ontology feature tests on a pre-freeze copy (`tests/fixtures/ossie_pre_freeze/`), the packaged `ontology.json` at its pre-freeze bytes, and strict xfails naming this change.
- apache/ossie #1014 (open at planning, 2026-12-15) adds the verbalization rule upstream; the vendored validator does not have it.

## Goals / Non-Goals

**Goals:**
- One definition of the ontology document's keys, so a later rename touches one place.
- Every vendored ontology and mapping example loads, and Ossie's validator is the floor again (ontology principle 1).

**Non-Goals:**
- A storage migration for the old shape (user): no store holds one yet.
- Accepting the old shape on input, converted with a deprecation warning (user).
- Evaluating a recursive `derived_by` rule; `Employee.reports_up_to` stays refused with `recursive` (DEV-2678).
- A docs example built on `people.*` (user).

## Decisions

1. **Old-shape input is refused (user).** One reason names both renames. Considered: converting it, with a deprecation warning, through the converter a migration would use. Rejected because no users hold such files yet.
2. **No storage migration (user).** A stored old-shape ontology is listed, deletable and inspectable, reported unloadable on load (`load_ontologies`, which returns the loaded ontologies and a `StoredDocumentLoadError` of kind `ontology` for each one it cannot load; `ontology_use` reads stored ontologies through it), and every mapping targeting it is unresolved, naming it. A load writes nothing (storage principle 3.1). Considered: a rename migration, which would also need an edit to ontology principle 2. Scope item 2 and its acceptance line come off DEV-2667.
3. **The `people.*` examples get corpus checks plus concept-query feature tests on seeded data (user).** That covers `reports_to` through the `manager` role name, a filtered unary flag, the `ExitEvent` compound identifier, `reports_up_to` refused with `recursive`, and the self-report `requires` rule as a data check. Considered: also a docs example.
4. **Recursion stays refused here (user).** Evaluating a positive, linearly recursive rule is DEV-2678, in its own worktree. It needs a recursive stage in the query algebra (ontology principle 5).
5. **One definition of the ontology keys (default; structural fix).**
   - **Symptom:** a current upstream ontology does not load.
   - **Cause:** each reader names the keys itself, so a rename has to be found at every site.
   - **Fix:** `slayer.ontology` names the root key and the concept-name key once, and every reader and writer goes through it. This is the "one reader / one writer" shape of system §3.8 and §3.10.
6. **One shared old-shape reason (codex).** A single function recognises the old shape and returns its reason. It is used by the save path, the importer, stored-ontology loading, inspect, datasource scopes and mapping resolution, so each surface reports the same text. Tests write an old-shape document straight into the store's backend.
7. **The mapping pair is scoped per datasource (default).** A concept query reads one datasource's mappings, and semantic-model names are per datasource, so mappings in two datasources never make a consumer choose.
8. **The pair check runs in the mapping save path (codex).** It compares against the datasource's stored mappings, excluding the one being replaced, and names are compared with Ossie's identifier rule. An import of embedded `ontology_mappings` holding two mappings of one semantic model is refused whole, by the import's existing all-or-nothing undo. An ontology saved directly keeps its embedded list as inert text, which is not a set of mapping documents.
9. **Stored duplicate pairs are all unresolved (default).** Each names the others; no keep-one heuristic.
10. **The verbalization rule follows #1014 exactly (default; codex, `{_}` made explicit).**
    - Placeholders are `{P}` or `{P:n}`, with whitespace inside the braces stripped and parts compared as exact strings.
    - The floor means SLayer refuses everything upstream refuses; a case-insensitive compare would accept `{store}`, which upstream refuses.
    - `{_}` is not a role, so a pattern using it is refused.
    - The vendored validator predates #1014, so these scenarios assert the rule directly. Floor tests bind only cases upstream refuses, so harvested cases upstream accepts with `{_}` do not fail them.
11. **The concept graph names each concept in `name` (default).** This matches the document shape an agent writes to `edit_ontology`. `ontologies/ontology-use` does not pin the key, so no delta is needed.
12. **Relationship edits keep `{concept, relationship}` (default).** Ossie keeps `concept` wherever it refers to a concept.
13. **Fixtures go back to the corpus (default; codex, helper made explicit).** `tests/_dev2474_fixtures.py` `example()` reads `EXAMPLES`, and every caller is checked. Then `tests/fixtures/ossie_pre_freeze/`, its `living-architecture.yaml` exemption and `tests/test_ossie_pre_freeze_copy.py` are deleted (DEV-2662 decision 1).
14. **The packaged `ontology.json` takes the vendored bytes (default).** DEV-2662's held-copy exception in `compatibility/ossie-compliance` then applies to no copy, and its wording needs no delta.
15. **Docs (default; codex added `docs/osi/osi_import.md`).** `docs/concepts/ontologies.md`, `docs/reference/mcp.md`, `docs/concepts/search.md` and `docs/osi/osi_import.md` use the new keys. `docs/concepts/ontologies.md` says in one sentence that the old shape is refused.

Architecture:
- The change obeys ontology principles 1 (restored, as its xfails go), 2, 3, 5 and 6, system §3.5, §3.6 and §3.11, and storage 3.1.
- It makes no arc42 or model edit, and no new capability: the delta modifies `ontologies/ontology-documents`, already mapped in `cross_cutting_specs`.
- `la-arch-check` confirms that no import edge changes.

## Risks / Trade-offs

- [#1014 changes before it merges] → SLayer's rule is one function with scenario tests; re-align when upstream merges or the corpus is re-vendored. If SLayer then refuses something upstream accepts, it is a superset refusal, not a floor violation.
- [Mechanical key renames in about 28 test files hide a logic change] → only keys and synthetic `verbalizes` text change; each test's expected result stays as it is.
- [A refusal that blocks someone's existing file] → the reason names both renames, so the fix is mechanical.
