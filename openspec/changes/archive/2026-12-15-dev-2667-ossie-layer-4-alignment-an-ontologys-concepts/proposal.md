## Why

On 2026-12-12 upstream Ossie renamed two keys of the ontology document, with no alias (apache/ossie #850), and its frozen 0.3.0 spec allows at most one mapping document per semantic model and ontology (#823). SLayer still reads the old keys, so a current upstream ontology does not load, and the re-vendored corpus carries strict expected failures for Layer 4 until this lands. It changes what is written to disk, so it lands before the stored format is declared final.

## What Changes

- **BREAKING** An ontology document's root list is `concepts`, and each concept declares its name in `name`. The `concept` keys of roles, concept mappings and object mappings are unchanged.
- **BREAKING** A document in the old shape (root `ontology`, no root `concepts`) is refused on every surface, naming both renames. A stored one is unloadable with the same reason; there is no storage migration.
- `edit_ontology` adds, replaces and removes concepts by `name`; the concept graph `inspect` returns names each concept in `name`.
- **BREAKING** At most one mapping per datasource relates a given ontology and semantic model; a second one is refused at save.
- **BREAKING** Every `verbalizes` pattern names each role of its relationship exactly once, as `{Player}` or `{Player:name}` (apache/ossie #1014).
- The packaged `ontology.json` follows the vendored corpus. The ontology feature tests read the corpus again, the pre-freeze fixture copy is deleted, and every Layer 4 expected failure attributed to this change is removed.
- The upstream `people.*` examples are accepted and exercised by concept-query tests.
- The ontology docs use the new keys.

## Capabilities

### New Capabilities

### Modified Capabilities
- `ontologies/ontology-documents`: recognition by the 0.3.0 keys, refusal of the old shape, the verbalization rule, and at most one mapping per semantic model and ontology.

## Impact

- `slayer/ontology/` (`ontology.py`, `documents.py` and the readers of ontology data), `slayer/inspect/ontology_render.py`, `slayer/storage/base.py` (ontology and mapping saves, ontology loading), `slayer/osi/importer.py`, `slayer/mcp/server.py` (`edit_ontology` descriptions).
- Packaged data: `slayer/ontology/schemas/ontology.json`.
- Tests: the ontology feature tests and their fixture helpers, `tests/fixtures/ossie_pre_freeze/` (deleted), `living-architecture.yaml` (its exemption removed).
- Docs: `docs/concepts/ontologies.md`, `docs/reference/mcp.md`, `docs/concepts/search.md`, `docs/osi/osi_import.md`, and `docs/interfaces/ossie-compliance.md` if its Layer 4 statement names these gaps.
