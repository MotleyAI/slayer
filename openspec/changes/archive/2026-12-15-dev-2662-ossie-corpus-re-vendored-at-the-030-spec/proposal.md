## Why

The vendored apache/ossie corpus (`tests/fixtures/ossie_corpus`) predates the 0.3.0 spec freeze of 2026-12-13 and carries two pins. Until it is re-vendored at one post-freeze commit, the gate measures an outdated spec, and the drift check cannot see what upstream added or removed: a removed file reads as a fetch failure, and an added one is invisible.

## What Changes

- Re-vendor every managed path at upstream `main` HEAD (one commit, at or after the freeze). Add `core-spec/extended_metadata.md`, `core-spec/grammar/` and `extensions/function_mappings.md` to the managed set; the new `people.*` and `dataset_sources.yaml` examples arrive through `examples/`; files upstream removed are dropped.
- **BREAKING (tooling):** remove the scoped re-vendor (`--vendor --only`) and the provenance `scoped` key; the provenance names exactly one commit.
- The drift check compares the managed set read from upstream's git tree with the provenance: it reports added, removed and changed files (and vendored files missing locally) as drift, and fails with a fetch error only when a fetch fails. A new `--ref` names the upstream revision to compare with (default `main`).
- The packaged `ontology.json` stays at its pre-freeze bytes until the Layer 4 alignment lands; the other packaged schema copies follow the corpus.
- SLayer's ontology feature tests read a SLayer-owned copy of the pre-freeze Ossie fixtures they use; checks of the vendored corpus stay on the corpus.
- The gate's case-script reader reads `executeJson` cases (the Layer 3 JSON result binding).
- Every check the re-vendor newly fails is a strict expected failure naming the layer issue that fixes it; no check fails at collection.
- The compliance page names the new revision, and its Layer 3 claim follows the declarations.

## Capabilities

### New Capabilities

### Modified Capabilities
- `compatibility/ossie-compliance`: the compliance page's Layer 3 claim follows the declarations; the corpus is vendored at one commit; the drift check compares the managed set; a re-vendor surfaces each new failure as a gap.
- `lang/compliance-cases`: the 40 vendored query scripts; a query case SLayer does not answer yet is declared a gap naming its issue.
- `models/semantic-model-documents`: the corpus holds the new spec files at one commit; the wide-table oracle reads `executeJson` cases.

## Impact

- `scripts/ossie_schema_drift.py`, `.github/workflows/ossie-schema-drift.yml`.
- `tests/fixtures/ossie_corpus/` (re-vendored), a new `tests/fixtures/ossie_pre_freeze/`, `slayer/ontology/schemas/ossie-schema.json`.
- Gate and corpus suites: `tests/_ossie_case_scripts.py`, `tests/_ossie_gate_suite.py`, `tests/test_dev2243_corpus.py` and the other corpus readers; the ontology fixture helpers `tests/_dev2474_fixtures.py`, `_dev2475_fixtures.py`, `_dev2476_fixtures.py`, `_dev2594_fixtures.py`.
- Docs: `docs/interfaces/ossie-compliance.md`, `docs/interfaces/ossie-layer-3.md`.
- `living-architecture.yaml` (exempts the pre-freeze copy).
