## Why

The Ossie harvest recognises an ontology case by the root `ontology`, which Ossie 0.3.0 renamed to `concepts`, so a harvest at the vendored pin skips every 0.3.0 ontology document and the "Ossie's validator is the floor" oracle checks no ontology at all. Harvesting them exposes two of upstream's ontology checks that SLayer does not make.

## What Changes

- The harvest plugin recognises a case by upstream `validate_document`'s own root keys: `concepts` (ontology) or `concept_mappings` (mapping); an `ontology`-rooted document without `concepts` is no longer a case.
- The harvested ontology and mapping cases are re-harvested at the vendored pin (apache/ossie 772bcd4): 71 ontology cases join the 114 mapping cases, and the old-shape case is dropped.
- Tests tie the harvest to the vendored schemas' required roots and require the stored harvest to hold 0.3.0 ontology and mapping cases, so the next root rename fails at re-vendor.
- An ontology is refused when saved for a `OneToOne` relationship that is not binary and a `ManyToOne` relationship with no further role, as upstream's validator refuses it.
- An ontology is refused when saved for a `requires` or `derived_by` entry that holds nothing (whitespace, comments or semicolons only), at document, concept and relationship level, as upstream's validator refuses it.

## Capabilities

### New Capabilities

(none)

### Modified Capabilities

- `ontologies/ontology-documents`: the save-time checks list the multiplicity-arity and empty-rule checks; rule expressions are kept except an entry that holds nothing; the validator floor's harvest holds 0.3.0 ontology and mapping cases.
- `ontologies/concept-queries`: rule readings never refuse the save of an ontology the save-time checks accept.

## Impact

- `scripts/ossie_harvest_plugin.py`; `tests/fixtures/ossie_corpus/harvested/ontology/` (re-harvested).
- `slayer/ontology/ontology.py` (`ontology_problems`): two new save-time checks; documents that hold an n-ary `OneToOne`, a unary `ManyToOne` or an empty rule entry are now refused on save and import.
- Tests: `tests/test_ossie_schema_drift.py`, new `tests/test_dev2685_ontology_floor_checks.py`; `tests/test_dev2474_upstream_oracle.py` now covers 0.3.0 ontology cases.
- Docs: `docs/concepts/ontologies.md`.
