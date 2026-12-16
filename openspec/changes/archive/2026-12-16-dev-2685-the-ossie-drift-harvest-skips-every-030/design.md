## Context

- The harvest plugin (`scripts/ossie_harvest_plugin.py`) runs inside upstream's `uv run` environment, so it cannot import `slayer`; it classifies documents itself.
- Upstream `validation/validate.py` `validate_document` dispatches by root key: `datasets` (semantic model), `concepts` (ontology), `concept_mappings` (mapping).
- Probe at the pin (apache/ossie 772bcd4, scratch checkout): today's harvest is byte-identical to the stored `harvested/` (141 documents, 115 cases = 114 mapping + 1 `ontology:`-rooted upstream negative case `f5e95efb5018`). With the predicate `concepts or concept_mappings`: 185 cases (71 ontology + 114 mapping), `f5e95efb5018` gone, semantic models unchanged. `tests/test_dev2474_upstream_oracle.py` then fails on `2f961afed395` (n-ary `OneToOne`) and `8d6f24a9dd76` (`requires: ['-- todo', …]`).
- Upstream's checks SLayer lacks (`validate_ontology`): the `[Arity]` block (`ManyToOne` with arity < 2; `OneToOne` with arity != 2; only an explicit `multiplicity`) and `_rule_expression_findings` with `expression_is_empty` (`all(s is None for s in sqlglot.parse(expr))`; a parse error is not empty).
- Principles: `python.ontology` §3.1 (floor) is the goal; §3.2 (refused stores nothing); §3.3 governs model checks, not document validation, which already refuses; `system` §3.11 (fail at save time).

## Goals / Non-Goals

**Goals:**
- The harvest's case kinds are upstream's, and a future root rename fails at re-vendor instead of silently emptying a kind.
- SLayer refuses every harvested case upstream refuses.

**Non-Goals:**
- An audit of every other upstream `validate_ontology` check beyond the two the harvest exposed (the oracle covers whatever upstream's tests exercise).
- Exact harvested-case counts in tests (they change on every legitimate re-vendor).
- Any architecture (arc42 / LikeC4) edit.

## Decisions

1. **The predicate mirrors upstream's `validate_document` dispatch** (`concepts` / `concept_mappings`); the `ontology` root is dropped. Alternative: keep `ontology` too (keeps upstream's one old-shape negative case, which upstream's validator does not read as an ontology). Upstream's keys are what upstream calls an ontology, and the issue asks for old-shape cases to be dropped. (default; follows Ossie)
2. **Guards against the next root rename**: a test builds, for each vendored schema (`ontology/ontology.json`, `ontology/mapping.json`), a document of exactly its `required` root keys with `version: 0.3.0.dev0` and asserts a wrapped `validate_document` captures it; another asserts the stored harvest holds `concepts`- and `concept_mappings`-rooted cases declaring `0.3.0.dev0` and nothing else. (default; structural fix)
3. **The floor gaps the re-harvest exposed are in scope**, not a strict xfail against a new issue: they violate §3.1 and this change is what exposes them. (user)
4. **`ManyToOne` with arity < 2 is included** with the `OneToOne` rule: the same upstream check, found by probe, not by a harvested case. (default)
5. **Emptiness follows upstream `expression_is_empty`** (a default-dialect `sqlglot.parse` yields no statement; a parse error is not empty), not `strip()`, so comment- and semicolon-only entries upstream refuses are refused too. (default; follows Ossie)
6. **Messages are upstream's text without the `[Arity]` / `[Reference]` tag**, matching SLayer's untagged problem messages: `Relationship 'Order.purchased_on' has arity 3; multiplicity 'OneToOne' is only valid for binary relationships`; `Relationship 'Order.is_big' has arity 1; multiplicity 'ManyToOne' needs at least one entry in roles`; `Concept 'Order' requires -> 0: expression is empty` (owner `Ontology '<name>'`, `Concept '<c>'` or `Relationship '<c>.<r>'`). (default)
7. **Two existing harvest tests are aligned** from `ontology` to `concepts` roots (`test_wrap_captures_ontology_and_mapping_cases_with_their_referenced_files`, `test_schema_validation_outside_validate_document_captures_ontology_cases`); `test_wrap_captures_copies_of_semantic_model_documents_only` keeps `{"ontology": {}}` as a non-semantic-model document. (user)
8. **No harness edits, no new capability**: `scripts/` is outside the model; the modified specs already attach to their elements. (default)
9. **A harvest test pins the 0.3.0 version of the stored ontology and mapping cases** (at least one of each declaring `0.3.0.dev0`) but not exact counts; the old-shape case's removal is pinned by "every case is one of the two kinds". (codex)
10. **Schema-derived synthetic documents carry `version: 0.3.0.dev0`**. (codex)
11. **A unary relationship with no `multiplicity` is accepted**: Ossie's `ontology.md` gives no default multiplicity and upstream checks only an explicit `ManyToOne`; a test pins it. (codex)
12. rejected (codex): an arc42 edit for §3.3 / §3.6. §3.3 covers model checks (`ontology_mismatch` findings), and document validation already refuses saves; an empty entry is refused at save, so no query reads it.
13. rejected (codex): changing the `Person.earns >` scenario. It is not empty, so it is still kept and reported `unparseable`; the empty case has its own scenario.
14. rejected (codex): further concept-queries edits beyond scoping "Rule readings … never refuse a save": "A formula that does not read" uses a non-empty entry and stays true.

## Risks / Trade-offs

- [A stored ontology holding an empty rule entry or an ill-fitting multiplicity no longer re-saves] → It was never Ossie-valid; the refusal names each entry, as every other save-time problem does.
- [`sqlglot.parse` versions differ in what they read as no statement] → The test covers the four empty forms upstream's tests use and a non-empty entry with a trailing comment.
- [Re-harvesting needs an apache/ossie checkout at the pin, which the repo does not hold] → Clone apache/ossie into a scratch directory and check out 772bcd4; the harvest of the current corpus there is byte-identical to the stored one, so the re-harvest changes only `harvested/ontology/`.
