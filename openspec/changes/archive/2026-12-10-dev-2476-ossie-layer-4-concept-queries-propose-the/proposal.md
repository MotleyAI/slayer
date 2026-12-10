## Why

SLayer stores Ossie Layer 4 ontologies and mappings and shows them to agents (DEV-2474, DEV-2475), but no query reads them and `derived_by` rules are never interpreted. Agents should be able to query in the ontology's own concepts and relationships, with SLayer's guarantees unchanged. This is tier D of DEV-2474 and the last step before SLayer states that it supports Layer 4 ontologies and mappings.

Upstream now has an executable grammar for the formula language (apache/ossie-converters, `ontology/src/ossie_ontology/expr/formula/`), so the work no longer waits for an upstream reply. The upstream proposals moved to DEV-2600.

## What Changes

- A query object takes an `ontology` field naming a stored ontology. Its references are then read as concepts and relationships and rewritten, through the datasource's mappings, into an ordinary query list (stages, `union` set queries, query-local relationships) before the engine plans it.
- `derived_by` rules are parsed and classified. The evaluated forms (row rules, single-aggregate rules, derived concepts, unions of several rules) become members of their concepts. Every other rule gets a typed reason.
- A rule that is not evaluated never refuses a save. The reason is returned by the ontology or mapping save, listed by `validate_datasets`, shown by `inspect`, and refuses each concept query that reads the rule.
- One reader for the formula language, in `core/syntax.py`. `requires` moves to it; its checked forms, shown domains and not-checked list do not change (DEV-2594 extends the checks).
- SLayer SQL spells the field as the trailing setting `ontology`, so every query still prints and converts back.
- Docs state Layer 4 support, with no compliance claim, and list every evaluated form and every reason.

## Capabilities

### New Capabilities
- `ontologies/concept-queries`: querying by concept, how an ontology and its mappings read as data, which `derived_by` rules are evaluated, and how the others are reported and refused.

### Modified Capabilities
- `ontologies/ontology-documents`: rule expressions are kept as written and are now read and classified, never a reason to refuse a save.
- `ontologies/ontology-use`: `inspect` of an ontology shows each rule's reading; `derived_by` rules not evaluated are listed by `validate_datasets` as `not_evaluated` findings.
- `lang/extensions`: the trailing settings take `ontology`.
- `queries/population`: a root-less stage anchored at sibling stages is inferred, not refused.

## Impact

- Code: `slayer/core/syntax.py` (formula grammar; `requires` reading moves onto it), `slayer/core/query.py` (`ontology` field), `slayer/core/errors.py` (`ConceptQueryError`, reasons), `slayer/ontology/` (rule reading, the rewrite), `slayer/engine/query_engine.py` (rewrite before planning; `validate_datasets`), `slayer/engine/population/inference.py` (root-less inference over sibling stages), `slayer/storage/base.py` and `access_filtered.py` (save findings), `slayer/lang/` (the setting, printed and read), `slayer/inspect/`, `slayer/mcp/server.py`, `slayer/api/server.py`, `slayer/cli.py`, `slayer/client/`.
- Architecture: `architecture/python.ontology.arc42.md` gains a purpose sentence, two principles and a rationale sentence. No arrow changes; `ontologies` already touches every node involved.
- Corpus: vendor the People example and upstream's formula-parser fixtures into `tests/fixtures/ossie_formula/`.
- Docs: `docs/concepts/ontologies.md`, `docs/interfaces/ossie-compliance.md`, `docs/interfaces/slayer-sql.md`, `README.md`, the MCP, REST, CLI and client reference pages.
- No stored-format change; no breaking change.
