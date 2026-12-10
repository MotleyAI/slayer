# ontology — Ontologies and mappings

## 1. Purpose & context

The ontology node reads, checks and resolves Ossie Layer 4 documents: ontologies
(concepts, relationships, identifiers, rules) and mappings that populate an
ontology from one semantic model's datasets. Storage calls it to refuse
invalid saves; importers and surfaces call it to import, list, inspect and edit.
Search and inspect call it to annotate datasets, fields and relationships with the concepts they map; storage and the engine call it to check the semantic model and its data against the ontology.
The engine calls it to rewrite a query written in an ontology's concepts into a query over the mapped datasets.

## 2. Building blocks

No view of its own; the node appears in the `landscape` view
([system.arc42.md](system.arc42.md) §2).

## 3. Principles

1. **Ossie's validator is the floor**: every check upstream Ossie's validator
   makes on an ontology or mapping document, this node makes too.
   [enforced: test:tests/test_dev2474_upstream_oracle.py]
2. **Documents are kept as written**: a stored ontology or mapping exports
   exactly as it was saved. [enforced: test:tests/test_dev2474_round_trip.py]
3. **Checks report, never rewrite**: no ontology check changes a stored model
   or refuses a save. [enforced: test:tests/test_ontology_checks_report_only.py]
4. **Unchecked is listed**: every `requires` SLayer does not check is reported
   as not checked, never skipped silently.
   [enforced: test:tests/test_ontology_not_checked_listed.py]
5. **Concept queries are ordinary queries**: a query over an ontology is
   rewritten into a query over the mapped datasets before it is planned;
   nothing downstream of the rewrite reads a concept.
   [enforced: test:tests/test_law_concept_queries_are_ordinary.py]
6. **Exact or refused**: a rule SLayer does not evaluate exactly as Ossie
   reads it is reported with its reason, and refuses every query that
   reads it; none is approximated.
   [enforced: test:tests/test_law_rules_exact_or_refused.py]

## 4. Rationale

Ontologies come from other tools (OWL importers, modelling tools) and carry
data SLayer does not interpret; keeping them verbatim and refusing only what
Ossie itself refuses keeps them portable (OpenSpec change
`dev-2474-ossie-layer-4-import-ontologies-and-mappings`).
Queries by concept reuse the engine's guarantees because they become ordinary queries; a rule evaluated approximately would give answers no other Ossie tool agrees with (OpenSpec change `dev-2476-ossie-layer-4-concept-queries-propose-the`).
