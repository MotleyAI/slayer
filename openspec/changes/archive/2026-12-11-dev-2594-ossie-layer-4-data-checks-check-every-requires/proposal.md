## Why

`validate_datasets` checks only two `requires` forms (a plain value-type constraint and a single required link) and lists every other rule as not checked, while DEV-2476 now compiles the Working Group formula language for `derived_by`. Every `requires` rule that compiler reads can be checked against the data, and checking them exposed that compiled conditions follow SQL's three-valued logic under `NOT`, where Ossie's semantics is two-valued.

## What Changes

- Every `requires` rule is compiled by the one condition compiler `derived_by` uses. A rule at document, entity-type or relationship level that compiles becomes a `rule` data check, run as a concept query for its violations; a value-type rule the compiler reads (e.g. `LENGTH(BusinessPartnerNumber) <= 10`) is checked at every mapped position, as plain constraints are today.
- Each level closes the formula as "Semantics of the Ossie ontology language" §5 says: document level as it stands, entity type for every object of the concept (subtypes included), value type at every role it plays, relationship for every link (role constraint).
- The flights rules `COUNT[Airport] > 0`, `COUNT[Carrier] > 0`, `Flight.scheduled_departure < Flight.scheduled_arrival`, `Flight.departs_at < Flight.arrives_at`, `Flight.operated_by(Aircraft.carrier)`, `NOT Route.departure(Airport)` and `NOT Route.destination(Airport)` are checked.
- Compiled conditions are two-valued: an atom over a missing link or an undefined value is false. This fixes `derived_by` rules under `NOT` (a person with no `monthly_income` link satisfies `NOT (Person.monthly_income > 500)`).
- The compiler reads entity comparisons (`Employee <> manager`, `Route.departure(Airport)`) and paths from a bound role variable, for `requires` and `derived_by` alike.
- Every `not_checked` finding carries a typed reason and a detail. **BREAKING** for consumers parsing the prose in `reason`.
- Rule checks and not-checked rules are reported once per ontology, reading every mapping of the datasource that targets it.
- Inspecting an ontology shows each `requires` entry as checked or with its reason; field annotations list as not checked only the rules that are not checked.
- Reading an Ossie mapping expression or formula never emits a Mode B deprecated-spelling warning (upstream's mappings write `==`).

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `ontologies/ontology-use`: value constraints widen to every compiled single-variable rule; rules at document, entity and relationship level are checked against the data; the not-checked list, finding kinds, domains and inspect change accordingly.
- `ontologies/concept-queries`: row-rule conditions are two-valued and read entity comparisons and bound-role paths; the requirement freezing the `requires` checks is removed.
- `ontologies/ontology-documents`: reading a mapping expression emits no deprecated-spelling warning.

## Impact

- `slayer/ontology/rules.py` (the shared compiler gains `requires` readings), `slayer/ontology/use.py` and a new check-planning module in `slayer/ontology/`, `slayer/ontology/findings.py`, `slayer/ontology/readings.py`, `slayer/core/syntax.py` (formula and mapping readers stop recording legacy spellings), `slayer/core/errors.py` (`ConceptQueryReason` gains `query_failed`, `unresolved_mapping`), `slayer/engine/query_engine.py` (`_ontology_findings`), `slayer/inspect/ontology_render.py`.
- `validate_datasets` output on every surface (Python, REST, CLI, MCP): new `rule` findings, typed `not_checked` reasons.
- Docs: `docs/concepts/ontologies.md`, the `validate_datasets` references.
- No architecture model change: all new code is in `slayer.ontology`; the engine already imports it.
