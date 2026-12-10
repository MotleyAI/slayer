## MODIFIED Requirements

### Requirement: Inspect shows annotations and the concept graph
`inspect` of a dataset SHALL show its own and also-populated concepts, of a field its annotations with each concept's description, filled verbalization and domain, and the relationships of a dataset SHALL show the ontology relationships they line up with, their filled verbalizations and multiplicity, in markdown and json. `inspect` of an ontology SHALL return its concept graph: for each concept its type, supertypes, description, identifying relationships, `requires`, `derived_by`, and its relationships with their roles, multiplicity, verbalizations, `requires` and `derived_by`, and the fields annotated with it in the caller's visible mappings. Each `derived_by` entry SHALL be shown as evaluated, or with the reason it is not (`ontologies/concept-queries` › A rule that is not evaluated has a typed reason).

#### Scenario: Inspect a field
- **WHEN** `FLIGHT.dep_delay` is inspected after `flights_mapping` is stored
- **THEN** the output names `Delay`, its supertypes and the filled verbalization of `Flight.departure_delay`

#### Scenario: Inspect the ontology
- **WHEN** ontology `Flights` is inspected
- **THEN** the output lists concept `Delay` extending `NrMinutes`, relationship `Flight.departure_delay` with multiplicity `ManyToOne` and verbalization `{Flight} has departure- {Delay}`, and the fields `FLIGHT.dep_delay` and `FLIGHT.arr_delay` annotated with `Delay`

#### Scenario: Rule readings in the concept graph
- **WHEN** ontology `Flights` and an ontology holding `ancestor_of` are inspected
- **THEN** `Airport.average_departure_delay` shows its rule as evaluated, and `Person.ancestor_of` shows each rule with the reason `recursive`

### Requirement: Every requires not checked is listed
`validate_datasets` SHALL list, naming the mapping, the ontology and the reason: every `requires` entry at document, concept or relationship level outside the checked forms; every position whose expression reads more than one dataset; every check whose query cannot be bound or that the database rejects, with the message; and every mapping that does not resolve, with its problems as the caller sees them. A `derived_by` entry SHALL NOT be listed as not checked; one that is not evaluated SHALL be listed as a `not_evaluated` finding with its reason (`ontologies/concept-queries`).

#### Scenario: The flights rules not checked
- **WHEN** `validate_datasets` runs for `flights`
- **THEN** it lists `COUNT[Airport] > 0`, `COUNT[Carrier] > 0`, `Flight.scheduled_departure < Flight.scheduled_arrival`, `Flight.departs_at < Flight.arrives_at`, `Flight.operated_by(Aircraft.carrier)`, `NOT Route.departure(Airport)` and `NOT Route.destination(Airport)` as not checked, and no `not_evaluated` finding

#### Scenario: A rule that is not evaluated is listed
- **WHEN** `validate_datasets` runs for a datasource whose mapping targets an ontology holding `ancestor_of`
- **THEN** it lists one `not_evaluated` finding per `ancestor_of` entry, naming `recursive`

### Requirement: Ontology findings are report-only validation entries
Every ontology finding SHALL be a `validate_datasets` entry naming its check (`identifier`, `multiplicity`, `constraint`, `required_link`, `not_checked`, `not_evaluated`), its ontology and, where it concerns one, its mapping, returned by the Python API, REST, the CLI and MCP; cleanup (`--force-clean`) SHALL never act on one.

#### Scenario: Force-clean ignores ontology findings
- **WHEN** `slayer validate-datasets --force-clean` runs for `flights` with ontology findings present
- **THEN** no dataset, mapping or ontology is changed because of them, and they are printed
