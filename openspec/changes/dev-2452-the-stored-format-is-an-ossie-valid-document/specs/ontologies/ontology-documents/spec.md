## RENAMED Requirements

- FROM: `### Requirement: The ontology shape before Ossie 0.3.0 is refused`
- TO: `### Requirement: The ontology shape before Ossie 0.3.0 is refused as input and upgraded when stored`

## MODIFIED Requirements

### Requirement: The ontology shape before Ossie 0.3.0 is refused as input and upgraded when stored
A document with a root `ontology` key and no root `concepts` key SHALL be read as an ontology document in the shape before Ossie 0.3.0. As input it SHALL be refused on every surface, saves and imports included, with one reason naming both renames: the root `ontology` is `concepts`, and a concept declares its name in `name`, not `concept`. Nothing SHALL be stored. An ontology stored in that shape, as SLayer 2.1 to 2.3 stored it, SHALL load as the ontology whose root `ontology` reads as `concepts` and each of whose concepts' `concept` reads as `name`, with the upgrade warning of `models/stored-upgrade` › A load warns when a document needs upgrading. It SHALL then be listed, inspected, edited, exported and deleted, and checked, like an ontology in the current shape, and every mapping whose `ontology_ref` names it SHALL resolve against it. A load SHALL never rewrite it. `slayer storage upgrade` SHALL store it in the current shape, every other byte of its text kept as written. An edit SHALL store it in the current shape. A stored old-shape ontology whose upgraded form fails the checks of "Ontologies are checked when saved" SHALL be reported as an unloadable document naming each failed check, and every mapping naming it SHALL be unresolved, naming it.

#### Scenario: An old-shape ontology is refused on save
- **WHEN** an ontology whose root `ontology` lists `- concept: Airport` is saved through the Python storage API, the CLI, REST or MCP
- **THEN** each save is refused with the reason naming both renames, and nothing is stored

#### Scenario: An old-shape ontology is refused on import
- **WHEN** a folder holding `flights.semantic_model.yaml` and an old-shape copy of `flights.ontology.yaml` is imported
- **THEN** the ontology is refused with the reason naming both renames, and the semantic model is imported

#### Scenario: A stored old-shape ontology
- **WHEN** a store holds ontology `Flights` in the old shape and mapping `flights_mapping` targeting it
- **THEN** listing ontologies names `Flights`, loading it succeeds with one upgrade warning naming it, inspecting it shows its concepts, `flights_mapping` resolves, ontology use lists both, a mapping saved against it is accepted, no load changes its stored text, editing its description stores it in the current shape, and deleting it succeeds

#### Scenario: A stored old-shape ontology failing the current checks
- **WHEN** a store holds an old-shape ontology whose identifying relationship has three roles, and a mapping targeting it
- **THEN** loading reports the ontology unloadable naming the failed check, and the mapping is unresolved naming the ontology
