## MODIFIED Requirements

### Requirement: Ontology and mapping documents are recognised by Ossie's keys
A document with a root `concepts` key SHALL be an ontology document, each entry of `concepts` declaring its concept's name in `name`; the `concept` key of a role, a concept mapping or an object mapping SHALL keep naming the concept it refers to. A document with root `concept_mappings`, `ontology_ref` and `semantic_model_ref` SHALL be a mapping document. Both SHALL declare `version: 0.3.0.dev0`; any other version SHALL be refused naming the version. Every ontology document SLayer writes, an edit's result included, SHALL use these keys.

#### Scenario: An upstream ontology is recognised
- **WHEN** `flights.ontology.yaml`, whose root `concepts` lists concepts each named in `name`, is saved as an ontology
- **THEN** it is accepted as an ontology document

#### Scenario: A mapping document is recognised
- **WHEN** `flights.mapping.yaml` is saved as a mapping
- **THEN** it is accepted as a mapping document

#### Scenario: Wrong version
- **WHEN** an otherwise valid ontology document declares `version: 0.2.0`
- **THEN** it is refused naming the version

#### Scenario: An edit writes the new keys
- **WHEN** `edit_ontology` adds concept `Country` to `Flights`
- **THEN** the stored ontology lists `Country` under `concepts` with `name: Country`, and the rest of its text is unchanged

### Requirement: Ontologies are checked when saved
An ontology document SHALL be refused when saved, with every problem listed and each naming its concept, relationship or role, when it fails any of: validation against the vendored upstream `ontology/ontology.json` (with every schema reference resolved locally, never over the network); any check upstream Ossie's validator (`validation/validate.py`, `validate_ontology`) makes; a concept named in `extends` or a role that is neither declared nor one of the built-ins `Any`, `Boolean`, `Date`, `DateTime`, `Decimal`, `Float`, `Integer`, `String`; a concept declared twice; a relationship name repeated within its concept; two roles of one relationship with the same effective name, where the first role's effective name is its concept's name and each further role's is its `name`, else its concept's name; an `extends` cycle; a ValueType extending an EntityType or not reaching a built-in; an EntityType extending a ValueType or a built-in; an `iri` written as a QName whose prefix is not declared in `prefixes`, classified as upstream's validator classifies it; an `identify_by` entry that does not name a binary relationship declared on the concept or a concept it extends; a `verbalizes` pattern that does not name each role of its relationship exactly once, in any order. A pattern SHALL name a role as `{P}`, where `P` is the concept playing it, or as `{P:n}` when the role has the name `n`; the first role is played by the concept the relationship is declared under and has no name. Whitespace inside the braces SHALL be ignored and the parts compared exactly. One problem SHALL be listed per placeholder naming no role of the relationship, per role named more than once and per role not named, each naming the relationship, the pattern's position and the role. Names SHALL be compared as Ossie compares identifiers, except inside a `verbalizes` pattern. A refused ontology SHALL store nothing.

#### Scenario: Every problem is listed
- **WHEN** an ontology declares concept `Order` extending undeclared `Thing`, and concept `Line` whose `identify_by` names `order`, a ternary relationship
- **THEN** it is refused naming both problems, and nothing is stored

#### Scenario: Inherited identifier
- **WHEN** `sap_business_partner.ontology.yaml`, whose `Customer` extends `BusinessPartner` and declares `identify_by: [ nr ]` with `nr` declared on `BusinessPartner`, is saved
- **THEN** it is accepted

#### Scenario: Ambiguous roles
- **WHEN** a relationship `ships_to` under `Store` has the single role `concept: Store` with no `name`
- **THEN** the ontology is refused naming `Store.ships_to` and the repeated role name `Store`

#### Scenario: Full IRIs and QNames
- **WHEN** an ontology declares prefix `foaf` and carries the iris `foaf:Person`, `http://schema.org/Person`, `urn:isbn:0451450523` and `ex:Thing`
- **THEN** it is refused naming only the undeclared prefix `ex`

#### Scenario: Value type cycle
- **WHEN** `A` extends `B` and `B` extends `A`
- **THEN** the ontology is refused naming the cycle

#### Scenario: Verbalizations in any role order
- **WHEN** relationship `Store.ships_to_in_days`, with roles `concept: Store, name: destination` and `concept: NrDays`, verbalizes `{Store:destination} receives shipments from { Store } in {NrDays}`
- **THEN** the ontology is accepted

#### Scenario: A verbalization that repeats, misses or invents a role
- **WHEN** that relationship instead verbalizes `{Store} ships to {Store} in {NrDays}` and `{_} ships to {Store:destination}`
- **THEN** the ontology is refused naming, for pattern 0, `{Store}` named twice and `{Store:destination}` not named, and for pattern 1, `{_}` as no role of `Store.ships_to_in_days` and `{Store}` and `{NrDays}` not named

#### Scenario: Placeholders compare exactly
- **WHEN** relationship `Person.earns`, with the role `concept: Salary`, verbalizes `{person} earns {Salary}`
- **THEN** the ontology is refused naming `{person}` as no role of `Person.earns` and `{Person}` not named

## ADDED Requirements

### Requirement: The ontology shape before Ossie 0.3.0 is refused
A document with a root `ontology` key and no root `concepts` key SHALL be read as an ontology document in the shape before Ossie 0.3.0 and SHALL be refused on every surface, saves and imports included, with one reason naming both renames: the root `ontology` is `concepts`, and a concept declares its name in `name`, not `concept`. Nothing SHALL be stored. An ontology stored in that shape SHALL be listed and SHALL be deletable; inspecting it SHALL show that reason; a load SHALL report it as an unloadable document with that reason and SHALL never rewrite it; every mapping whose `ontology_ref` names it SHALL be unresolved, naming it and that reason; editing it SHALL be refused with that reason.

#### Scenario: An old-shape ontology is refused on save
- **WHEN** an ontology whose root `ontology` lists `- concept: Airport` is saved through the Python storage API, the CLI, REST or MCP
- **THEN** each save is refused with the reason naming both renames, and nothing is stored

#### Scenario: An old-shape ontology is refused on import
- **WHEN** a folder holding `flights.semantic_model.yaml` and an old-shape copy of `flights.ontology.yaml` is imported
- **THEN** the ontology is refused with the reason naming both renames, and the semantic model is imported

#### Scenario: A stored old-shape ontology
- **WHEN** a store holds ontology `Flights` in the old shape and mapping `flights_mapping` targeting it
- **THEN** listing ontologies names `Flights`, inspecting it shows the reason, loading reports it unloadable, `flights_mapping` is unresolved naming `Flights`, editing it is refused with the reason, deleting it succeeds, and no load changes its stored text

### Requirement: At most one mapping relates a semantic model and an ontology
Two mappings of one datasource SHALL relate the same semantic model and ontology when their `ontology_ref.name` values and their `semantic_model_ref.name` values are each equal as Ossie compares identifiers. Saving, importing or editing a mapping so that a datasource would hold two mappings of one pair SHALL be refused, naming the stored mapping of that pair; replacing a mapping under its own name SHALL not count as a second. Importing an ontology whose deprecated embedded `ontology_mappings` hold two mappings of one semantic model SHALL be refused whole, naming the pair. Mappings of different datasources SHALL never count as sharing a pair. When a datasource already holds more than one mapping of a pair, each of them SHALL be unresolved, naming the others.

#### Scenario: A second mapping of a pair is refused
- **WHEN** datasource `flights` holds `flights_mapping` and a mapping `delays_mapping` with `ontology_ref: {name: FLIGHTS}` and `semantic_model_ref: {name: Flights semantic model}` is saved in `flights`
- **THEN** it is refused naming `flights_mapping`, and nothing is stored

#### Scenario: Replacing a mapping is not a second one
- **WHEN** `flights_mapping` is saved again in `flights` with another description
- **THEN** it is accepted and replaces the stored mapping

#### Scenario: Another datasource has its own pair
- **WHEN** datasource `flights_copy` holds semantic-model document `Flights semantic model` and a copy of `flights_mapping` is saved there
- **THEN** it is accepted while `flights` keeps `flights_mapping`

#### Scenario: Embedded mappings of one semantic model
- **WHEN** an ontology whose `ontology_mappings` hold two mappings, both of semantic model `orders`, is imported
- **THEN** the import of that document is refused naming the pair, and none of its documents is stored

#### Scenario: Duplicates already stored
- **WHEN** a store already holds `a_mapping` and `b_mapping` in `shop`, both with `ontology_ref: {name: Shop}` and `semantic_model_ref: {name: shop}`
- **THEN** both are listed as unresolved, `a_mapping` naming `b_mapping` and `b_mapping` naming `a_mapping`
