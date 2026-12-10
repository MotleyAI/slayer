## MODIFIED Requirements

### Requirement: Rule expressions are kept, not interpreted
`requires` and `derived_by` expressions, at document, concept and relationship level, SHALL be stored and exported exactly as written. They SHALL be read when the ontology is saved (`ontologies/concept-queries` › One reader of the formula language), and no reading SHALL refuse the save or change the stored text: an expression that does not read, or that SLayer does not evaluate, SHALL be reported (`ontologies/concept-queries` › Rule readings are reported and never refuse a save).

#### Scenario: Flights rules are kept
- **WHEN** `flights.ontology.yaml` is saved and exported
- **THEN** it is accepted, and the export carries `Delay == AVG[Flight.departure_delay WHERE Airport == Flight.route.departure GROUP BY Airport]` and `COUNT[Airport] > 0` as written

#### Scenario: A rule that does not read is kept
- **WHEN** an ontology whose relationship carries `derived_by: [ "Person.earns >" ]` is saved and exported
- **THEN** it is accepted, the export carries the entry as written, and the save reports it as not evaluated

### Requirement: Ontologies and mappings are stored verbatim
Ontologies SHALL be stored once per store, by name; mappings SHALL be stored per datasource, by name. A document's name SHALL be the `name` it declares, its identity in Ossie (a reference's `name` must equal the referenced document's own `name`); saving it under any other name SHALL be refused, naming both names. Each SHALL be stored as the text it was saved with, and read and exported as that text. Saving a document under a stored name SHALL replace it. Saving an ontology whose name equals a stored ontology's name as Ossie compares identifiers, but not exactly, SHALL be refused naming that ontology, and SHALL store nothing. Deleting a datasource SHALL delete its mappings.

#### Scenario: Byte round trip
- **WHEN** `foaf_owl_import.yaml`, with its comments, `prefixes`, `iri` values and `annotations`, is saved and exported
- **THEN** the export is byte-identical to the file

#### Scenario: Saved under another name
- **WHEN** `flights.ontology.yaml`, which declares `name: Flights`, is saved as ontology `Airlines`, or `flights.mapping.yaml` is saved as mapping `other_mapping`
- **THEN** the save is refused naming the declared and the requested name, and nothing is stored

#### Scenario: Datasource delete
- **WHEN** datasource `flights` holding mapping `flights_mapping` is deleted
- **THEN** the mapping is deleted and ontology `Flights` is kept

#### Scenario: A name another stored ontology answers to
- **WHEN** ontology `PEOPLE` is saved while ontology `People` is stored
- **THEN** the save is refused naming `People`, and nothing is stored
