## MODIFIED Requirements

### Requirement: Rule expressions are kept, not interpreted
`requires` and `derived_by` expressions, at document, concept and relationship level, SHALL be stored and exported exactly as written. They SHALL be read when the ontology is saved (`ontologies/concept-queries` › One reader of the formula language), and no reading SHALL refuse the save or change the stored text: an expression that does not read, or that SLayer does not evaluate, SHALL be reported (`ontologies/concept-queries` › Rule readings are reported and never refuse a save).

#### Scenario: Flights rules are kept
- **WHEN** `flights.ontology.yaml` is saved and exported
- **THEN** it is accepted, and the export carries `Delay == AVG[Flight.departure_delay WHERE Airport == Flight.route.departure GROUP BY Airport]` and `COUNT[Airport] > 0` as written

#### Scenario: A rule that does not read is kept
- **WHEN** an ontology whose relationship carries `derived_by: [ "Person.earns >" ]` is saved and exported
- **THEN** it is accepted, the export carries the entry as written, and the save reports it as not evaluated
