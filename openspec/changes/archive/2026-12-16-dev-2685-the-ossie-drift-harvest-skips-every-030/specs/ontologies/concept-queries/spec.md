## MODIFIED Requirements

### Requirement: Rule readings are reported and never refuse a save
Saving, replacing or editing an ontology that the save-time checks accept (`ontologies/ontology-documents` › Ontologies are checked when saved) SHALL succeed whatever its rules read as, and SHALL return, through every surface that reports save warnings, one `not_evaluated` finding per `derived_by` entry that is not evaluated, naming the ontology, the concept or relationship, the entry and its reason. Saving, replacing or editing a mapping SHALL return the same for the mapping-level reasons of the members rules read or queries could read. `validate_datasets` SHALL list both.

#### Scenario: An ontology with a recursive rule saves
- **WHEN** an ontology holding `ancestor_of` is saved
- **THEN** it is stored as written, and the save returns one finding per entry naming `Person.ancestor_of` and `recursive`

#### Scenario: The flights ontology reports nothing
- **WHEN** `flights.ontology.yaml` is saved
- **THEN** the save returns no `not_evaluated` finding
