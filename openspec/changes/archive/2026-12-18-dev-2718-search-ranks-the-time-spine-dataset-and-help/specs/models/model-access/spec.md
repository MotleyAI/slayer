## MODIFIED Requirements

### Requirement: Memories follow the models they link to

A memory's linked models SHALL be the models named by its `<datasource>.<dataset>[.<leaf>]` entities plus the models its example query reads. Datasource-only entities, `memory:` references and `help:` references SHALL link no model. For a non-bypass caller, a memory SHALL be hidden iff it links at least one model and every linked model exists in the full store but is invisible. A visible memory SHALL be returned without entities naming invisible models (or their columns and measures) or hidden memories, and without its example query when that query reads an invisible model. Query-resolution warnings SHALL NOT fire for a query withheld this way.

#### Scenario: A memory linked only to a hidden model is hidden

- **WHEN** a `{fin}` caller lists memories and one memory's entities are all `hr` entities
- **THEN** that memory is absent, and fetching it by id fails as not found

#### Scenario: A mixed memory is visible without the hidden parts

- **WHEN** a memory links `hr` and `fin`, and its example query reads `hr`
- **THEN** a `{fin}` caller sees the memory with only its `fin` entities and with no example query

#### Scenario: Unlinked memories stay visible

- **WHEN** a caller with no tags lists memories
- **THEN** memories whose entities are only datasources, `memory:` references or `help:` references are listed
