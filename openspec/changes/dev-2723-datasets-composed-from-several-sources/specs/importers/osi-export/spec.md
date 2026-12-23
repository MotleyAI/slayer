## ADDED Requirements

### Requirement: A composite dataset exports with its definition in the extension

A composite dataset (`models/composite-datasets`) SHALL export as a dataset whose core `source` is the SQL of its rows
and its own fields, with its `composite` definition in its `SLAYER` entry; the export report SHALL list it as held in
the extension. Exported without extensions it SHALL be that SQL-backed dataset alone, and the report SHALL say its
members, bindings and exposure were not exported. Imported back with extensions, it SHALL load as the composite it
was.

#### Scenario: A key composite with extensions
- **WHEN** the composite shop is exported and imported into a fresh store
- **THEN** `customer` loads as a `key` composite over `profiles`, `acquisition` and `delivery`, and
  `count(customer.*)` returns 5

#### Scenario: Without extensions
- **WHEN** the same export runs with extensions disabled
- **THEN** `customer` is exported as an SQL-backed dataset with fields `id`, `plan`, `channel` and `zone`, the report
  names what was left out, and the document validates against the vendored schema
