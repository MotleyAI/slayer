## ADDED Requirements

### Requirement: A composite dataset exports with its definition in the extension

A composite dataset (`models/composite-datasets`) SHALL export as a document stores it (`models/composite-datasets`
› A composite is stored as written): its core `source` its name and its `composite` definition in its `SLAYER` entry;
the export report SHALL list it once as held in the extension, with no line for each of its own fields. Exported
without extensions it SHALL be an SQL-backed dataset whose `source` returns every row of the composite, with one typed
field per field of the composite (key parts, shared relationships, own fields and flattened fields) and the
composite's primary key; the report SHALL say its members, bindings and exposure were not exported. A composite with
no field of its own SHALL be left out of an export without extensions, and the report SHALL say so. Imported back
with extensions, it SHALL load as the composite it was.

#### Scenario: A key composite with extensions
- **WHEN** the composite shop is exported and imported into a fresh store
- **THEN** the report lists `customer` once as held in the extension, `customer` loads as a `key` composite over
  `profiles`, `acquisition` and `delivery`, and `count(customer.*)` returns 5

#### Scenario: Without extensions
- **WHEN** the same export runs with extensions disabled
- **THEN** `customer` is exported as an SQL-backed dataset with fields `id`, `plan`, `channel` and `zone`, the report
  names what was left out, and the document validates against the vendored schema

#### Scenario: Every row without extensions
- **WHEN** the composite shop is exported without extensions and each exported `source` is run
- **THEN** `customer`'s returns 5 rows and `sales`'s 8

#### Scenario: Flattened fields without extensions
- **WHEN** a `base` composite over `orders` that flattens `customers` is exported without extensions
- **THEN** its fields are `id`, `name`, `tier` and `region_id`, each typed, and its `source` returns 3 rows

#### Scenario: A composite with no fields of its own
- **WHEN** `order_desk` is exported without extensions
- **THEN** it is left out of the document and the report names it
