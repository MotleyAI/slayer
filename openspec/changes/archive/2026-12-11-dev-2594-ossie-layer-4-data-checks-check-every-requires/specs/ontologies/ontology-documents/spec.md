## MODIFIED Requirements

### Requirement: Mapping expressions are row-level Layer 1 over the referenced semantic model
Every mapping `expression` SHALL be read as `<value>` or `<value> WHERE ( <predicate> )`, where the optional predicate keeps only the rows for which it holds. Value and predicate SHALL each be a Layer 1 expression over the fields of the resolved semantic model's datasets, every field qualified by its dataset, with no aggregate and no window; the predicate SHALL be boolean. An expression that does not parse, names an unknown dataset or field, aggregates, uses a window, or has a non-boolean predicate SHALL refuse the mapping, naming its path. Mapping expressions and `requires` and `derived_by` entries are Ossie text, not SLayer input: reading one, when a mapping or ontology is saved, a concept query is rewritten or a check runs, SHALL emit no deprecated-spelling warning (`queries/expression-grammar` › Legacy spellings keep their meaning).

#### Scenario: Filtered expressions
- **WHEN** the flights mapping's `FLIGHT.id WHERE ( FLIGHT.diverted == TRUE )` and the SAP mapping's `CUSTOMER_SALES_AREA.SALES_ORG WHERE ( CUSTOMER_SALES_AREA.DELIVERY_BLOCK <> '' )` are resolved
- **THEN** both are accepted, each as its value with its row filter

#### Scenario: Unknown field
- **WHEN** a mapping expression reads `FLIGHT.departure_delay`, which `FLIGHT` does not declare
- **THEN** the mapping is refused naming the path and the field

#### Scenario: Aggregate
- **WHEN** a mapping expression reads `AVG(FLIGHT.dep_delay)`
- **THEN** the mapping is refused naming the path

#### Scenario: Ossie's == warns nowhere
- **WHEN** the flights mapping, holding `FLIGHT.diverted == TRUE`, is saved, a concept query with filter `Flight.diverted` runs, and `validate_datasets` runs for `flights`
- **THEN** none of them emits a deprecated-spelling warning
