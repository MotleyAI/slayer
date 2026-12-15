## MODIFIED Requirements

### Requirement: Stored queries, refinement and conformances
A saved query or query-backed dataset holding a concept query SHALL be stored as written, validated when saved as any stored query is, and rewritten each time it is read. A refinement SHALL NOT take `ontology`; its clauses SHALL merge into the saved query's final stage and be read under that stage's ontology. Under `conformance="ossie-l3"` a query carrying `ontology` SHALL fail with `E_INVALID_QUERY`, as every key outside Ossie's query shape does. A SLayer SQL statement SHALL carry the field as the trailing setting `ontology` (`lang/extensions`).

#### Scenario: A stored concept query
- **WHEN** a query-backed dataset `delays` is saved from `{"ontology": "Flights", "dimensions": [{"field": "Airport.code", "alias": "code"}, {"field": "Airport.average_departure_delay", "alias": "d"}]}`, exported, and read as a population with metric `max(delays.d)`
- **THEN** the export holds the query as written, and the read returns the largest average

#### Scenario: A refinement of a saved concept query
- **WHEN** that saved query runs by name with the refinement `{"filters": "Airport.city.name = 'Atlanta'"}`
- **THEN** it returns Atlanta's airports only

#### Scenario: A refinement cannot set the ontology
- **WHEN** a refinement carries `ontology`
- **THEN** it fails with the typed error naming the key

#### Scenario: Layer 3 refuses the field
- **WHEN** `{"ontology": "Flights", "metrics": ["Flight.id"]}` runs under `ossie-l3`
- **THEN** it fails with `E_INVALID_QUERY`

#### Scenario: A statement and back
- **WHEN** the concept query of the first scenario of this capability is printed as SLayer SQL and the statement is run
- **THEN** the statement carries `WITH (ontology = 'Flights', native_names = TRUE)` and returns the query's rows
