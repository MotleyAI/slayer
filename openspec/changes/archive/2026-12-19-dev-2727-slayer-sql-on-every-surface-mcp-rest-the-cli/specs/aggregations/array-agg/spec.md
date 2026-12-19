## MODIFIED Requirements

### Requirement: Strict conformance refuses ARRAY_AGG

Under `ossie` (filters) and `ossie` (SLayer SQL statement expressions), every `ARRAY_AGG` form — plain, `DISTINCT`, with `ORDER BY`, with `FILTER` or under `OVER` — SHALL be refused as a function `OSSIE_SQL_2026` does not define. Under the default conformance a document's portable `sql` holding `ARRAY_AGG` SHALL stay valid.

#### Scenario: Refused under strict conformance
- **WHEN** an `ossie` query's filter, and an `ossie` statement's expression, each hold `ARRAY_AGG(status)`, `ARRAY_AGG(DISTINCT status)` or `ARRAY_AGG(status ORDER BY placed)`
- **THEN** each is refused, naming `ARRAY_AGG` as not an `OSSIE_SQL_2026` function

#### Scenario: Valid in a document under the default conformance
- **WHEN** a document's metric has the portable `sql` `ARRAY_AGG(DISTINCT status)`
- **THEN** the document loads and saves with no validity error
