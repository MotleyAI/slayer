## MODIFIED Requirements

### Requirement: The REST query endpoint reports a database failure by class

When the database fails while `POST /query` runs a query, the endpoint SHALL answer HTTP 502 with the body `{"detail": {"error": "database_error", "kind": <kind>}}`. `kind` SHALL be `unavailable` when the database cannot be reached, `authentication` when it refuses the credentials, `refused` when a statement is refused as not a read, `not_found` when a named object does not exist, `timeout` when a statement is cancelled at the statement timeout, and `query_failed` for any other database failure. The answer SHALL be the same when the request asks for strict Ossie conformance (`conformance=ossie-l3`), because Ossie defines error codes for a refused query only. The endpoint's OpenAPI description SHALL list the 502 answer. The body SHALL NOT carry the failure's message; the server SHALL log it.

#### Scenario: Database unreachable
- **WHEN** `POST /query` runs a valid query and the datasource's database cannot be reached
- **THEN** the answer is HTTP 502 with `{"detail": {"error": "database_error", "kind": "unavailable"}}`, and the body holds no host, credential or SQL text

#### Scenario: The database rejects the statement
- **WHEN** `POST /query` runs a query whose generated SQL the database rejects
- **THEN** the answer is HTTP 502 with `kind` `query_failed`

#### Scenario: The other failure kinds
- **WHEN** `POST /query` runs a query and the database refuses the credentials, or a statement is refused as not a read, or a named object does not exist
- **THEN** the answer is HTTP 502 with `kind` `authentication`, `refused` and `not_found` in turn, and no body holds the failure's message

#### Scenario: A statement that times out
- **WHEN** `POST /query` runs a query whose statement is cancelled at the statement timeout
- **THEN** the answer is HTTP 502 with `kind` `timeout`

#### Scenario: Strict conformance
- **WHEN** `POST /query?conformance=ossie-l3` runs a valid query and the datasource's database cannot be reached
- **THEN** the answer is HTTP 502 with `{"detail": {"error": "database_error", "kind": "unavailable"}}`

#### Scenario: The OpenAPI description
- **WHEN** a client reads the server's OpenAPI description
- **THEN** `POST /query` lists a 502 response
