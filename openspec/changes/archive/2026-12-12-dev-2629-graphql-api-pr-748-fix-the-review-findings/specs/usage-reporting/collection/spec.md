## ADDED Requirements

### Requirement: A REST database failure is counted by its class
A `POST /query` request that fails because the database failed SHALL be counted under `rest:/query` as failed with the token of the failure's class, `db_error`, as it was when the failure left the route uncaught; the HTTP 502 answer SHALL NOT turn it into the token of a status class.

#### Scenario: The database rejects a REST query
- **WHEN** `POST /query` runs a query whose generated SQL the database rejects, and answers HTTP 502
- **THEN** `rest:/query` gains one error under the token `db_error`, and none under `http_5xx`
