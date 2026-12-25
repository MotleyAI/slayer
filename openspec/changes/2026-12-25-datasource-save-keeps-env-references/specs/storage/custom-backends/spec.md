## ADDED Requirements

### Requirement: A datasource save keeps the stored environment references
`save_datasource` SHALL write a top-level string value of the stored datasource that holds a `${VAR}` reference back
as stored when the value being saved equals that reference resolved from the environment, on every backend. A
value that differs from the resolved reference SHALL be saved as given.

#### Scenario: An edit of a resolved datasource
- **WHEN** a datasource is stored with `connection_string: postgresql://u:${DB_PASSWORD}@h/db`, `DB_PASSWORD` is
  set, and the datasource `get_datasource` returns is saved with a new description
- **THEN** the stored `connection_string` still reads `${DB_PASSWORD}`, no stored file holds the password, and the
  description is the new one

#### Scenario: A new literal value
- **WHEN** the same datasource is saved with a connection string that does not equal the resolved reference
- **THEN** the new connection string is stored
