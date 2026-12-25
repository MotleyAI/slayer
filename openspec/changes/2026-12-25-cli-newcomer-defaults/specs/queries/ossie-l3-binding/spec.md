## MODIFIED Requirements

### Requirement: Strict results carry their columns in order
Under `ossie` the result SHALL carry, for each column in order and under both result bindings, its name, expression, SQL name, label and format, on every surface: the engine's and both clients' responses, the REST response and the MCP and CLI outputs. A column's label and format SHALL be read by its position, never by its name; a table rendered by MCP, or by the CLI under `--abbreviate-numbers`, SHALL show the columns in order with their own formats; the CLI's default table SHALL show them in order with exact values.

#### Scenario: Equal names keep their own formats
- **WHEN** a strict query reads two metrics whose declared formats differ, both aliased `amount`, with `result_binding="sql"`, through the engine, the remote client, REST, MCP and the CLI
- **THEN** each reports both columns named `amount`, the first with the first metric's format and the second with the second's, and the MCP table and the CLI table under `--abbreviate-numbers` format each column by its own
