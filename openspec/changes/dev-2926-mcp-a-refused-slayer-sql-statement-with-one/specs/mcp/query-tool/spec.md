## ADDED Requirements

### Requirement: The query tool reads a refused statement that has one reading
The `query` tool SHALL run its `sql` argument with `forgiving` on (`lang/entry-point`), in both flavours, on a run, a
dry run and an explain: a statement whose refusals carry a reading SHALL run as read, the reply carrying its `read_as`
warnings in the warnings of the chosen format (`lang/readings`). A statement still refused, and any statement under
`conformance="ossie"`, SHALL be the tool error every other door reports. A tool that stores a statement SHALL never
read it this way: the save SHALL be refused with the fix, storing nothing. No other door SHALL run a statement with
`forgiving`: REST, the CLI, the Python client, the Postgres wire and Flight SQL SHALL refuse it.

The scenarios read the list model of `lang/readings`.

#### Scenario: A statement is read, in each flavour, mode and format
- **WHEN** `query` is called with `sql="SELECT e.value AS t, COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1 ORDER BY 1"` on a server of each flavour, run, with `dry_run=true` and with `explain=true`, in each `format`
- **THEN** each reply is the reply of the same statement reading `e`, plus one `read_as` warning with `written` `e.value` and `read_as` `e`

#### Scenario: Each reading runs on MCP
- **WHEN** `query` is called with `sql` set to `SELECT tier AS limit, COUNT(*) AS n FROM customers GROUP BY 1`, to `SELECT UNNEST(tags) AS t, COUNT(*) AS n FROM customers GROUP BY 1` and to `SELECT buyer.name, COUNT(*) AS n FROM orders o CROSS JOIN products p GROUP BY 1`
- **THEN** each answers with rows and one `read_as` warning

#### Scenario: Warnings keep their order
- **WHEN** `query` is called with `sql="SELECT e.value AS t FROM customers CROSS JOIN UNNEST(tags) AS e"` and a row cap of 1
- **THEN** the reply holds one row, the truncation warning and the `read_as` warning

#### Scenario: A statement still refused
- **WHEN** `query` is called with `sql="SELECT tier AS limit, no_such FROM customers"`
- **THEN** it fails with the tool error starting `SlayerSqlSyntaxError: ` whose fix names `"limit"`, the error REST reports for it

#### Scenario: The strict conformance
- **WHEN** `query` is called with `sql="SELECT tier AS limit, COUNT(*) AS n FROM customers GROUP BY 1"` and `conformance="ossie"`
- **THEN** it fails with the tool error starting `SlayerSqlSyntaxError: `

#### Scenario: A save is never read
- **WHEN** on a server of each flavour a memory is saved with `linked_entities` set to `SELECT tier AS limit, COUNT(*) AS n FROM customers GROUP BY 1`, and a dataset is created with that statement as its query
- **THEN** each fails with the typed syntax error whose fix names `"limit"`, and nothing is stored

#### Scenario: Every other door refuses
- **WHEN** `SELECT e.value AS t FROM customers CROSS JOIN UNNEST(tags) AS e` runs through REST, the CLI, the Python client (local and remote), the Postgres wire and Flight SQL
- **THEN** each fails with the typed column error whose fix names `e`
