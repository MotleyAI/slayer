## MODIFIED Requirements

### Requirement: SLAYER_NOW pins the default clock

An engine built without an explicit clock SHALL read the environment variable `SLAYER_NOW` once, when it is built, and use it as its clock: a naive ISO-8601 datetime pins "now" to that wall-clock reading, a date-only value pins midnight of that day, and an unset, empty or whitespace-only value leaves the host's local wall clock in place. An explicit clock SHALL take precedence over `SLAYER_NOW`. A timezone-aware value or an unparseable value SHALL be rejected when the engine is built, with an error naming `SLAYER_NOW` and the offending value. This holds for every surface that builds an engine — MCP server, REST server, CLI commands, Flight SQL and Postgres facades, Python client. The `slayer` CLI SHALL validate `SLAYER_NOW` before running any command, and the MCP and REST server factories SHALL validate it before ingesting, so an invalid value causes no side effects. The pin covers every use of "now": relative tokens, and the `whole_periods_only` and time-spine default upper bounds.

#### Scenario: A pinned datetime drives relative tokens

- **WHEN** `SLAYER_NOW=2025-07-15T12:00:00`, an engine is built without a clock, and a query filters `ordered_at = 'last 3 months'` over rows dated 2025-03-31, 2025-04-01, 2025-06-30 and 2025-07-01
- **THEN** exactly the 2025-04-01 and 2025-06-30 rows are returned, by executed values on SQLite

#### Scenario: A date-only value pins midnight

- **WHEN** `SLAYER_NOW=2025-07-15` and filters use `today` and `last 6 hours` on a TIMESTAMP column
- **THEN** they resolve to `[2025-07-15, 2025-07-16)` and `[2025-07-14 18:00:00, 2025-07-15 00:00:00)`

#### Scenario: An unset or blank value keeps the host clock

- **WHEN** `SLAYER_NOW` is unset, empty, or whitespace-only and an engine is built without a clock
- **THEN** "now" is the host's local wall-clock time at execution

#### Scenario: An explicit clock wins

- **WHEN** `SLAYER_NOW` is `2025-07-15T12:00:00` or an invalid value, and an engine is built with an explicit clock reading `2026-09-29 12:00:00`
- **THEN** the engine builds without error and relative tokens resolve against `2026-09-29 12:00:00`

#### Scenario: A timezone-aware value is rejected

- **WHEN** `SLAYER_NOW` is `2025-07-15T12:00:00Z` or `2025-07-15T12:00:00+02:00` and an engine is built without a clock
- **THEN** building fails with an error naming `SLAYER_NOW`, the value, and that a naive wall-clock datetime is required

#### Scenario: An unparseable value is rejected

- **WHEN** `SLAYER_NOW` is `yesterday-ish` and an engine is built without a clock
- **THEN** building fails with an error naming `SLAYER_NOW` and the value

#### Scenario: The variable is read when the engine is built

- **WHEN** an engine is built under `SLAYER_NOW=2025-07-15T12:00:00`, the variable is then changed to `2026-01-10T09:00:00`, and the engine executes a relative-token query; then a second engine is built
- **THEN** the first engine resolves against `2025-07-15 12:00:00` and the second against `2026-01-10 09:00:00`

#### Scenario: The MCP query tool honours the pin

- **WHEN** `SLAYER_NOW=2025-07-15T12:00:00`, an MCP server is created over a storage, and `query` is called with a `'last 3 months'` filter
- **THEN** the rows of `[2025-04-01, 2025-07-01)` are returned

#### Scenario: The REST server and its embedded MCP server honour the pin

- **WHEN** `SLAYER_NOW=2025-07-15T12:00:00` and the REST app is created
- **THEN** `POST /query` with a `'last 3 months'` filter returns the rows of `[2025-04-01, 2025-07-01)`, and the MCP server mounted at `/mcp` resolves against the same pin

#### Scenario: Server factories fail before side effects

- **WHEN** `SLAYER_NOW` is invalid and the MCP server or the REST app is created with startup ingestion requested
- **THEN** creation fails with the `SLAYER_NOW` error, ingestion has not run and the store is unchanged

#### Scenario: The CLI fails before running a command

- **WHEN** `SLAYER_NOW` is invalid and `slayer mcp --demo` or `slayer serve --demo` is run
- **THEN** the process exits non-zero with the error naming `SLAYER_NOW`, and no demo database, datasource or model has been created

#### Scenario: Default upper bounds use the pin

- **WHEN** `SLAYER_NOW=2025-07-15T12:30:00` and a monthly query with `whole_periods_only` and no `date_range` runs over rows from 2025-05 to 2025-07
- **THEN** the July 2025 partial month is excluded, exactly as with an explicit clock reading `2025-07-15 12:30:00`
