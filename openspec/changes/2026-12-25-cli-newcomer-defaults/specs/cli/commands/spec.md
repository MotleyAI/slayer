## ADDED Requirements

### Requirement: slayer inspect infers the kind its reference names
`slayer inspect` SHALL take `--type` as optional. Without it, the kind SHALL be `memory` for a `memory:` reference,
`help` for a `help:` reference, and otherwise the kind the reference resolves to: `datasource` for one segment,
`dataset` for two, and `field`, `metric` or `aggregation` when the resolved leaf is exactly one of them. A reference
whose kind cannot be told, or references of different kinds, SHALL fail with an error that names `--type`. No
reference SHALL list the datasets. An explicit `--type` SHALL behave as before.

#### Scenario: A field without --type
- **WHEN** `slayer inspect orders.amount` runs on a store whose `orders` has a field `amount`
- **THEN** it prints the field, as `--type field` does

#### Scenario: An unknown name
- **WHEN** `slayer inspect nothing_here` runs
- **THEN** it exits 1 with an error that says to pass `--type`

### Requirement: slayer serve binds this machine only by default
`slayer serve` SHALL bind `127.0.0.1` when `--host` is not given. Bound to any address other than `127.0.0.1`,
`localhost` or `::1`, it SHALL print one warning line on stderr that names the address and port and says the server
has no sign-in, and SHALL then serve as before.

#### Scenario: Default bind
- **WHEN** `slayer serve` runs without `--host`
- **THEN** it listens on `127.0.0.1` and prints no sign-in warning

#### Scenario: A wider bind warns
- **WHEN** `slayer serve --host 0.0.0.0` runs
- **THEN** it listens on `0.0.0.0` and prints `warning: slayer serve is listening on 0.0.0.0:5143 with no sign-in…`

## MODIFIED Requirements

### Requirement: Query table output applies number formats
`slayer query` table output SHALL show every value as its exact text, the text the shared value codec gives it, by
default. With `--abbreviate-numbers` it SHALL render each numeric cell through its column's or measure's number
format when the result carries one — the same rendering as the MCP markdown output — and SHALL print other cells as
their plain value. `--format json` output SHALL carry the raw values.

#### Scenario: Currency measure in table and JSON output
- **WHEN** a query returns a measure whose format is currency with precision 2 and value `193647.33`
- **THEN** the default table cell shows `193647.33`, the table cell with `--abbreviate-numbers` shows `$193.65K`,
  and the JSON output carries the unformatted value
