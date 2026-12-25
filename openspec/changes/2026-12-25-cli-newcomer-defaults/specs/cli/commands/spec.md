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

### Requirement: slayer query tables show exact numbers
`slayer query`'s table output SHALL show every value as its exact text, the text JSON output carries for it, by
default. `--abbreviate-numbers` SHALL show each number in its column's display format instead (`52K`, `$1.2M`).
JSON output SHALL be unchanged.

#### Scenario: A sum past ten thousand
- **WHEN** `slayer query` sums `250000.25` and `500.5` with the default table format
- **THEN** the cell reads `250500.75`, and with `--abbreviate-numbers` it reads `251K`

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
