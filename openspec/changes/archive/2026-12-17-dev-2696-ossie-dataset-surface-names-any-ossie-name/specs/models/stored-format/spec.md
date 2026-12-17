## MODIFIED Requirements

### Requirement: Names are stored as written
Every name SHALL be stored exactly as written, as any non-empty string, with no length limit, and SHALL load live (`queries/identifier-case` › Any non-empty string is a name). The one name SLayer cannot reference yet is a dataset, field, metric or relationship name starting with `__slayer_`: it SHALL load inert, with a structured load warning naming it, visible on `inspect` and `datasets_summary`: no query reads it, search does not list it, the rest of its model loads, and its text round-trips. A save SLayer authors that adds such a name SHALL be refused with a typed error naming it.

#### Scenario: A dotted field name round-trips
- **WHEN** an Ossie document declares a field named `amount.usd` beside a field `amount`
- **THEN** the document loads with no warning, a query of `sum(orders."amount.usd")` and one of `sum(orders.amount)` both succeed, and exporting reproduces `amount.usd` unchanged

#### Scenario: Every name class round-trips on both built-in stores
- **WHEN** a document whose dataset, field, metric and relationship names hold a space, a dot, a colon, a double quote, a slash, a non-ASCII letter, a keyword and a leading digit is saved to the YAML store and to the SQLite store, and read back
- **THEN** each store returns every name exactly as written, with no warning

#### Scenario: A reserved-prefix name loads inert
- **WHEN** an Ossie document declares a field named `__slayer_x` beside a field `amount`
- **THEN** the document loads with a warning naming `__slayer_x`, a query of `sum(orders.amount)` succeeds, and exporting reproduces `__slayer_x` unchanged

#### Scenario: Authoring a reserved-prefix name is refused
- **WHEN** a dataset tool adds a field named `__slayer_x`
- **THEN** the save fails with the typed error naming it, and nothing is stored
