## MODIFIED Requirements

### Requirement: Names are stored as written
Every name SHALL be stored exactly as written, as any non-empty string, with no length limit, and SHALL load live (`queries/identifier-case` › Any non-empty string is a name). A dataset, field, metric or relationship name starting with `__slayer_` SHALL be no exception: it SHALL load with no warning, queries SHALL read it, search SHALL list it, and a save SLayer authors that adds one SHALL succeed.

#### Scenario: A dotted field name round-trips
- **WHEN** an Ossie document declares a field named `amount.usd` beside a field `amount`
- **THEN** the document loads with no warning, a query of `sum(orders."amount.usd")` and one of `sum(orders.amount)` both succeed, and exporting reproduces `amount.usd` unchanged

#### Scenario: Every name class round-trips on both built-in stores
- **WHEN** a document whose dataset, field, metric and relationship names hold a space, a dot, a colon, a double quote, a slash, a non-ASCII letter, a keyword and a leading digit is saved to the YAML store and to the SQLite store, and read back
- **THEN** each store returns every name exactly as written, with no warning

#### Scenario: A reserved-prefix name loads inert
- **WHEN** an Ossie document declares a dataset `__slayer_ds`, a field `__slayer_x`, a metric `__slayer_m` and a relationship `__slayer_r`
- **THEN** the document loads with no warning, `inspect` and `datasets_summary` show no warning for any of them, search lists the dataset, field and metric, a query of `sum(orders.__slayer_x)` succeeds, and exporting reproduces each name unchanged

#### Scenario: Authoring a reserved-prefix name is refused
- **WHEN** a dataset tool adds a field named `__slayer_x`, a metric named `__slayer_m` and a relationship named `__slayer_r`, and a dataset named `__slayer_ds` is saved
- **THEN** each save succeeds and the stored document declares each name
