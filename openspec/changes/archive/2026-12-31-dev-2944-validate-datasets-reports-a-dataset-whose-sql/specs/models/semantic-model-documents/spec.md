## ADDED Requirements

### Requirement: Unknown types over a parameterized sql source resolve from the bound source
An untyped field of a dataset whose `sql` source holds `{var}` or `{? ?}` placeholders SHALL be resolved from the source bound as a query passing no variables binds it (`models/schema-drift` › A parameterized sql source is checked as a query without variables binds it). Over a source that cannot be bound the field SHALL stay unknown, as when its probe fails.

#### Scenario: An untyped field over a block-bearing source aggregates
- **WHEN** a dataset with `sql` `SELECT * FROM fx WHERE {? recorded_at <= '{as_of}' ?}` declares field `rate` with no `datatype`, and `rate` is a decimal column
- **THEN** `sum(fx.rate)` returns the column's sum, with and without `as_of` passed
