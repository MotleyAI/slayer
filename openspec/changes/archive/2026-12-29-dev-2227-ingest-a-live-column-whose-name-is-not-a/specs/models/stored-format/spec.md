## ADDED Requirements

### Requirement: A column field is stored in Ossie's spelling

A field with no `expression` SHALL be stored with its core `expression.sql` naming the column the field reads, as
`models/field-expressions` › "A field reads its own column the same way in every position" denotes it on the
datasource's database: the field's name written bare when it is a letter or `_`, then letters, digits or `_`, and
SLayer reads it back as the same column; else the column's name double-quoted, each double quote in it written twice.
It SHALL carry no dialect entry for that form. A loaded field whose core `expression.sql` is so spelled, or is its own
name as written (as earlier releases stored it), and that carries no other form, SHALL load with no `expression`.
Saving, loading and saving again SHALL write the same file. A file written by an earlier release SHALL load and query
the same columns with no migration.

#### Scenario: A hyphenated column field
- **WHEN** a DuckDB dataset with field `a-b` and no expression is saved
- **THEN** its stored field is `name: a-b` with `expression: {sql: '"a-b"'}`, it loads with no expression, and saving it again writes the same file

#### Scenario: A column field with a space is stored in core
- **WHEN** a DuckDB dataset with field `Unit Price` and no expression is saved
- **THEN** its stored `expression.sql` is `'"Unit Price"'` and it has no `DUCKDB` dialect entry

#### Scenario: A folded dollar-sign name
- **WHEN** a Snowflake dataset with field `a$b` and no expression is saved
- **THEN** its stored `expression.sql` is `'"A$B"'`, and it loads with no expression

#### Scenario: A quoted expression that is not the field's own column stays
- **WHEN** a Snowflake dataset with field `foo` of expression `"foo"` is saved and loaded
- **THEN** the field still has expression `"foo"` and reads the lower-case column `foo`

#### Scenario: A file written by an earlier release
- **WHEN** a store holds a DuckDB dataset written by an earlier release with field `a-b` stored as `expression: {sql: a-b}`, and field `Unit Price` stored as a `DUCKDB` dialect entry `"Unit Price"` with `expression: Unit Price` in its `SLAYER` entry
- **THEN** both fields load with no expression, `sum(t."a-b")` and `sum(t."Unit Price")` return their columns' sums, and the next save writes `'"a-b"'` and `'"Unit Price"'` in core
