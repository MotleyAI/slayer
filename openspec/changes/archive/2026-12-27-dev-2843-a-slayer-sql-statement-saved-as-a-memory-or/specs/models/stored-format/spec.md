## ADDED Requirements

### Requirement: A dataset's statement text is stored in the SLAYER entry

A query-backed dataset's statement text (`lang/stored-statements`) SHALL be held in the dataset's `SLAYER` entry, as
`source_statement` beside `source_queries` in its `source`, exactly as given, and SHALL NOT be written to the core
`source`, where Ossie would read it as a query of the database. A payload holding a statement text SHALL be
version 6; every other payload SHALL be written as before this change, so that a dataset with no text is saved byte
for byte as stored. A version-4 or version-5 payload SHALL read as version 6 with no statement text. The dataset's
fingerprint SHALL cover the text. The stored document SHALL stay Ossie-valid. A hand edit of the dataset's core
content that makes its `SLAYER` entry no longer apply SHALL make the text not apply with it.

#### Scenario: A statement text round-trips

- **WHEN** a dataset saved from a statement holding a line break and a quoted identifier is stored in YAML and in
  SQLite, as a standalone dataset and in a model document, and loaded
- **THEN** each `SLAYER` entry holds `source_statement` equal to the given text and is version 6, the core `source`
  is the dataset's name, the document passes the native validity check, and the loaded dataset equals the saved one

#### Scenario: A dataset with no text is unchanged

- **WHEN** a query-backed dataset stored before this change is loaded and saved without edits
- **THEN** its stored text is unchanged and its payload keeps its version

#### Scenario: A text is removed

- **WHEN** a dataset saved from a statement is saved again with JSON stages
- **THEN** its `SLAYER` entry holds no `source_statement` and is written at the version of a dataset that never held one
