## ADDED Requirements

### Requirement: A JSON reply's warnings carry their sentence and no empty field
In a `json` reply of the query tool, in both flavours and with `explain` or `dry_run`, each warning SHALL carry under
`message` the sentence the markdown reply prints for it, and SHALL omit every field whose value is null, an empty
string, an empty list or an empty map; `false` and `0` SHALL stay. For a warning kind that has a `message` field of its
own, the reply's `message` SHALL be that sentence. The markdown and csv replies, and the warnings a REST, CLI or Python
caller receives, SHALL be unchanged.

#### Scenario: An associated warning
- **WHEN** a statement whose reply carries an associated warning is answered with `format="json"`
- **THEN** the warning has `kind`, `metric`, `dimensions`, a non-empty `message` equal to its markdown sentence, and no `non_cell_keys`

#### Scenario: A truncation notice
- **WHEN** a result cut at the row cap, its total unknown, is answered with `format="json"`
- **THEN** its `truncated` warning has `returned_rows` and `message`, and neither `total_rows` nor `max_chars`

#### Scenario: Every warning kind
- **WHEN** each warning kind is serialized for a json reply
- **THEN** it has `kind`, a `message` equal to its sentence, and no null or empty field

#### Scenario: Zero and false stay
- **WHEN** a warning holds a field whose value is `0` or `false`
- **THEN** the reply keeps it

#### Scenario: Other doors are unchanged
- **WHEN** the same response is serialized by the REST API
- **THEN** each warning has exactly today's fields
