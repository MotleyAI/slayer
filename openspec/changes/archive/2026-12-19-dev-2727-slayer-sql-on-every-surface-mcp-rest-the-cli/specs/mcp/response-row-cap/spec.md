## ADDED Requirements

### Requirement: A statement is capped unless it sets its own row limit
When the `query` tool runs a statement (`sql`), it SHALL run it with `row_cap` 20 (`lang/entry-point`): a statement
whose outermost query sets no `LIMIT` or `FETCH` SHALL reply with at most 20 rows, the generated SQL limiting the rows
to 21, and a reply cut short SHALL carry the truncation notice (Requirement: Truncation notice content and rendering)
whose hint says to add a `LIMIT` to the statement. A statement's own row limit SHALL be trusted verbatim, with no
response-side cut and no notice. A `DESCRIBE` and an explain plan SHALL be capped the same way; a dry run SHALL never
carry the notice. The tool SHALL NOT read or rewrite the statement's text to apply the cap.

#### Scenario: A statement without a limit
- **WHEN** `query` is called with `sql="SELECT id FROM t ORDER BY id"`, `t` a dataset of 30 rows, and again with `dry_run=true`
- **THEN** the first reply holds 20 rows and a truncation notice naming `LIMIT`, and the second's SQL limits the rows to 21 and carries no notice

#### Scenario: A statement with its own limit
- **WHEN** `query` is called with the same statement ending `LIMIT 25`
- **THEN** the reply holds 25 rows and no truncation notice
