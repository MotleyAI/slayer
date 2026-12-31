## ADDED Requirements

### Requirement: An explain plan and a dry run are never cut
A reply of the `query` tool with `explain=True` or `dry_run=True` SHALL hold the whole plan or SQL, for a native query
or a statement, with or without a limit, in every output format, and SHALL never carry a truncation notice. The SQL
they show SHALL carry the pushed limit as Requirement: Cap push-down into the generated query requires.

#### Scenario: A large explain plan
- **WHEN** `explain=True` without `limit` yields a plan of more than 20 rows
- **THEN** every plan row is returned and no truncation notice appears

#### Scenario: An explain plan over the ceiling
- **WHEN** `explain=True` prints a plan longer than 20,000 characters
- **THEN** the reply holds the whole plan and no truncation notice

#### Scenario: Dry run unaffected
- **WHEN** `dry_run=True`
- **THEN** the response contains the SQL and never a truncation notice

## MODIFIED Requirements

### Requirement: Explicit limit is trusted verbatim

When the caller passes an explicit `limit`, the MCP layer SHALL return the rows as executed, with no response-side truncation to a row count and no row-cap truncation notice — regardless of how many rows come back — subject only to Requirement: A response is capped at 20,000 characters. An `explain` plan is returned whole (Requirement: An explain plan and a dry run are never cut).

#### Scenario: Explicit limit honored

- WHEN `query` runs with `limit=25` against a result with 30 available rows
- THEN 25 rows are returned and no truncation notice appears

#### Scenario: Explicit small limit

- WHEN `query` runs with `limit=5`
- THEN 5 rows are returned and no truncation notice appears

#### Scenario: Rows exceeding an explicit limit are not sliced by the MCP layer

- WHEN the engine returns more rows than an explicit `limit` (e.g. a mocked execution) and the reply is within 20,000 characters
- THEN the MCP layer neither slices the rows nor adds a truncation notice

#### Scenario: Explain with explicit limit untouched

- WHEN `query` runs with `explain=True` and an explicit `limit`, and the plan has more rows than the limit
- THEN all plan rows are returned and no truncation notice appears

### Requirement: A statement is capped unless it sets its own row limit
When the `query` tool runs a statement (`sql`), it SHALL run it with `row_cap` 20 (`lang/entry-point`): a statement
whose outermost query sets no `LIMIT` or `FETCH` SHALL reply with at most 20 rows, the generated SQL limiting the rows
to 21, and a reply cut short SHALL carry the truncation notice (Requirement: Truncation notice content and rendering)
whose hint says to add a `LIMIT` to the statement. A statement's own row limit SHALL be trusted verbatim, with no
response-side cut to a row count and no row-cap notice, subject only to Requirement: A response is capped at 20,000
characters. A `DESCRIBE` SHALL be capped the same way; an explain plan and a dry run SHALL never be cut nor carry the
notice. The tool SHALL NOT read or rewrite the statement's text to apply the cap.

#### Scenario: A statement without a limit
- **WHEN** `query` is called with `sql="SELECT id FROM t ORDER BY id"`, `t` a dataset of 30 rows, and again with `dry_run=true`
- **THEN** the first reply holds 20 rows and a truncation notice naming `LIMIT`, and the second's SQL limits the rows to 21 and carries no notice

#### Scenario: A statement with its own limit
- **WHEN** `query` is called with the same statement ending `LIMIT 25`
- **THEN** the reply holds 25 rows and no truncation notice

### Requirement: A response is capped at 20,000 characters
Every reply of the MCP `query` tool that returns data rows SHALL be at most 20,000 characters, after the row cap of this
capability, apart from the SQL that `show_sql` prints, which is never cut: for a native query or a statement, with or
without an explicit limit, in every output format. When the reply holding every row would be longer, the tool SHALL drop whole rows from the
end, keeping the rows' order, until the reply with its truncation notice fits; when even the reply with no rows does
not fit, it SHALL return no rows and the notice. The notice SHALL say the reply is capped at 20,000 characters and
give the fix: aggregate, bucket the time, select fewer columns, or page with `OFFSET` for a statement and `offset` for a
native query. An explain reply and a dry run SHALL never be cut. REST and the other surfaces SHALL be unchanged.

#### Scenario: An explicit limit over the ceiling
- **WHEN** `query` runs a statement ending `LIMIT 1000` whose 1000 rows render to more than 20,000 characters, in each of `markdown`, `csv` and `json`
- **THEN** each reply is at most 20,000 characters, holds the first rows of the result in order, and ends with the truncation notice saying how many of the 1000 rows it shows, the 20,000-character cap and `OFFSET`

#### Scenario: A native query over the ceiling
- **WHEN** `query` runs a native query with `limit` 1000 whose rows render to more than 20,000 characters
- **THEN** the reply is cut the same way and its notice names `offset`

#### Scenario: A reply within the ceiling
- **WHEN** a reply with every row is at most 20,000 characters
- **THEN** it is returned whole, with no truncation notice

#### Scenario: Both caps
- **WHEN** a statement without a limit returns more than 20 rows, and its first 20 rows render to more than 20,000 characters
- **THEN** the reply holds fewer than 20 rows and one truncation notice saying more rows exist

#### Scenario: Fixed content over the ceiling
- **WHEN** `show_sql=True` prints more than 20,000 characters before any row
- **THEN** the reply holds no rows and the truncation notice

#### Scenario: Dry run unaffected by the ceiling
- **WHEN** `dry_run=True` prints SQL longer than 20,000 characters
- **THEN** the reply is the whole SQL and carries no truncation notice

### Requirement: Truncation notice content and rendering

The truncation notice SHALL state the returned row count, say that more rows exist — with their total when every row of the result was fetched — and tell the caller how to get more rows; a cut by Requirement: A response is capped at 20,000 characters SHALL also say so. It SHALL appear in every output format through the warnings channel: the markdown `Warnings:` block, a leading `#` comment line in csv, and a warning entry with kind `"truncated"` in the json `{"data", "warnings"}` payload. It SHALL coexist with other warnings, appended last. One reply SHALL carry at most one truncation notice.

#### Scenario: Markdown notice

- WHEN a truncated result is formatted as markdown
- THEN the output ends with a `Warnings:` block containing "showing first 20 rows — more rows exist" and a hint to pass a higher `limit`

#### Scenario: CSV notice

- WHEN a truncated result is formatted as csv
- THEN a leading `#` comment line carries the notice and the data rows below keep a uniform column count

#### Scenario: JSON notice

- WHEN a truncated result is formatted as json
- THEN the payload has the `{"data", "warnings"}` shape and `warnings` contains an entry with `kind == "truncated"` and the returned row count

#### Scenario: Coexists with other warnings

- WHEN a truncated result already carries an engine warning
- THEN both warnings render in every format and the truncation notice comes last

#### Scenario: Warning round-trips through the union

- WHEN a response carrying the truncation warning is serialized and re-validated
- THEN the warning deserializes back to the truncation kind with its fields intact

#### Scenario: A size cut states the total

- WHEN a statement with `LIMIT 1000` returns 1000 rows and the reply is cut to fit 20,000 characters, in each format
- THEN the one truncation notice comes last and states the rows shown and the total of 1000

## REMOVED Requirements

### Requirement: Explain plan rows capped without a limit
**Reason**: the row cap and the size cap apply to data rows only.
**Migration**: Requirement: An explain plan and a dry run are never cut.
