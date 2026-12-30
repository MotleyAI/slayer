## ADDED Requirements

### Requirement: The SQL flavour shows how a statement passes a variable and reads a list
In the `sql` flavour, `inspect` of a query-backed dataset that takes variables SHALL show, beside them, the statement
that passes them: a `SELECT` from the dataset ending `WITH (variables = (<name> = …))`, naming every required variable.
The help topic `sql_queries` SHALL state that spelling, and SHALL state that `<list>.value` reads a list's elements
without repeating rows while `CROSS JOIN UNNEST` repeats them. The `json` flavour's texts SHALL be unchanged. The
flavour's total surface SHALL stay within its pinned budget, which this change raises by at most 400 characters for
those two statements of the help topic.

#### Scenario: A dataset with a required variable
- **WHEN** a `sql`-flavour server inspects a query-backed dataset requiring `tier`
- **THEN** the reply names `tier` as required and shows a statement ending `WITH (variables = (tier = `

#### Scenario: A dataset with no variable
- **WHEN** it inspects a query-backed dataset that takes none
- **THEN** the reply shows no `WITH (variables`

#### Scenario: The help topic
- **WHEN** a `sql`-flavour server serves `help:sql_queries`
- **THEN** it names `WITH (variables = (` and `.value`

#### Scenario: The JSON flavour
- **WHEN** a `json`-flavour server inspects the same dataset
- **THEN** its reply is exactly today's
