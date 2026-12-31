## ADDED Requirements

### Requirement: A stored query is printed in the flavour's language
On a `sql`-flavour MCP server, `inspect` and `search` SHALL show a stored query (a memory's example query, a
query-backed dataset's definition) as a SLayer SQL statement: a `sql` code block in markdown, and the statement
text as the query's value in `format="json"`. A stored query that has a stored text SHALL be shown as
`lang/stored-statements` specifies. A stored query with no stored text SHALL be shown as the statement
`lang/printer` writes for it; a multi-stage query, one holding set queries included, SHALL print as one statement. A `json`-flavour server, and `inspect` through REST, the CLI and the Python client,
SHALL return the JSON query.

#### Scenario: A memory's example query on a SQL-flavour server
- **WHEN** a memory holding an example query saved as a query object is inspected on a SQL-flavour server, in
  markdown and in JSON
- **THEN** both show a SLayer SQL statement, and running that statement returns the rows the stored query returns

#### Scenario: A query-backed dataset on a SQL-flavour server
- **WHEN** a dataset backed by a two-stage query saved as JSON stages is inspected on a SQL-flavour server
- **THEN** its definition is shown as one statement, and running it returns the rows of the dataset

#### Scenario: A set query dataset on a SQL-flavour server
- **WHEN** a dataset backed by two stages and a final native set query saved as JSON is inspected on a SQL-flavour server
- **THEN** its definition is shown as one statement, and running it returns the rows of the dataset

#### Scenario: A query saved from a statement
- **WHEN** a dataset saved from a statement is inspected on a SQL-flavour server
- **THEN** its definition is the statement as given, not the statement the printer writes for its stages

#### Scenario: Other surfaces are unchanged
- **WHEN** the same memory is inspected on a JSON-flavour server and through REST
- **THEN** both return its JSON query

## REMOVED Requirements

### Requirement: Stored queries are printed in the flavour's language
**Reason**: The printer refuses no query, so its scenario "A query the printer refuses" has no example, and a scenario leaves a requirement only with it.
**Migration**: The requirement is › A stored query is printed in the flavour's language, without the fallback to the JSON query.
