## MODIFIED Requirements

### Requirement: A save that gives a text and a JSON query is checked
A dataset save that gives both `source_statement` and `source_queries` as JSON stages SHALL store both when the
text converts to those stages, compared as stored; two query lists SHALL compare equal when one becomes the other
by renaming its stages, and each stage's columns, one to one. It SHALL be refused otherwise, storing nothing, with a message
that names both fixes: remove `source_statement` to keep the JSON query, or give the statement alone to store the
query it converts to. A save that gives `source_statement` and no `source_queries` SHALL be read as a save of that
statement. A save that gives a statement as `source_queries` and a different text as `source_statement` SHALL be
refused.

#### Scenario: A dataset read and saved back
- **WHEN** a dataset saved from a statement is read through REST, the CLI and the Python client, and what was read
  is saved back without its `fields`, which a query-backed dataset's save refuses
- **THEN** each save succeeds and the stored text and stages are unchanged

#### Scenario: The stages were edited
- **WHEN** a dataset saved from a statement is read through REST, a filter is added to its `source_queries`, and it
  is saved back with its `source_statement` and without its `fields`
- **THEN** the save fails naming both fixes, and the stored dataset is unchanged

#### Scenario: The text alone
- **WHEN** a dataset is saved through REST with `source_statement` set to a statement and no `source_queries`
- **THEN** it is stored with that text and the stages the statement converts to

#### Scenario: A text stored before a generated name changed
- **WHEN** a dataset stored with a statement that joins a subquery, its stages naming that subquery's columns `_4`,
  `_5`, `_6`, and a dataset stored from a `UNION` statement, its stages naming the column `_2`, are each read and
  saved back
- **THEN** each save succeeds and the stored text and stages are unchanged

### Requirement: A stored statement is shown as written on a SQL-flavour server
On a `sql`-flavour MCP server, `inspect` and `search` SHALL show a stored query that has a stored text as that
text, character for character: in a `sql` code block in markdown, and as the query's value in `format="json"`. Each
such read SHALL convert the text again, as a save converts it and for the caller reading it, and compare the result
with the stored query as a save compares them. When they differ, or the text no longer converts, the reply SHALL still show the stored
text, and SHALL carry a warning that names the entity, says whether the text no longer converts (with the
statement's own error) or converts to a different query, says that the stored query is what runs, and names saving
the statement again as the fix; in `format="json"` the reply SHALL also carry the stored JSON query. A read SHALL
NOT change what is stored, and SHALL NOT replace the stored query by the text's conversion. The printer SHALL write
a stored query only when no text is stored for it. A view that shows no query SHALL show no text.

#### Scenario: A dataset's statement is read back
- **WHEN** a dataset saved from a two-CTE statement is inspected on a SQL-flavour server, in markdown and in JSON
- **THEN** both show the statement exactly as given, with no warning

#### Scenario: A memory's statement is read back
- **WHEN** a memory saved from a statement is inspected, is listed in the learnings of an entity it reads, and is
  returned as a search hit, on a SQL-flavour server
- **THEN** each shows the statement exactly as given

#### Scenario: A set statement
- **WHEN** a dataset saved from a `UNION` statement is inspected on a SQL-flavour server
- **THEN** its definition is shown as that statement

#### Scenario: The text no longer converts
- **WHEN** a dataset is saved from a statement reading dataset `emp`, `emp` is then deleted, and the saved dataset
  is inspected on a SQL-flavour server
- **THEN** the reply shows the statement as given and a warning holding the statement's error and the fix, and
  what is stored is unchanged

#### Scenario: The text converts to a different query
- **WHEN** a stored dataset holds a text and stages that the text does not convert to, and it is inspected on a
  SQL-flavour server in JSON
- **THEN** the reply shows the text, the stored JSON query and a warning saying the text converts to a different
  query

#### Scenario: A query saved as JSON
- **WHEN** a dataset saved from JSON stages is inspected on a SQL-flavour server
- **THEN** its definition is the statement the printer writes for it, as before this change

#### Scenario: A text stored before a generated name changed
- **WHEN** those two datasets are inspected on a SQL-flavour server
- **THEN** each shows its statement with no warning
