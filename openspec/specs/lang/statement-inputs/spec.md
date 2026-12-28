# lang/statement-inputs Specification

## Purpose
Wherever a query is saved or searched by, a SLayer SQL statement is accepted in its place and stored as the JSON
query it converts to, so that an author who writes SLayer SQL never has to write a query object.

## Requirements

### Requirement: A statement is accepted where a query is saved or searched by
The following arguments SHALL accept a SLayer SQL statement as a string, wherever they accept a query object: the
`linked_entities` of saving a memory, the `query` of a search, and the `query` of creating or editing a dataset.
This SHALL hold on every surface that has the argument: the MCP tools in both flavours, the REST endpoints, the CLI
commands and the Python client, local and remote. A string given there SHALL be read as a statement and converted
as `lang/entry-point` converts a statement that is run; what is searched by SHALL be the JSON query of that
conversion, and what is stored SHALL be that JSON query and, beside it, the statement text as
`lang/stored-statements` specifies. A statement that does not parse or does not convert SHALL fail with the
statement's own error and SHALL store nothing.

#### Scenario: A memory saved with a statement
- **WHEN** a memory is saved with `linked_entities` set to
  `SELECT orders.status, SUM(orders.amount) FROM orders WHERE orders.status = 'paid' GROUP BY 1`, through the MCP
  tool, the REST endpoint, the CLI and the Python client
- **THEN** each stores the memory with the JSON query that statement converts to and with the statement text, tags
  it with the entities of that query, and lists it among the example queries of a search

#### Scenario: A search by a statement
- **WHEN** a search is given the same statement as `query`
- **THEN** it returns the hits the search returns for the statement's JSON query

#### Scenario: A dataset created from a statement
- **WHEN** a dataset is created with `query` set to a statement that converts to two stages
- **THEN** the dataset is query-backed by those two stages, holds the statement text, and reading it returns the
  rows the statement returns

#### Scenario: A statement that does not parse
- **WHEN** a memory is saved with `linked_entities` set to `SELEC 1`
- **THEN** the save fails with the statement's syntax error and no memory is stored

### Requirement: A statement that cannot be stored is refused
A statement SHALL be refused where it is saved, with a message that names the reason and says the statement can
still be run, when it holds a positional parameter (`$1`, `?`), and, for a memory, when it converts to a set query
or to more than one stage. The refusal SHALL be decided on the converted result, before anything is stored, and
SHALL be written in SLayer SQL terms.

#### Scenario: A statement with a positional parameter
- **WHEN** a memory is saved, or a dataset created, with a statement containing `$1`
- **THEN** the call fails naming the parameter, and nothing is stored

#### Scenario: A set statement in a memory
- **WHEN** a memory is saved with a `UNION` statement
- **THEN** the save fails saying a memory holds one query, and no memory is stored

#### Scenario: A multi-stage statement in a memory
- **WHEN** a memory is saved with a statement that converts to two stages
- **THEN** the save fails saying a memory holds one query, and no memory is stored
