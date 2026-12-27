# lang/stored-statements Specification

## Purpose
A SLayer SQL statement saved as a memory's example query or as a dataset's query is kept as written beside the JSON
query it converts to, so that its author reads back the statement they wrote while the JSON query stays what runs.

## Requirements

### Requirement: A saved statement's text is stored beside its JSON query
A statement given where a query is saved (`lang/statement-inputs`) SHALL store two things: the statement text,
character for character as given, with no trimming or reformatting, and the JSON query the text converts to. The
JSON query SHALL be stored as a JSON query given directly is stored, and SHALL remain what runs and what entities
are read from. A dataset SHALL hold the text as `source_statement` beside `source_queries`; a memory SHALL hold it
as `query_statement` beside `query`. A JSON query given without a text SHALL store no text, and SHALL remove a text
stored for the entity it replaces the query of. A save that stores no query SHALL store no text.

#### Scenario: A dataset keeps its statement
- **WHEN** a dataset is created with `query` set to a statement holding a comment, a line break and two spaces
  between keywords, through the MCP tool in both flavours, the REST endpoint, the CLI and the Python client
- **THEN** each stores the dataset with `source_statement` equal to the given text character for character, and
  with the stages the statement converts to

#### Scenario: A memory keeps its statement
- **WHEN** a memory is saved with `linked_entities` set to a statement, on every surface
- **THEN** each stores the memory with `query_statement` equal to the given text, and with the JSON query and the
  entities a save of that JSON query stores

#### Scenario: A JSON query replaces a statement
- **WHEN** a dataset saved from a statement is edited with `source_queries` given as JSON stages, and a memory
  saved from a statement is saved again under its id with a query object
- **THEN** each stores the new query and no text

#### Scenario: A memory saved again with entities
- **WHEN** a memory saved from a statement is saved again under its id with a list of entities
- **THEN** it stores no query and no text

### Requirement: A save that gives a text and a JSON query is checked
A dataset save that gives both `source_statement` and `source_queries` as JSON stages SHALL store both when the
text converts to those stages, compared as stored. It SHALL be refused otherwise, storing nothing, with a message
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

### Requirement: A stored statement is shown as written on a SQL-flavour server
On a `sql`-flavour MCP server, `inspect` and `search` SHALL show a stored query that has a stored text as that
text, character for character: in a `sql` code block in markdown, and as the query's value in `format="json"`. Each
such read SHALL convert the text again, as a save converts it and for the caller reading it, and compare the result
with the stored query. When they differ, or the text no longer converts, the reply SHALL still show the stored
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

### Requirement: Other surfaces return the text as a field
REST, the CLI and the Python client SHALL return the stored text wherever they return the entity holding it: a
dataset read (`source_statement`) and a search hit of a memory (`query_statement`), beside the JSON query, which
SHALL be returned as before. An entity with no stored text SHALL be returned without the field. These reads SHALL
return the stored pair without converting the text. An `inspect` through REST, the CLI and the Python client, and
an `inspect` and a `search` on a `json`-flavour MCP server, SHALL reply as before this change, holding no text.

#### Scenario: A dataset read on the data surfaces
- **WHEN** a dataset saved from a statement is read through the REST dataset endpoint, `slayer datasets show` and
  the client's dataset read
- **THEN** each returns `source_statement` equal to the given text and `source_queries` as the stored stages

#### Scenario: A search hit on the data surfaces
- **WHEN** a memory saved from a statement is found through the REST search endpoint, the CLI search in JSON and
  the client's search
- **THEN** each hit holds `query_statement` equal to the given text and `query` as the stored JSON query

#### Scenario: A JSON-flavour server
- **WHEN** the same dataset and memory are inspected and searched on a JSON-flavour MCP server
- **THEN** each reply equals the reply for the same entity saved from the JSON query, and holds no text

### Requirement: The text follows its query
A stored text SHALL be kept, unchanged and unchecked, by every write of its entity that gives no query: an edit of
another attribute, a cascade that rewrites the entity, a sampled-value update, a move of a dataset between models
or into a document, and a store upgrade. Where the access view withholds a memory's query from a reader it SHALL
withhold the text with it, and a save through that view SHALL restore both together. An Ossie export SHALL carry a
dataset's text in its `SLAYER` entry, and an import of that export SHALL store the same text. After every upgrade
of a stored query, a text stored with that query before the upgrade SHALL still convert to the upgraded query.

#### Scenario: An edit of another attribute
- **WHEN** a dataset saved from a statement has its description edited
- **THEN** its stored text and stages are unchanged

#### Scenario: A cascade
- **WHEN** a memory saved from a statement also tags a dataset, and that dataset is deleted
- **THEN** the memory loses the tag and keeps its query and its text

#### Scenario: A withheld query
- **WHEN** a memory saved from a statement reading a dataset hidden from a reader is read through that reader's
  access view, and saved back through it
- **THEN** the reader sees neither the query nor the text, and the store holds both as before

#### Scenario: An export and an import
- **WHEN** a dataset saved from a statement holding a line break is exported as Ossie and the export is imported
  into an empty store
- **THEN** the imported dataset holds the same text and the same stages

#### Scenario: A load keeps the text true
- **WHEN** statements that use a time granularity, a custom time bucket, a typed literal, an unqualified dataset
  name and a query-scoped extension field are each saved as a dataset and, where one query, as a memory, and the
  store is opened again
- **THEN** a SQL-flavour inspect shows each statement with no warning

#### Scenario: A store written by the release that introduces the text
- **WHEN** a frozen store of statement-backed datasets and memories, written by the release that introduces the
  text, is loaded by the current code
- **THEN** every text converts to its upgraded stored query, and a SQL-flavour inspect shows it with no warning

### Requirement: An entity stored without a text reads as before
A memory and a dataset stored before this change, and one saved from a JSON query after it, SHALL load, run, and be
returned by every surface exactly as before this change, and a save of one without edits SHALL leave its stored
text byte for byte unchanged.

#### Scenario: A store written before this change
- **WHEN** a store holding a query-backed dataset and a query memory, written before this change, is loaded,
  inspected on both flavours, searched, and each entity is saved without edits
- **THEN** every reply equals the reply before this change, no upgrade is reported, and the stored files are
  unchanged
