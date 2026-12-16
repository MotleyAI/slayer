# cli/read-only-storage Specification

## Purpose
Defines what a server started with `--read-only-storage` serves, what it refuses, and the guarantee that it never
writes to the store it serves.

## Requirements

### Requirement: Read-only storage is a serve and mcp option
`slayer serve` and `slayer mcp` SHALL take `--read-only-storage`; the environment variable
`SLAYER_READ_ONLY_STORAGE` set to `1`, `true` or `yes` (case- and whitespace-insensitive) SHALL have the same effect.
A server so started is a *read-only server*. *Stored content* is the datasets, datasources, semantic models,
ontologies, ontology mappings, the datasource priority list and memories, together with the sampled values and
embeddings the store persists. `slayer pg-serve` and `slayer flight-serve` SHALL NOT take the option.

#### Scenario: The flag starts a read-only server
- **WHEN** `slayer serve --read-only-storage` runs on a seeded store
- **THEN** the REST server serves the read surface of this capability

#### Scenario: The environment variable starts a read-only server
- **WHEN** `slayer mcp` runs with `SLAYER_READ_ONLY_STORAGE=True` in the environment
- **THEN** the MCP server lists only the read-only tools

#### Scenario: The BI protocol servers do not take the option
- **WHEN** `slayer pg-serve --read-only-storage` runs
- **THEN** the command fails as an unrecognised argument

### Requirement: Startup writes are refused together with read-only storage
A read-only server SHALL refuse to start when `--demo`, `--ingest-on-startup` or `SLAYER_INGEST_ON_STARTUP` is also
given, with a one-line error on stderr naming `--read-only-storage` and the conflicting option, and exit status 1.
The refusal SHALL happen before any storage is opened, so the store is left untouched.

#### Scenario: Demo with read-only storage
- **WHEN** `slayer mcp --demo --read-only-storage` runs
- **THEN** stderr holds one line naming `--read-only-storage` and `--demo`, the exit status is 1, and the storage
  directory is unchanged, not created when absent

#### Scenario: Startup ingest from the environment
- **WHEN** `slayer serve --read-only-storage` runs with `SLAYER_INGEST_ON_STARTUP=1`
- **THEN** stderr holds one line naming `--read-only-storage` and `--ingest-on-startup`, the exit status is 1, and
  the store is unchanged

### Requirement: Opening a store read-only writes nothing
A read-only server SHALL open the YAML or SQLite store without creating, migrating, moving or renaming anything in
it. It SHALL refuse to start, with a one-line error naming the store and `slayer storage upgrade`, when the store
does not exist or would need an open-time layout or schema migration. A store without an embeddings file SHALL read
as holding no embeddings, and no embeddings file SHALL be created.

#### Scenario: A missing store
- **WHEN** `slayer serve --read-only-storage --storage <path>` runs and nothing exists at `<path>`
- **THEN** the command fails with one line naming `<path>`, exit status 1, and nothing is created at `<path>`

#### Scenario: A store in a pre-current layout
- **WHEN** `slayer mcp --read-only-storage` runs on a YAML store in the pre-v4 flat layout
- **THEN** the command fails with one line naming `slayer storage upgrade`, and the store's files are unchanged

#### Scenario: A YAML store without an embeddings file
- **WHEN** a read-only server opens a current YAML store that has no `embeddings.db`
- **THEN** it starts, `search` answers without embeddings, and no `embeddings.db` is created

### Requirement: REST serves no write route under read-only storage
A read-only REST server SHALL register no route that creates, edits or deletes stored content: `POST /datasets`,
`PUT` and `DELETE /datasets/{name}`, their `/models` twins, `POST /semantic-models`, `PUT` and
`DELETE /semantic-models/{data_source}/{name}`, `POST /ontologies`, `PUT` and `DELETE /ontologies/{name}`,
`POST /ontology-mappings`, `PUT` and `DELETE /ontology-mappings/{data_source}/{name}`, `PUT /datasources/priority`,
`POST /datasources`, `DELETE /datasources/{name}`, `POST /ingest`, `POST /memories` and
`DELETE /memories/{memory_id}`. A request to one of them SHALL be answered 405 when its path serves a read method and
404 otherwise, and none of them SHALL appear in the OpenAPI schema. Every other route, the GraphQL routes included,
SHALL answer as on a server without read-only storage.

#### Scenario: A write on a path that also reads
- **WHEN** a client sends `DELETE /datasets/orders` to a read-only REST server
- **THEN** the answer is 405 and the dataset is still stored

#### Scenario: A write-only path
- **WHEN** a client sends `POST /memories` to a read-only REST server
- **THEN** the answer is 404 and no memory is stored

#### Scenario: The OpenAPI schema
- **WHEN** a client fetches `/openapi.json` from a read-only REST server
- **THEN** it lists every read route and none of the write routes, the `/models` twins included

#### Scenario: Read routes are unchanged
- **WHEN** each read route is called with the same request on a read-only server and on a server without read-only
  storage, over the same seeded store
- **THEN** both answer with the same status and body

### Requirement: Every REST route declares whether it writes
Every REST route SHALL be registered with a declaration of whether it changes stored content; a route registered
without one SHALL fail the app build. A pre-2.0 twin route SHALL carry its original's declaration.

#### Scenario: An undeclared route
- **WHEN** the REST app is built with a route registered without a write declaration
- **THEN** building the app fails with an error naming the route

### Requirement: MCP serves only read-only tools under read-only storage
A read-only MCP server, standalone or mounted at `/mcp` of a read-only REST server, SHALL list exactly the tools whose
`readOnlyHint` is true, with their titles, annotations and descriptions. A call to any other tool name SHALL fail as
a call to an unknown tool and SHALL change no stored content.

#### Scenario: The listed tools
- **WHEN** a client lists the tools of a read-only MCP server, standalone or mounted
- **THEN** the tool names are exactly the read-only rows of `mcp/tool-surface`'s annotation table

#### Scenario: A hidden tool is called
- **WHEN** a client calls `save_memory` on a read-only MCP server
- **THEN** the call fails as an unknown tool and no memory is stored

### Requirement: Agent-facing text names only served tools
On a read-only MCP server, the server description, the server instructions, every tool description and every tool
result SHALL name no tool that the server does not list. The server instructions SHALL still satisfy
`mcp/tool-surface` "Server instructions fit the budget and name the help call". The help topics' text is reference
content and SHALL be served unchanged.

#### Scenario: Instructions and descriptions
- **WHEN** a client initializes a session with a read-only MCP server and lists its tools
- **THEN** neither the instructions, the server description nor any tool description names a tool that is not
  listed, and the instructions fit the budget and contain the `memory:help.*` `inspect` call

#### Scenario: Tool results
- **WHEN** `describe_datasource`, an `inspect` of the datasource collection on a store without datasources, and a
  `recommend_population` whose answer is ambiguous across datasources are called on a read-only MCP server
- **THEN** no result names `create_datasource`, `ingest_datasource`, `set_datasource_priority` or any other unlisted
  tool

### Requirement: A read-only server persists nothing
A read-only server SHALL write nothing to its store, from startup to shutdown, whatever it is asked: no stored
content, no sampled value, no embedding, no help topic, no journal, no new file or directory. Its read tools and
routes SHALL answer as they do on a server without read-only storage over the same store.

#### Scenario: Every read on a seeded store
- **WHEN** a read-only server starts on a seeded YAML store, and again on a seeded SQLite store, and every read route
  and read tool is called, `inspect` and `search` on fields without stored samples and on help topics included
- **THEN** the store's directory tree is identical before and after: the same files and directories with the same
  bytes and modification times, no new SQLite journal, WAL or shared-memory file, and the same SQLite schema

### Requirement: Lazily sampled values are held for the process
On a read-only server, a field's stored sampled values SHALL be served as stored. A field with no stored sample SHALL
be profiled when a read first needs its sample, as on a server without read-only storage, and the result SHALL be
served and held in memory for the life of the process instead of being saved; later reads SHALL be served from it
without profiling again. A change to the field's stored definition SHALL discard the held sample, and a sample stored
later by another process SHALL take precedence over the held one.

#### Scenario: Sampled once per process
- **WHEN** `inspect` of a field with no stored sample is called twice on a read-only server
- **THEN** both answers carry the field's sampled values, the database is profiled once, and the store holds no
  sample for the field

#### Scenario: A stored sample wins
- **WHEN** a read-only server holds a sample for a field and another process then stores a sample for it
- **THEN** the next read serves the stored sample

### Requirement: Help topics are served from the bundle
A read-only server SHALL NOT seed help topics into its store. Its reads SHALL see the help topics the installed
SLayer bundles, whatever the store holds under their ids, and SHALL see no retired help topic: `inspect` of a
`memory:help.*` reference returns the bundled text, and `search` can return the bundled topics.

#### Scenario: A store without help topics
- **WHEN** `inspect` of `memory:help.intro` is called on a read-only server over a store that never held help topics
- **THEN** the answer is the bundled `help.intro` topic and the store still holds no help topic

#### Scenario: A store with outdated help topics
- **WHEN** a read-only server runs over a store holding an older text of a help topic and a retired help topic
- **THEN** `inspect` returns the bundled text, the retired topic reads as absent, and the stored rows are unchanged

### Requirement: A store opened read-only refuses every write
A store opened read-only SHALL refuse every write of stored content, sampled values, embeddings and journal entries —
whichever backend holds it, whichever view over it is written through, and whether the write is asked for directly
or is part of another write — with a `ReadOnlyStorageError` naming the store, and SHALL persist nothing. The REST
server SHALL answer a request that reaches the refusal with 403, and the MCP server SHALL report it as a tool error;
neither SHALL report it as a validation failure.

#### Scenario: Direct writes
- **WHEN** each write operation of the storage interface is called on a store opened read-only
- **THEN** each raises `ReadOnlyStorageError` and the store is unchanged

#### Scenario: A cascading write
- **WHEN** a datasource delete is called on a store opened read-only, through an access-filtered view
- **THEN** it raises `ReadOnlyStorageError` and the datasource, its mappings, embeddings and memory references are
  unchanged

#### Scenario: A refusal reached through REST
- **WHEN** a REST request on a read-only server reaches a storage write
- **THEN** the answer is 403 naming read-only storage, not 400
