## ADDED Requirements

### Requirement: Search hits leave out their empty fields
Each hit of the MCP `search` tool's reply SHALL leave out every field whose value is null, an empty string, an empty
list or an empty object, in both flavours, compact or not; a field whose value is `false` or `0` SHALL stay, and so
SHALL the fields nested inside a kept value and the reply's own top-level fields. REST search SHALL be unchanged.

#### Scenario: A compact entity hit
- **WHEN** `search(question='revenue')` returns a compact dataset hit with no description, instructions, query, section, matched entities or heading trail
- **THEN** the hit holds none of those fields, in a `json`-flavour and in a `sql`-flavour server

#### Scenario: A memory hit with a query
- **WHEN** `search` returns a memory hit carrying an example query and an empty `matched_entities`, with `compact=false`
- **THEN** the hit keeps its query whole and leaves out `matched_entities`

#### Scenario: False and zero stay
- **WHEN** a hit has a field whose value is `false` or `0`
- **THEN** the hit keeps that field

#### Scenario: An empty reply keeps its shape
- **WHEN** `search` finds no hit
- **THEN** the reply keeps its top-level fields, its hit list empty

## MODIFIED Requirements

### Requirement: Server instructions hold the workflow and the one-query rule
The server `instructions` SHALL be shorter than 1000 characters for every combination of flavour, toolset,
read-only storage and ablation switch (`mcp/flavours` › The SQL flavour takes two ablation switches). They SHALL state the order in which the served tools are used to answer a question and SHALL
state once that one question is answered by one `query` call. In the `json` flavour they SHALL give one `inspect`
call with `entity_type='help'` whose references are `help:<topic>` ids of the served catalog; in the `sql` flavour
they SHALL name no help topic, the `query` tool description giving that call. Everything they state SHALL also be
stated by a tool description or a help topic, except the line the capability-list switch adds. Building a server whose instructions reach 1000 characters SHALL fail.

#### Scenario: Instructions within the limit
- **WHEN** a client initializes a session, for each combination of the two flavours, the two toolsets and read-only
  storage on or off
- **THEN** the instructions are shorter than 1000 characters; a JSON-flavour server's contain an `inspect` call with
  `entity_type='help'` whose references resolve in the served catalog, and a SQL-flavour server's contain no `help:`
  reference

#### Scenario: Instructions name the workflow's tools
- **WHEN** a client initializes a session with a default server, and with a SQL-flavour server
- **THEN** each server's instructions name `search`, `inspect` and `query`, in that order

#### Scenario: Over-long instructions fail the build
- **WHEN** a server is built with instructions of 1000 characters or more
- **THEN** the build fails with an error naming the instructions and their length
