## REMOVED Requirements

### Requirement: Server instructions fit the budget and name the help call
**Reason**: It fixed the instructions' sentences. The texts are rewritten per flavour and specified by content.
**Migration**: "Server instructions hold the workflow and the one-query rule" replaces it.

### Requirement: The query tool description is a capability map
**Reason**: It fixed the description's opening sentence and its list of capabilities for one language.
**Migration**: "The query tool description fits its flavour" replaces it.

### Requirement: Query-language guidance lives on the owning schema field, once
**Reason**: It listed the prose of each field and identified guidance by quoted phrases.
**Migration**: "Each language token has one owning field" replaces it; `mcp/flavours` states where the advanced
shapes and the function names live.

## ADDED Requirements

### Requirement: Server instructions hold the workflow and the one-query rule
The server `instructions` SHALL be shorter than 1000 characters for every combination of flavour, toolset and
read-only storage. They SHALL state the order in which the served tools are used to answer a question, SHALL state
once that one question is answered by one `query` call, and SHALL give one `inspect` call with `entity_type='help'`
whose references are `help:<topic>` ids of the served catalog. Everything they state SHALL also be stated by a tool
description or a help topic. Building a server whose instructions reach 1000 characters SHALL fail.

#### Scenario: Instructions within the limit
- **WHEN** a client initializes a session, for each combination of the two flavours, the two toolsets and read-only
  storage on or off
- **THEN** the instructions are shorter than 1000 characters and contain an `inspect` call with
  `entity_type='help'` whose references resolve in the served catalog

#### Scenario: Instructions name the workflow's tools
- **WHEN** a client initializes a session with a default server
- **THEN** the instructions name `search`, `inspect` and `query`, in that order

#### Scenario: Over-long instructions fail the build
- **WHEN** a server is built with instructions of 1000 characters or more
- **THEN** the build fails with an error naming the instructions and their length

### Requirement: The query tool description fits its flavour
The `query` tool description SHALL, within the description budget, describe the flavour's query language only: the
query object in the `json` flavour, the SLayer SQL statement in the `sql` flavour. It SHALL state that a response
without a limit stops at 20 rows, SHALL name the flavour's query-shape help topic, and SHALL NOT restate what a
description in its input schema states.

#### Scenario: The description of each flavour
- **WHEN** a client lists the tools of a server of each flavour
- **THEN** the `query` description is at most 2048 characters, contains `20`, and names `help:json_queries` in the
  `json` flavour and `help:sql_queries` in the `sql` flavour

#### Scenario: Examples in the description run
- **WHEN** each example call in the `query` description of each flavour is run against a datasource seeded with the
  datasets it names
- **THEN** each succeeds

### Requirement: Each language token has one owning field
Each construct of the query language that an agent writes as a token (a keyword argument such as `partition_by=` or
`window=`, a clause such as `FILTER (WHERE`, `WITH FILL`, `QUALIFY` or `PARTITION BY EXCLUDING`, a placeholder form)
SHALL be explained in exactly one description across the `query` tool description and the descriptions in its input
schema: the field where the agent writes it. A field that reuses another field's syntax (a refinement's clauses, a
query-scoped metric's `expression`) SHALL point to the owning field. What a field cannot hold SHALL be cited by the
`inspect` call of the help topic that holds it.

#### Scenario: A token has one owner
- **WHEN** the `query` tool description and every description in its input schema are collected, for each flavour
- **THEN** each token of the flavour's owner table occurs in the description of its owning field and in no other

#### Scenario: A refinement clause points to the query field
- **WHEN** a client reads the `refine` argument's `metrics` description in the `json` flavour
- **THEN** it refers to the query object's `metrics` and is at most 120 characters

#### Scenario: Examples group by readable columns
- **WHEN** the same texts and every help topic body are collected
- **THEN** no example groups, partitions or flattens by a column whose name ends in `_id`

## MODIFIED Requirements

### Requirement: Documented examples are written qualified
Every query-object, reference and expression example in the tool descriptions, their input schemas, the server instructions and the help topics SHALL be written in the qualified syntax of `queries/references`: every field and dataset metric written as `<dataset>.<name>` (or with an explicit route), every row count as `count(<dataset>.*)`, every later-stage reference as `<stage>.<column>`, and no bare name other than an alias declared by the same example. A SLayer SQL statement example SHALL be written as `lang/statements` reads it, where a name is resolved by the statement's `FROM` and `COUNT(*)` counts its rows.

#### Scenario: No example uses a pre-2.0 spelling
- **WHEN** every example query in the `query` tool description, its input schema, the server instructions and every help topic body, of each flavour, is executed against a datasource seeded with the datasets it names
- **THEN** none emits a `deprecated_input` warning

#### Scenario: Unqualified row counts are not documented
- **WHEN** the same texts are collected
- **THEN** no query-object or expression example contains `count(*)`

### Requirement: The tool list fits a total size budget
The surface size of a server SHALL be the sum, over its listed tools, of the characters of the tool description, of its input schema serialized as JSON and of its output schema serialized as JSON, if any. For each flavour, the surface size of the server with every tool and otherwise default options SHALL NOT exceed the total budget the test suite pins for that flavour. The pinned budgets SHALL be at most 62,000 characters for either flavour.

#### Scenario: The full surface is within budget
- **WHEN** the surface size of a server with every tool is computed, for each flavour
- **THEN** it is at most that flavour's pinned total budget

### Requirement: A surface-size report
The repository SHALL provide a command that prints, for the tool surface `slayer mcp` would serve, the flavour, toolset and storage mode it measured, each tool's surface size and estimated tokens (characters / 4, rounded up), a subtotal per tool group and the total. The command SHALL accept every option of `slayer mcp` that changes the tool surface, the flavour and the toolset included, and report the surface served under it. Every served tool SHALL belong to exactly one group; a served tool missing from the groups SHALL fail the command.

#### Scenario: The report adds up
- **WHEN** the report runs with no options
- **THEN** it lists every tool once, the group subtotals sum to the total, and the total equals the surface size the budget test computes

#### Scenario: The report follows the server options
- **WHEN** the report runs with the read-only storage option
- **THEN** it lists exactly the read-only tools

#### Scenario: The report takes every surface option
- **WHEN** the options the report accepts are compared with the tool-surface options of `slayer mcp`
- **THEN** they are the same

#### Scenario: The report follows the flavour and the toolset
- **WHEN** the report runs with `--flavor sql --toolset query`
- **THEN** it names that flavour and toolset, lists exactly the seven tools of the `query` toolset, and its total equals the surface size of that server
