## MODIFIED Requirements

### Requirement: Every tool parameter is described in the input schema
Every top-level property of every MCP tool's input schema SHALL carry a non-empty `description`, placed beside the property's type (including a `$ref` / `anyOf` type), not only inside a referenced definition. On a `sql`-flavour server, a listed property of a tool of the `query` toolset whose name and type say what it holds MAY carry no description; a property that takes a reference syntax, an enumerated value or a statement's entities SHALL still carry one.

#### Scenario: All top-level parameters described
- **WHEN** a client lists the tools of a JSON-flavour server, and the tools outside the `query` toolset of a SQL-flavour server
- **THEN** every top-level property of every such tool's input schema has a non-empty description

#### Scenario: A parameter whose type is a referenced model keeps its own description
- **WHEN** a tool parameter's type is a referenced schema definition (such as the `query` tool's `refine`)
- **THEN** the property carries its own description next to the reference

#### Scenario: The SQL flavour describes what a name does not say
- **WHEN** a client reads the listed schemas of the `query` toolset on a SQL-flavour server
- **THEN** `inspect`'s `entity_type` and `reference`, `search`'s `entities` and `kinds` and `save_memory`'s `linked_entities` each carry a description, and `query`'s `sql` carries none

### Requirement: Every help reference names a catalog topic
Every help reference in the tool descriptions, the input schemas, the server instructions and the help topic bodies SHALL be written as `help:<topic>` with `entity_type` `help`, and SHALL name a topic of the built-in help catalog of the server's flavour. None of them SHALL use the spelling `memory:help.<topic>`.

#### Scenario: Every help reference resolves
- **WHEN** all `help:<topic>` references are collected from the tool descriptions, input schemas, instructions and help topic bodies of a server of each flavour
- **THEN** each names a topic that flavour's built-in catalog holds, and none of a SQL-flavour server's resolves only through "A topic of the JSON set reads as the statement reference on a SQL catalog" (`help/topics`)

#### Scenario: The old spelling is gone from the surface
- **WHEN** the tool descriptions, input schemas, instructions and help topic bodies are searched for `memory:help.`
- **THEN** nothing is found

### Requirement: The search tool describes kinds and help
In the `json` flavour, the `search` tool description SHALL state, within the description budget, that help topics are searched only when `kinds` includes `help`, and SHALL give the `inspect` call that lists the help topics. In both flavours the `kinds` parameter description SHALL list the valid kinds.

#### Scenario: The description points at kinds and the listing
- **WHEN** the `search` tool description and its input schema are read on a JSON-flavour server, and the `kinds` description on a SQL-flavour server
- **THEN** the JSON flavour's description names `kinds`, `help` and an `inspect` call with `entity_type='help'` and is at most 2048 characters, and the `kinds` description lists the eight kinds in both flavours

### Requirement: Query guidance names bare model-scoped metrics and AGG
In the `json` flavour, the query tool's schema guidance SHALL state, once, on the field that owns metric references, that a bare name is a query alias or a model-scoped metric and that `AGG(dataset.metric)` evaluates a dataset metric; a help topic SHALL hold the long-form reference for model-scoped metrics, reachable from the server instructions. In the `sql` flavour, `help:sql_queries` SHALL state that a saved metric is read as `AGG(dataset.metric)` or by its bare name, and SHALL be named by the `query` tool description.

#### Scenario: A documented bare-metric query works as documented
- **WHEN** the documented example query naming a model-scoped metric by bare name runs on the demo, and the statement example of `help:sql_queries` reading a saved metric runs against a datasource seeded with the datasets it names
- **THEN** each returns the documented result

### Requirement: Server instructions hold the workflow and the one-query rule
The server `instructions` SHALL be shorter than 1000 characters for every combination of flavour, toolset and
read-only storage. They SHALL state the order in which the served tools are used to answer a question and SHALL
state once that one question is answered by one `query` call. In the `json` flavour they SHALL give one `inspect`
call with `entity_type='help'` whose references are `help:<topic>` ids of the served catalog; in the `sql` flavour
they SHALL name no help topic, the `query` tool description giving that call. Everything they state SHALL also be
stated by a tool description or a help topic. Building a server whose instructions reach 1000 characters SHALL fail.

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

### Requirement: The query tool description fits its flavour
The `query` tool description SHALL, within the description budget, describe the flavour's query language only: the
query object in the `json` flavour, the SLayer SQL statement in the `sql` flavour. It SHALL state that a response
without a limit stops at 20 rows, SHALL name the flavour's query-shape help topic, and SHALL NOT restate what a
description in its input schema states. In the `sql` flavour it SHALL also state that a related dataset's field is
read by its path with no join, that under a written `JOIN` every aggregate goes inside `AGG`, and that one question
is answered by one statement; it SHALL explain no other construct of the statement.

#### Scenario: The description of each flavour
- **WHEN** a client lists the tools of a server of each flavour
- **THEN** the `query` description is at most 2048 characters, contains `20`, and names `help:json_queries` in the
  `json` flavour and `help:sql_queries` in the `sql` flavour

#### Scenario: Examples in the description run
- **WHEN** each example call in the `query` description of each flavour is run against a datasource seeded with the
  datasets it names
- **THEN** each succeeds

#### Scenario: The SQL description's rules hold
- **WHEN** over a seeded datasource where `orders` joins one-to-many to `order_items`, a statement sums an `orders`
  field through a written join once bare and once inside `AGG`, and a statement `FROM orders` reads
  `customers.regions.name` by its path
- **THEN** the bare sum counts an order once per item with a warning naming `AGG`, the `AGG` sum counts each order
  once with no warning, and the path statement returns the region of each order's customer with no join written

### Requirement: Each language token has one owning field
In the `json` flavour, each construct of the query language that an agent writes as a token (a keyword argument such
as `partition_by=` or `window=`, a clause such as `FILTER (WHERE`, a placeholder form) SHALL be explained in exactly
one description across the `query` tool description and the descriptions in its input schema: the field where the
agent writes it. A field that reuses another field's syntax (a refinement's clauses, a query-scoped metric's
`expression`) SHALL point to the owning field. What a field cannot hold SHALL be cited by the `inspect` call of the
help topic that holds it. In the `sql` flavour no description of the `query` tool or of its input schema SHALL explain
such a token (`window=`, `FILTER (WHERE`, `WITH FILL`, `QUALIFY`, `PARTITION BY EXCLUDING`, `PER (`);
`help:sql_queries` explains each.

#### Scenario: A token has one owner
- **WHEN** the `query` tool description and every description in its input schema are collected, for each flavour
- **THEN** in the `json` flavour each token of the owner table occurs in the description of its owning field and in no
  other, and in the `sql` flavour none of the listed tokens occurs, and `help:sql_queries` holds each

#### Scenario: A refinement clause points to the query field
- **WHEN** a client reads the `refine` argument's `metrics` description in the `json` flavour
- **THEN** it refers to the query object's `metrics` and is at most 120 characters

#### Scenario: Examples group by readable columns
- **WHEN** the same texts and every help topic body are collected
- **THEN** no example groups, partitions or flattens by a column whose name ends in `_id`
