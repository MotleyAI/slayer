## MODIFIED Requirements

### Requirement: Server instructions fit the budget and name the help call
The server `instructions` SHALL be at most 2048 characters, SHALL lead their query guidance with the rule in capitals — `ONE QUESTION = ONE QUERY.` followed by `Build the whole answer in a single \`query\` call.` — SHALL forbid splitting an answer into several queries, combining or recomputing query results by hand or in Python, and adding stages for what one stage can do, SHALL state that one query computes totals at any coarser grain and shares of them, ranks and top N per group, period-over-period changes, running totals, trailing windows, aggregates of aggregates and aggregates over several joined models together, SHALL give the reason in one plain sentence — each aggregate runs over its own model's rows, so one query never fans out or double counts — and SHALL give the exact `inspect` call that fetches the help topics. Building the server with over-budget instructions SHALL fail.

#### Scenario: Instructions within budget and pointing at help
- **WHEN** a client initializes a session
- **THEN** the instructions are at most 2048 characters and contain an `inspect` call with `entity_type='help'` whose references are `help:<topic>` ids

#### Scenario: Instructions give the fan-out reason
- **WHEN** a client initializes a session
- **THEN** the instructions state that each aggregate runs over its own model's rows, so one query never fans out or double counts

#### Scenario: Instructions lead with the one-query rule
- **WHEN** a client initializes a session
- **THEN** the instructions contain `ONE QUESTION = ONE QUERY. Build the whole answer in a single \`query\` call.` followed by the prohibitions on splitting, recombining results by hand or in Python, and unnecessary stages

## ADDED Requirements

### Requirement: Every help reference names a catalog topic
Every help reference in the tool descriptions, the input schemas, the server instructions and the help topic bodies SHALL be written as `help:<topic>` with `entity_type` `help`, and SHALL name a topic of the built-in help catalog. None of them SHALL use the spelling `memory:help.<topic>`.

#### Scenario: Every help reference resolves
- **WHEN** all `help:<topic>` references are collected from the tool descriptions, input schemas, instructions and help topic bodies
- **THEN** each names a topic of the built-in catalog

#### Scenario: The old spelling is gone from the surface
- **WHEN** the tool descriptions, input schemas, instructions and help topic bodies are searched for `memory:help.`
- **THEN** nothing is found

### Requirement: The search tool describes kinds and help
The `search` tool description SHALL state, within the description budget, that help topics are searched only when `kinds` includes `help`, and SHALL give the `inspect` call that lists the help topics. The `kinds` parameter description SHALL list the valid kinds.

#### Scenario: The description points at kinds and the listing
- **WHEN** the `search` tool description and its input schema are read
- **THEN** the description names `kinds`, `help` and an `inspect` call with `entity_type='help'`, the `kinds` description lists the eight kinds, and the description is at most 2048 characters

## REMOVED Requirements

### Requirement: Help topics hold the long-form reference and are reachable
**Reason**: Help topics are no longer seeded into the store as memories; they are a kind of their own served from the help catalog.
**Migration**: The topics, their descriptions and the catalog are specified in `help/topics` ("Help topics are a read-only kind served from a catalog"). That every reference resolves is specified here in "Every help reference names a catalog topic". Stores holding seeded rows follow `help/topics` ("Help rows left in a store read as deleted").

### Requirement: Help topics are returned in full by inspect
**Reason**: Help topics are read with `entity_type='help'` and are no longer memories whose id starts with `help.`.
**Migration**: `help/topics` ("inspect reads and lists help topics") keeps every behaviour: the full body whatever `compact` is, truncation by `descriptions_max_chars`, host topics, and the compact preview for memories. The reference `memory:help.<topic>` keeps working until 3.0 under `help/topics` ("The reference spelling memory:help.<topic> is deprecated").
