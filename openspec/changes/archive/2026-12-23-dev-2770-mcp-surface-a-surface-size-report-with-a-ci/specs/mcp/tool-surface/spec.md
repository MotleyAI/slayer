## ADDED Requirements

### Requirement: Listed input schemas carry no schema noise
Every tool's input schema, wherever the server exposes it (the tool list and the schema it checks request headers against), SHALL contain:
- no `title` keyword at any schema node (a property or definition named `title` is kept);
- no `default: null`, and on a schema node whose default is null no `{"type": "null"}` branch. A union left with one branch is replaced by that branch, unless the branch and the node share a key, in which case the one-branch union is kept so no text is lost;
- no `additionalProperties: true`.

A null branch on a node whose default is not null SHALL be kept, because there null carries meaning. `additionalProperties: false` SHALL be kept. Removing this noise SHALL NOT change which arguments the server accepts or refuses. Because the listed schema advertises omission where null means the same as omission, a client validating against it may refuse an explicit null that the server accepts.

#### Scenario: No titles, null defaults or open additionalProperties
- **WHEN** a client lists the server's tools
- **THEN** no input schema contains a `title` keyword, a `default: null` or an `additionalProperties: true`

#### Scenario: A null-default parameter is listed without its null branch
- **WHEN** a client reads `inspect`'s `descriptions_max_chars` property
- **THEN** it is an integer schema with its description, with no `anyOf`, no null branch and no default

#### Scenario: Meaningful null branches are kept
- **WHEN** a client reads `edit_datasource`'s `time_zone`, `edit_dataset`'s `ai_context` and `meta`, `edit_semantic_model`'s `ai_context`, the bounds of a time dimension's `date_range`, and `query`'s `refine` `limit`, `offset`, `order`, `main_time_dimension` and `time_zone`
- **THEN** each still admits null

#### Scenario: Closed objects stay closed
- **WHEN** a schema node declared `additionalProperties: false` before compaction
- **THEN** the listed schema still declares it

#### Scenario: Explicit null is still accepted
- **WHEN** a client calls `inspect` with `descriptions_max_chars` set to null
- **THEN** the call runs as if the argument were omitted

#### Scenario: One schema per tool
- **WHEN** the schema the server checks a tool's request headers against is compared with the schema it lists for that tool
- **THEN** they are identical

### Requirement: Enumerated parameters advertise their values
`inspect`'s `entity_type`, every tool's `format` parameter and the items of `search`'s `kinds` SHALL advertise their valid values as a JSON Schema `enum`, equal to the values the tool validates against: `entity_type` the ten entity kinds; `query`'s `format` `markdown`, `json` and `csv`; the other `format` parameters `markdown` and `json`; `kinds` the eight search kinds. The server SHALL still accept every spelling it accepts without the enum: the deprecated `entity_type` spellings (with their deprecation warning) and `format` values differing in case or surrounding whitespace.

#### Scenario: Enums are listed
- **WHEN** a client lists the server's tools
- **THEN** `inspect`'s `entity_type`, each `format` parameter and each item of `search`'s `kinds` carries an `enum` equal to its valid values

#### Scenario: Deprecated and differently cased spellings still work
- **WHEN** a client calls `inspect` with `entity_type` `"model"`, and another call passes `format` `"JSON"`
- **THEN** the first runs as `entity_type` `"dataset"` with a deprecation warning, and the second returns JSON

### Requirement: Internal fields and developer docstrings are not advertised
No published JSON schema of a query or dataset entity SHALL list the internal `population_inferred` and `load_warning` fields, and no published schema of a custom granularity SHALL carry its class docstring. This covers the MCP input schemas and the REST API schema. Input carrying `population_inferred` or `load_warning` SHALL still be accepted and behave as before.

#### Scenario: Internals absent from the query schema
- **WHEN** a client reads the `query` tool's input schema
- **THEN** neither `population_inferred` nor `load_warning` appears anywhere in it

#### Scenario: Internals absent from the REST schema
- **WHEN** a client reads the REST API's OpenAPI schema
- **THEN** neither `population_inferred` nor `load_warning` appears in the query or dataset schemas, and the custom-granularity schema carries no description

#### Scenario: Custom granularity without its docstring
- **WHEN** a client reads `create_datasource`'s and `edit_datasource`'s custom-granularity definitions
- **THEN** neither carries a description, and each `granularities` parameter keeps its own description

#### Scenario: A stored query carrying population_inferred still runs
- **WHEN** a saved query whose stored form carries `population_inferred` is loaded and executed
- **THEN** it returns the same rows as before

### Requirement: Tools advertise no output schema
No tool SHALL advertise an `outputSchema`. Tool results SHALL carry their text content and no `structuredContent`; the text, including any deprecation warning lines, SHALL be unchanged.

#### Scenario: No output schemas listed
- **WHEN** a client lists the server's tools
- **THEN** no tool carries an `outputSchema`

#### Scenario: A call returns text only
- **WHEN** a client calls a tool over an MCP session, once with a current argument spelling and once with a deprecated one
- **THEN** each result has text content and no `structuredContent`, and the deprecated call's text carries its deprecation warning

### Requirement: The tool list fits a total size budget
The surface size of a server SHALL be the sum, over its listed tools, of the characters of the tool description, of its input schema serialized as JSON and of its output schema serialized as JSON, if any. The surface size of the server with every tool and default options SHALL NOT exceed the total budget the test suite pins.

#### Scenario: The full surface is within budget
- **WHEN** the surface size of a server with every tool is computed
- **THEN** it is at most the pinned total budget

### Requirement: A surface-size report
The repository SHALL provide a command that prints, for the tool surface `slayer mcp` would serve, each tool's surface size and estimated tokens (characters / 4, rounded up), a subtotal per tool group and the total. The command SHALL accept every option of `slayer mcp` that changes the tool surface, and report the surface served under it. Every served tool SHALL belong to exactly one group; a served tool missing from the groups SHALL fail the command.

#### Scenario: The report adds up
- **WHEN** the report runs with no options
- **THEN** it lists every tool once, the group subtotals sum to the total, and the total equals the surface size the budget test computes

#### Scenario: The report follows the server options
- **WHEN** the report runs with the read-only storage option
- **THEN** it lists exactly the read-only tools

#### Scenario: The report takes every surface option
- **WHEN** the options the report accepts are compared with the tool-surface options of `slayer mcp`
- **THEN** they are the same

## REMOVED Requirements

### Requirement: Tool output schemas stay the wrapped result string
**Reason**: Every tool returns text. The 28 identical `{result: string}` output schemas cost about 4k characters of agent context and carry nothing the text does not.
**Migration**: Read the result's text content instead of `structuredContent["result"]`.
