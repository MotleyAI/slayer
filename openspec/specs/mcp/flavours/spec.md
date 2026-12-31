# mcp/flavours Specification

## Purpose
An MCP server is served in one of two flavours, each written for one query language, and with one of two toolsets, so
that an agent receives only the texts and tools it needs for the language it writes.

## Requirements

### Requirement: A server has one flavour
An MCP server SHALL have a flavour, `json` or `sql`; `json` SHALL be the default. The flavour SHALL be settable by
`--flavor` on `slayer mcp` and `slayer serve`, by the environment variable `SLAYER_MCP_FLAVOR`, and by a `flavor`
argument of the MCP server factory and of the REST app factory, whose mounted MCP server SHALL have that flavour. A
flag SHALL win over the environment variable. Any other value, from the flag, the variable or the argument, SHALL be
refused before the store is opened, with a message listing `json` and `sql`.

#### Scenario: The default flavour
- **WHEN** an MCP server is started with no flavour given
- **THEN** its flavour is `json`

#### Scenario: The flavour from the environment
- **WHEN** `slayer mcp` runs with `SLAYER_MCP_FLAVOR=sql`
- **THEN** the server's flavour is `sql`

#### Scenario: The mounted server follows serve
- **WHEN** `slayer serve --flavor sql` runs and a client lists the tools at `/mcp`
- **THEN** the listed surface is the SQL flavour's

#### Scenario: An unknown flavour is refused
- **WHEN** `slayer mcp --flavor yaml` runs, or `slayer mcp` runs with `SLAYER_MCP_FLAVOR=yaml`
- **THEN** the command fails with a message naming `yaml` and listing `json` and `sql`, and the store is not opened

### Requirement: A server has one toolset
An MCP server SHALL have a toolset, `all` or `query`; `all` SHALL be the default. It SHALL be settable by
`--toolset`, by `SLAYER_MCP_TOOLSET` and by a `toolset` argument of the two factories, under the same rules as the
flavour. The `query` toolset SHALL list exactly `query`, `inspect`, `search`, `datasets_summary`,
`recommend_population`, `save_memory` and `forget_memory`, each with the title and hints of `mcp/tool-surface`'s
annotation table. On a read-only server (`cli/read-only-storage`) the listed tools SHALL be the toolset's tools
whose `readOnlyHint` is true. A call to a tool the server does not list SHALL fail as a call to an unknown tool.

#### Scenario: The query toolset
- **WHEN** a client lists the tools of a server started with `--toolset query`
- **THEN** the tool names are exactly `query`, `inspect`, `search`, `datasets_summary`, `recommend_population`,
  `save_memory` and `forget_memory`

#### Scenario: The query toolset on a read-only server
- **WHEN** a client lists the tools of a server started with `--toolset query --read-only-storage`
- **THEN** the tool names are exactly `query`, `inspect`, `search`, `datasets_summary` and `recommend_population`

#### Scenario: An unlisted tool is called
- **WHEN** a client calls `create_dataset` on a server started with `--toolset query`
- **THEN** the call fails as an unknown tool and no dataset is stored

#### Scenario: An unknown toolset is refused
- **WHEN** `slayer mcp --toolset some` runs
- **THEN** the command fails with a message naming `some` and listing `all` and `query`

### Requirement: Texts are written in the flavour's language
On a server of a flavour, every query example in the server instructions, the tool descriptions, the input schemas
and the help topics the server serves, the two query-shape topics excepted, SHALL be written in that flavour's
language: a query object in the `json` flavour, a SLayer SQL statement in the `sql` flavour. The instructions and
descriptions SHALL point at the flavour's own query-shape topic (`help:json_queries` or `help:sql_queries`) and
SHALL NOT point at the other. Every such example SHALL execute, without a warning about a deprecated spelling,
against a datasource seeded with the datasets it names.

#### Scenario: Every example of a flavour runs in its language
- **WHEN** every example call in the instructions, descriptions, input schemas and help topics of a SQL-flavour
  server is collected and run
- **THEN** each `query` example passes `sql` and none passes a query object, each `save_memory`, `search` and
  `create_dataset` example that carries a query carries a statement, and every example succeeds

#### Scenario: The JSON flavour's examples
- **WHEN** the same texts of a JSON-flavour server are collected and run
- **THEN** each example that carries a query carries a query object, and every example succeeds

#### Scenario: Pointers go to the flavour's own shape topic
- **WHEN** the help references in the instructions and descriptions of a server are collected
- **THEN** a SQL-flavour server names `help:sql_queries` and never `help:json_queries`, and a JSON-flavour server
  the reverse

### Requirement: Advanced query shapes keep their types and one line of description
In the `json` flavour, the listed schema SHALL keep the types of `extensions`, of a joined population, of a set
query and of `refine`. Each of them SHALL carry one description of a single line that names a help reference, and
their nested properties SHALL carry a description only where the property's name and type do not say what it is.

#### Scenario: One line each
- **WHEN** a client reads the JSON flavour's `query` input schema
- **THEN** the descriptions of `extensions`, the joined population, the set query and `refine` each have no line
  break and contain a `help:` reference that resolves

#### Scenario: The shapes still validate
- **WHEN** `query` is called on a JSON-flavour server with a query using `extensions`, one with a joined population,
  a stage list holding a set query, and a saved query's name with `refine`
- **THEN** each returns the rows it returns today

### Requirement: Stored queries are printed in the flavour's language
On a `sql`-flavour MCP server, `inspect` and `search` SHALL show a stored query (a memory's example query, a
query-backed dataset's definition) as a SLayer SQL statement: a `sql` code block in markdown, and the statement
text as the query's value in `format="json"`. A stored query that has a stored text SHALL be shown as
`lang/stored-statements` specifies. A stored query with no stored text SHALL be shown as the statement
`lang/printer` writes for it; a multi-stage query SHALL print as one statement, and one the printer refuses SHALL
be printed as its JSON query. A `json`-flavour server, and `inspect` through REST, the CLI and the Python client,
SHALL return the JSON query.

#### Scenario: A memory's example query on a SQL-flavour server
- **WHEN** a memory holding an example query saved as a query object is inspected on a SQL-flavour server, in
  markdown and in JSON
- **THEN** both show a SLayer SQL statement, and running that statement returns the rows the stored query returns

#### Scenario: A query-backed dataset on a SQL-flavour server
- **WHEN** a dataset backed by a two-stage query saved as JSON stages is inspected on a SQL-flavour server
- **THEN** its definition is shown as one statement, and running it returns the rows of the dataset

#### Scenario: A query the printer refuses
- **WHEN** a dataset backed by a native set query saved as JSON is inspected on a SQL-flavour server
- **THEN** its definition is shown as the JSON query

#### Scenario: A query saved from a statement
- **WHEN** a dataset saved from a statement is inspected on a SQL-flavour server
- **THEN** its definition is the statement as given, not the statement the printer writes for its stages

#### Scenario: Other surfaces are unchanged
- **WHEN** the same memory is inspected on a JSON-flavour server and through REST
- **THEN** both return its JSON query

### Requirement: Texts name only served tools
For every combination of flavour, toolset and read-only storage, the server description, the server instructions,
every tool description and every tool result SHALL name no tool the server does not list.

#### Scenario: Every combination
- **WHEN** a client initializes a session and lists the tools, for each combination of the two flavours, the two
  toolsets and read-only storage on or off
- **THEN** neither the server description, the instructions nor any description names a tool that is not listed

### Requirement: A removed caveat is answered by its error
A mistake that the surface texts do not warn about SHALL be answered, when made, by an error or a warning that
names the place and the fix, in the language of the query (system principle 17).

#### Scenario: A window duration in words
- **WHEN** a metric is written with `window='3 months'`, in a query object and in a statement
- **THEN** each fails naming the duration and the compact form such as `'90d'`

#### Scenario: A rank without a direction
- **WHEN** a metric is written as `rank(sum(orders.amount))`, in a query object and in a statement
- **THEN** each fails naming `direction='asc'` and `direction='desc'`

### Requirement: Each flavour has its own query tool
The `query` tool's listed input schema SHALL hold exactly the flavour's listed arguments:

| Flavour | Listed arguments |
|---|---|
| `sql` | `sql`, `data_source`, `format` |
| `json` | `query`, `refine`, `variables`, `data_source`, `show_sql`, `dry_run`, `explain`, `format` |

In the `sql` flavour the tool SHALL take `sql`, which is required, and SHALL accept `variables`, `parameters`,
`data_source`, `show_sql`, `dry_run`, `explain`, `format` and `conformance`, each behaving as it does for a
statement in the `json` flavour. It SHALL NOT take `query`, `refine` or `result_binding`: a call carrying one SHALL
be refused as an undeclared argument (`mcp/tool-surface` › An undeclared tool argument is refused). A call without
`sql`, or with `sql` null, SHALL fail naming `sql`. No result, warning or error of the `sql` flavour's `query` tool
SHALL name the query object or one of its keys. In the `json` flavour the tool SHALL accept every argument of
`mcp/query-tool` "Single polymorphic query argument", `sql` included, listed or not. The `sql` flavour's listed
schema SHALL contain no definition of the query object or of any of its parts.

#### Scenario: The SQL flavour's schema
- **WHEN** a client lists the tools of a SQL-flavour server
- **THEN** the `query` tool's input schema has exactly the properties `sql`, `data_source` and `format`, requires
  `sql`, and holds none of the definitions the JSON flavour's schema lists for the query object

#### Scenario: The JSON flavour's schema
- **WHEN** a client lists the tools of a JSON-flavour server
- **THEN** the `query` tool's input schema has exactly the properties `query`, `refine`, `variables`,
  `data_source`, `show_sql`, `dry_run`, `explain` and `format`

#### Scenario: A query object on a SQL-flavour server
- **WHEN** `query` is called on a SQL-flavour server with a query object as `query`, then with a statement as `sql`
  beside `query`, beside `refine` and beside `result_binding`
- **THEN** each call is refused naming the undeclared argument, nothing runs, and no reply names `sql` as an
  alternative to a query object

#### Scenario: A statement on a JSON-flavour server
- **WHEN** `query` is called on a JSON-flavour server with a statement as `sql`
- **THEN** it returns the rows the same statement returns on a SQL-flavour server

#### Scenario: Unlisted arguments of the SQL flavour
- **WHEN** `query` is called on a SQL-flavour server with a statement and, in turn, `variables` for its `{name}`
  placeholder, `parameters` for its `$1`, `show_sql`, `dry_run`, `explain`, and `conformance="ossie"` with a
  statement Ossie Layer 2 refuses
- **THEN** each call answers as the same call does on a JSON-flavour server

#### Scenario: A call without a statement
- **WHEN** `query` is called on a SQL-flavour server with no argument, and with `sql` null
- **THEN** each fails naming `sql`, and neither reply names `query`

### Requirement: The SQL flavour lists a reduced set of arguments
On a `sql`-flavour server, the listed input schema of each tool of the `query` toolset other than `query` SHALL
hold exactly these properties:

| Tool | Listed arguments |
|---|---|
| `inspect` | `entity_type`, `reference`, `compact` |
| `search` | `question`, `entities`, `kinds` |
| `datasets_summary` | `datasource_name`, `compact` |
| `recommend_population` | `items` |
| `save_memory` | `learning`, `linked_entities` |
| `forget_memory` | `id` |

Every other argument these tools take in the `json` flavour SHALL still be accepted on a `sql`-flavour server and
SHALL behave the same. A `json`-flavour server SHALL list every argument of these tools. Every tool outside the
`query` toolset SHALL list the same input schema in both flavours, the query argument's description excepted.

#### Scenario: The listed arguments
- **WHEN** a client lists the tools of a SQL-flavour server
- **THEN** each of the six tools has exactly the properties of the table

#### Scenario: An unlisted argument is still accepted
- **WHEN** on a SQL-flavour server `inspect` is called with `num_rows`, `sections`, `format="json"`, `show_sql` and
  `descriptions_max_chars`, `search` with `max_results`, `datasource`, `compact` and a statement as `query`,
  `datasets_summary` with `format="json"` and `descriptions_max_chars`, `recommend_population` with `root_hint`,
  `data_source` and `format="json"`, and `save_memory` with `id` and `description`
- **THEN** each call answers as the same call does on a JSON-flavour server

#### Scenario: The JSON flavour lists every argument
- **WHEN** a client lists the tools of a JSON-flavour server
- **THEN** each of the six tools lists every argument it accepts

### Requirement: The SQL flavour's query-toolset texts name no query-object construct
On a `sql`-flavour server, the server instructions, the description of each tool of the `query` toolset, every
description in their listed input schemas and the body of `help:sql_queries` SHALL contain none of the query
object's own terms: `population` (the tool name `recommend_population` excepted), `time_dimensions`,
`partition_by`, `refine`, `extensions`, `query object`; and SHALL hold no JSON query example. The body of the
`sql` set's `help:datasets` SHALL contain no `query object` and no JSON query example. `recommend_population` SHALL
describe what it proposes as the statement's `FROM` dataset, and its markdown result on a `sql`-flavour server
SHALL name the proposed dataset as the `FROM` dataset; its JSON result SHALL keep the keys it has in the `json`
flavour.

#### Scenario: The texts of a SQL-flavour server
- **WHEN** the instructions, the seven tool descriptions, their schema descriptions and the body of
  `help:sql_queries` are collected from a SQL-flavour server with the `query` toolset
- **THEN** none contains one of the listed terms outside the tool name `recommend_population`, and none holds a JSON
  query example

#### Scenario: Refusals stay in the statement's language
- **WHEN** statements that are refused for a missing time axis, an ungrouped field, an unknown field, an unknown
  function, a rank without a direction and an aggregate over a list field are run on a SQL-flavour server
- **THEN** no reply contains one of the listed terms

#### Scenario: The recommendation names FROM
- **WHEN** `recommend_population` is called on a SQL-flavour server with `["orders.amount", "customers.name"]`, in
  markdown and with `format="json"`
- **THEN** the markdown result names `orders` as the `FROM` dataset and contains no `population`, and the JSON
  result has the keys the JSON flavour returns

### Requirement: Function names are documented where the flavour's agent reads them
In the `json` flavour, the description of a query object's `metrics` SHALL list the name of every built-in
aggregation, every transform and every scalar function, taken from the engine's function sets, and no other
description on the surface SHALL repeat the list. In the `sql` flavour no description on the surface SHALL list
function names, except the `sql` argument's description listing those same three sets when the server is served with
the function-names switch on (Requirement: The SQL flavour takes two ablation switches); `help:sql_queries` SHALL name, with its signature, every built-in aggregation, transform and scalar
function that is not in SLayer's set of standard-SQL function names, SHALL name no function the engine does not
accept, and SHALL say that calling an unknown function fails with the list of known ones. Every engine function
SHALL be either in that standard set or named in the topic.

#### Scenario: The JSON flavour's list matches the engine
- **WHEN** the function names are read from the `metrics` description of a JSON-flavour server
- **THEN** they equal the union of the engine's built-in aggregations, transforms and scalar functions

#### Scenario: Every engine function is standard or documented
- **WHEN** the engine's built-in aggregations, transforms and scalar functions are compared with the standard set
  and with the functions `help:sql_queries` names in the SQL set
- **THEN** each is in exactly one of the two, and the topic names no function the engine reports unknown

#### Scenario: A documented call runs
- **WHEN** each example call in the topic's function section is run against a datasource seeded with the datasets it
  names
- **THEN** each succeeds without a warning

#### Scenario: An unknown function lists the known ones
- **WHEN** a statement calling `no_such_function(orders.amount)` runs on a SQL-flavour server
- **THEN** it fails naming the function and listing the known aggregations, scalar functions and transforms

#### Scenario: The SQL surface lists no functions
- **WHEN** the descriptions and schema descriptions of a SQL-flavour server's `query` tool are read, the function-names
  switch off
- **THEN** none holds the list of scalar function names

### Requirement: The SQL flavour takes two ablation switches
`slayer mcp` and `slayer serve` SHALL accept `--function-names` / `--no-function-names` and `--capability-list` /
`--no-capability-list`, and the MCP server factory and the REST app factory the matching arguments; a switch left
unset SHALL serve the flavour's default surface, which for the `sql` flavour is function names off and the capability
list on. With the function-names
switch on, the `sql` flavour's `sql` argument SHALL be described by the names of every built-in aggregation, every
transform and every scalar function, taken from the engine's function sets as the `json` flavour's `metrics`
description takes them. With the capability-list switch on or unset, the `sql` flavour's server instructions SHALL
add the
line: "One statement puts several grains on one row (shares of a total, ranks, top N per group), compares periods,
nests aggregates and aggregates joined datasets without double counting: never split a question into several
statements or combine their results yourself." A switch passed to a `json`-flavour server, on or off, SHALL be refused
before the store is opened, with a message naming the switch. The surface-size report SHALL accept both switches.

#### Scenario: The default surface
- **WHEN** a `sql`-flavour server is started with neither switch, and again with `--no-function-names --capability-list`
- **THEN** both list the same tools, descriptions, schemas and instructions

#### Scenario: Capability list off
- **WHEN** a `sql`-flavour server is started with `--no-capability-list`
- **THEN** its instructions do not hold the capability line

#### Scenario: Function names on
- **WHEN** a `sql`-flavour server is started with `--function-names`
- **THEN** the `query` tool's `sql` argument description holds the union of the engine's built-in aggregations, transforms and scalar functions, and no other description holds them

#### Scenario: Capability list on
- **WHEN** a `sql`-flavour server is started with `--capability-list`, for each toolset and with read-only storage on and off
- **THEN** its instructions hold the capability line and are shorter than 1000 characters

#### Scenario: The mounted server follows serve
- **WHEN** `slayer serve --flavor sql --function-names` runs and a client lists the tools at `/mcp`
- **THEN** the `sql` argument description holds the function names

#### Scenario: A JSON-flavour server refuses a switch
- **WHEN** `slayer mcp --flavor json --capability-list` runs, and `slayer mcp --no-function-names` runs with no flavour given
- **THEN** each fails naming the switch, and the store is not opened

#### Scenario: The report takes the switches
- **WHEN** the surface-size report runs with `--flavor sql --function-names`
- **THEN** its total equals the surface size of that server

### Requirement: The SQL flavour shows how a statement passes a variable and reads a list
In the `sql` flavour, `inspect` of a query-backed dataset that takes variables SHALL show, beside them, in its compact
and its full view, the statement that passes them: a `SELECT` from the dataset ending
`WITH (variables = (<name> = …))`, naming every required variable.
The help topic `sql_queries` SHALL state that spelling, and SHALL state that `<list>.value` reads a list's elements
without repeating rows while `CROSS JOIN UNNEST` repeats them. The `json` flavour's tool and help texts SHALL be
unchanged, and its `inspect` SHALL show no such statement. The
flavour's total surface SHALL stay within its pinned budget, which this change does not raise.

#### Scenario: A dataset with a required variable
- **WHEN** a `sql`-flavour server inspects a query-backed dataset requiring `tier`, in the compact view and in the full one
- **THEN** the reply names `tier` as required and shows a statement ending `WITH (variables = (tier = `

#### Scenario: A dataset with no variable
- **WHEN** it inspects a query-backed dataset that takes none
- **THEN** the reply shows no `WITH (variables`

#### Scenario: The help topic
- **WHEN** a `sql`-flavour server serves `help:sql_queries`
- **THEN** it names `WITH (variables = (` and `.value`

#### Scenario: The JSON flavour
- **WHEN** a `json`-flavour server inspects the same dataset
- **THEN** its reply shows no `WITH (variables`
