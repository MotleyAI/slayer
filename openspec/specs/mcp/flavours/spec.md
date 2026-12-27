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

### Requirement: A flavour advertises one query language and accepts both
The `query` tool's listed input schema SHALL hold exactly the flavour's advertised arguments:

| Flavour | Advertised arguments |
|---|---|
| `sql` | `sql`, `variables`, `parameters`, `data_source`, `show_sql`, `dry_run`, `explain`, `format` |
| `json` | `query`, `refine`, `variables`, `data_source`, `show_sql`, `dry_run`, `explain`, `format` |

Every argument of `mcp/query-tool` "Single polymorphic query argument" SHALL be accepted in both flavours and SHALL
behave the same in both, advertised or not. The SQL flavour's listed schema SHALL contain no definition of the query
object or of any of its parts.

#### Scenario: The SQL flavour's schema
- **WHEN** a client lists the tools of a SQL-flavour server
- **THEN** the `query` tool's input schema has exactly the properties `sql`, `variables`, `parameters`,
  `data_source`, `show_sql`, `dry_run`, `explain` and `format`, and none of the definitions the JSON flavour's
  schema lists for the query object

#### Scenario: The JSON flavour's schema
- **WHEN** a client lists the tools of a JSON-flavour server
- **THEN** the `query` tool's input schema has exactly the properties `query`, `refine`, `variables`,
  `data_source`, `show_sql`, `dry_run`, `explain` and `format`

#### Scenario: The other language is still accepted
- **WHEN** `query` is called on a SQL-flavour server with a query object as `query`, and on a JSON-flavour server
  with the equivalent statement as `sql`
- **THEN** both calls return the rows the same calls return on the other flavour

#### Scenario: An unadvertised wrapper argument is still accepted
- **WHEN** `query` is called on either flavour with `conformance="ossie"` and a query the strict binding refuses
- **THEN** the call fails with the strict binding's error, as it does today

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

### Requirement: Function names are listed on the field that takes expressions
The field where the flavour's agent writes expressions (`sql` in the `sql` flavour, a query object's `metrics` in the
`json` flavour) SHALL list the name of every built-in aggregation, every transform and every scalar function, and
no other description on the surface SHALL repeat the list. The listed names SHALL be those the engine accepts: a
name added to or removed from the engine's function sets SHALL change the list without an edit to the text.

#### Scenario: The list matches the engine
- **WHEN** the function names are read from the `sql` description of a SQL-flavour server and from the `metrics`
  description of a JSON-flavour server
- **THEN** each equals the union of the engine's built-in aggregations, transforms and scalar functions

#### Scenario: A listed function is callable
- **WHEN** each listed name is looked up as the engine looks up a called function
- **THEN** none is reported unknown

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
