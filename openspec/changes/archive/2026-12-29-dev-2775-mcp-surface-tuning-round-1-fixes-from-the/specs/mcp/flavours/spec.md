## ADDED Requirements

### Requirement: The SQL flavour takes two ablation switches
`slayer mcp` and `slayer serve` SHALL accept `--function-names` / `--no-function-names` and `--capability-list` /
`--no-capability-list`, and the MCP server factory and the REST app factory the matching arguments; a switch left
unset SHALL serve the flavour's default surface, which for the `sql` flavour is both off. With the function-names
switch on, the `sql` flavour's `sql` argument SHALL be described by the names of every built-in aggregation, every
transform and every scalar function, taken from the engine's function sets as the `json` flavour's `metrics`
description takes them. With the capability-list switch on, the `sql` flavour's server instructions SHALL add the
line: "One statement puts several grains on one row (shares of a total, ranks, top N per group), compares periods,
nests aggregates and aggregates joined datasets without double counting: never split a question into several
statements or combine their results yourself." A switch passed to a `json`-flavour server, on or off, SHALL be refused
before the store is opened, with a message naming the switch. The surface-size report SHALL accept both switches.

#### Scenario: Both switches off by default
- **WHEN** a `sql`-flavour server is started with neither switch, and again with `--no-function-names --no-capability-list`
- **THEN** both list the same tools, descriptions, schemas and instructions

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

## MODIFIED Requirements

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
