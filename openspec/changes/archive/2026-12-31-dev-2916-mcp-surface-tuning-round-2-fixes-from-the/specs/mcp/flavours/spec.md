## ADDED Requirements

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

## MODIFIED Requirements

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

#### Scenario: Both switches off by default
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
