## ADDED Requirements

### Requirement: serve and mcp take --flavor and --toolset
`slayer serve` and `slayer mcp` SHALL accept `--flavor json|sql` and `--toolset all|query`, which set the flavour and
the toolset of the MCP server as `mcp/flavours` states. Their `--help` text SHALL list the accepted values and the
environment variables `SLAYER_MCP_FLAVOR` and `SLAYER_MCP_TOOLSET`. `slayer pg-serve` and `slayer flight-serve` SHALL
NOT take the options.

#### Scenario: The flags are accepted
- **WHEN** `slayer mcp --flavor sql --toolset query` runs on a current store
- **THEN** the server starts in the `sql` flavour with the `query` toolset

#### Scenario: The help text
- **WHEN** `slayer serve --help` and `slayer mcp --help` run
- **THEN** each lists `--flavor` with `json` and `sql`, `--toolset` with `all` and `query`, and the two environment
  variables

#### Scenario: The BI protocol servers do not take the options
- **WHEN** `slayer pg-serve --flavor sql` runs
- **THEN** the command fails as an unrecognised argument
