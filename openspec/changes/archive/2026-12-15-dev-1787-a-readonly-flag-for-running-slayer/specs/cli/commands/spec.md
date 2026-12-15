## ADDED Requirements

### Requirement: serve and mcp take --read-only-storage
`slayer serve` and `slayer mcp` SHALL accept `--read-only-storage`, which starts a server that serves only the read
surface and writes nothing to its store, as `cli/read-only-storage` states. Its `--help` text SHALL say that it
locks the store `--storage` names, not the datasources' databases.

#### Scenario: The flag is accepted
- **WHEN** `slayer serve --read-only-storage` or `slayer mcp --read-only-storage` runs on a current store
- **THEN** the server starts read-only

#### Scenario: The help text
- **WHEN** `slayer serve --help` runs
- **THEN** the `--read-only-storage` entry names the store and says the datasources' databases are not affected
