## ADDED Requirements

### Requirement: A save returns the warnings of its engine's providers
An engine SHALL hold a list of save-warning providers, empty by default. After a dataset is saved, the engine SHALL give each provider the stored datasets as they were before the save, as they are after it, and the saved dataset, and SHALL return the warnings each provider gives with the save's other warnings, on every surface that saves through that engine. A provider SHALL never change or refuse a save: when a provider raises, the save SHALL still succeed, the error SHALL be logged, and the other providers' warnings SHALL be returned.

#### Scenario: No provider
- **WHEN** a dataset is saved through an engine with no provider registered
- **THEN** the save returns only the warnings the engine itself gives

#### Scenario: A provider's warning
- **WHEN** a provider that returns one warning is registered on an engine, and a dataset is saved through it
- **THEN** the save's warnings hold that warning, and the provider was given the datasets before the save, the datasets after it and the saved dataset

#### Scenario: A provider that raises
- **WHEN** a provider that raises and a provider that returns one warning are registered, and a dataset is saved
- **THEN** the dataset is stored, the save returns the second provider's warning, and the server log has the first provider's error

## REMOVED Requirements

### Requirement: Names the GraphQL API cannot expose warn at save time
**Reason**: The rule that decides these names is the GraphQL surface's, so the requirement moves to `graphql/schema` as "A save warns about names GraphQL cannot expose", and the warning is returned only where GraphQL is served.
**Migration**: A save through `slayer serve`, over REST or its mounted MCP server, returns the same warning as before. A save through standalone `slayer mcp`, the CLI or an engine built in Python returns none; an application that wants it registers the GraphQL save-warning provider on its engine. The skipped names stay listed in the schema's `_meta` and in the log of the server that serves GraphQL.
