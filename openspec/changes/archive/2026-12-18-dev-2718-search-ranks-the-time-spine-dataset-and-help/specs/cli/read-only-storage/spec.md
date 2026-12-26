## MODIFIED Requirements

### Requirement: Agent-facing text names only served tools
On a read-only MCP server, the server description, the server instructions, every tool description and every tool
result SHALL name no tool that the server does not list. The server instructions SHALL still satisfy
`mcp/tool-surface` "Server instructions fit the budget and name the help call". The help topics' text is reference
content and SHALL be served unchanged.

#### Scenario: Instructions and descriptions
- **WHEN** a client initializes a session with a read-only MCP server and lists its tools
- **THEN** neither the instructions, the server description nor any tool description names a tool that is not
  listed, and the instructions fit the budget and contain the `inspect` call for `help:<topic>` ids

#### Scenario: Tool results
- **WHEN** `describe_datasource`, an `inspect` of the datasource collection on a store without datasources, and a
  `recommend_population` whose answer is ambiguous across datasources are called on a read-only MCP server
- **THEN** no result names `create_datasource`, `ingest_datasource`, `set_datasource_priority` or any other unlisted
  tool

## REMOVED Requirements

### Requirement: Help topics are served from the bundle
**Reason**: No server seeds help topics any more, read-only or not; every server serves them from its help catalog.
**Migration**: `help/topics` specifies it for all servers: "Help topics are a read-only kind served from a catalog" (the store is never written or read for help) and "Help rows left in a store read as deleted" (outdated and retired rows are ignored and the stored rows are unchanged). A read-only server's help search writes no cache file, per `search/kinds` ("Help embeddings are cached outside the store").
