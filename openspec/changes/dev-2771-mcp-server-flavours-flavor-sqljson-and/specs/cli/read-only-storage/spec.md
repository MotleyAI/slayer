## MODIFIED Requirements

### Requirement: Agent-facing text names only served tools
On a read-only MCP server, the server description, the server instructions, every tool description and every tool
result SHALL name no tool that the server does not list. The server instructions SHALL still satisfy
`mcp/tool-surface` "Server instructions hold the workflow and the one-query rule". The help topics' text is
reference content and SHALL be served unchanged.

#### Scenario: Instructions and descriptions
- **WHEN** a client initializes a session with a read-only MCP server and lists its tools
- **THEN** neither the instructions, the server description nor any tool description names a tool that is not
  listed, and the instructions are within their limit and contain the `inspect` call for `help:<topic>` ids

#### Scenario: Tool results
- **WHEN** `describe_datasource`, an `inspect` of the datasource collection on a store without datasources, and a
  `recommend_population` whose answer is ambiguous across datasources are called on a read-only MCP server
- **THEN** no result names `create_datasource`, `ingest_datasource`, `set_datasource_priority` or any other unlisted
  tool
