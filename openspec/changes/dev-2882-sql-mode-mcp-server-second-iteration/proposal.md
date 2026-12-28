## Why

The SQL flavour of the MCP server is about to be measured against slayer-evals, and it is not yet a server of its
own: its `query` tool is the JSON flavour's function with two arguments hidden, its shared help topics explain the
query object in prose (`partition_by=`, `time_dimensions`, `population`), and its `sql` argument carries 2,400
characters of syntax. The evals should measure the smallest SQL surface that still gives correct numbers, so that
each thing an agent turns out to miss can be added back on evidence.

## What Changes

- **BREAKING** The SQL flavour's `query` tool is its own function: it takes `sql` and no `query`, `refine` or
  `result_binding`, which fail there as undeclared arguments. The JSON flavour is unchanged.
- The SQL flavour lists fewer arguments on the seven tools of the `query` toolset and describes each in one or two
  sentences; every argument it stops listing is still accepted. The other tools keep their texts.
- The SQL flavour's `query` description states three rules (paths instead of joins, `AGG` around every aggregate
  under a written join, one statement per question with a 20-row default) and points at one reference topic. Its
  server instructions state the workflow only.
- **BREAKING** Help topics are two sets, one per flavour. The SQL set is `sql_queries` (a statement reference
  written for a SQL writer, with every function outside standard SQL and its signature) and `datasets`. On a SQL
  server the id of a topic only the JSON set holds reads as `sql_queries`. The JSON set is today's nine topics,
  unchanged.
- The paired-example mechanism of the shared topics is removed.
- The SQL flavour no longer lists every function name on the `sql` field; an unknown function already fails with the
  full list.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `mcp/flavours`: one `query` function per flavour; the SQL flavour's listed arguments and texts; where function
  names are documented.
- `mcp/tool-surface`: the SQL flavour's instructions and `query` description; which fields own language tokens.
- `mcp/query-tool`: the SQL flavour's signature, and what its help topic holds.
- `help/topics`: one topic set per flavour, the SQL set's contents, and how a JSON-only topic id reads on a SQL
  server.

## Impact

- `slayer/mcp/server.py`, `slayer/mcp/texts.py`: the SQL `query` function, listed arguments and texts per flavour.
- `slayer/help/catalog.py`, `slayer/help/content/`: two content directories; the SQL set; the generated function
  section; the id mapping.
- `slayer/core/keys.py` or beside it: the set of standard-SQL function names.
- `slayer/inspect`, `recommend_population`'s reply on a SQL server.
- Hosts composing a SQL-flavour catalog can override only `sql_queries` and `datasets`.
- Docs: `docs/reference/mcp.md`, `docs/upgrading/help-and-search.md`, the generated MCP reference.
- Depends on the joined-relations change (`AGG` over an aggregate expression), which this branch is built on.
