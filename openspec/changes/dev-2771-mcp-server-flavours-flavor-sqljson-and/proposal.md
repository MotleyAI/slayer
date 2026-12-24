## Why

One MCP surface describes both query languages at once, and its texts have grown by accretion: the one-query rule
appears four times, edge-case caveats sit in always-loaded positions, and an agent that writes SLayer SQL still
receives the 27,000-character query-object schema. Serving the surface in two flavours, each written for one
language, lets every text be rewritten from first principles and sized for the agent that reads it.

## What Changes

- A **flavour** switch, `json` (default) or `sql`: `--flavor` on `slayer mcp` and `slayer serve`, the environment
  variable `SLAYER_MCP_FLAVOR`, and `flavor=` on `create_mcp_server` and `create_app`.
- A **toolset** switch, `all` (default) or `query`: `--toolset`, `SLAYER_MCP_TOOLSET`, `toolset=`. `query` serves
  `query`, `inspect`, `search`, `datasets_summary`, `recommend_population`, `save_memory`, `forget_memory`.
- Each flavour advertises one query language on the `query` tool and still accepts the other. The SQL flavour does
  not send the query-object schema.
- Server instructions, all 28 tool descriptions, every field description and the nine help topics are rewritten
  under the seven rules of the issue, in the flavour's language.
- The two query-shape help topics are renamed: `help:queries` becomes `help:json_queries`, `help:sql` becomes
  `help:sql_queries`. The old ids and retired section anchors keep resolving as deprecated spellings.
- In the seven shared help topics each example is written in both languages; a catalog shows its flavour's copy.
- On a SQL-flavour server, `inspect` and `search` print a stored query as a SLayer SQL statement.
- `save_memory`, `search` and `create_dataset` / `edit_dataset` accept a SLayer SQL statement wherever they accept a
  query, on every surface; it is stored as its JSON query.
- Caveats removed from always-loaded text are answered by the error or warning the mistake produces.
- Every test asserting exact surface wording is removed; structural checks replace them. The total-size budget is
  per flavour.

## Capabilities

### New Capabilities
- `mcp/flavours`: the flavour and toolset switches, what each flavour advertises and accepts, the language of
  texts, examples and printed stored queries.
- `lang/statement-inputs`: a SLayer SQL statement accepted where a query is saved or searched by, and when it is
  refused.

### Modified Capabilities
- `mcp/tool-surface`: the three requirements quoting instruction, description and field wording are replaced by
  requirements about content and structure; examples follow their language's spelling; the total budget is per
  flavour; the surface report takes the new options.
- `mcp/query-tool`: the advertised argument set depends on the flavour; the SQL help topic is `help:sql_queries`.
- `mcp/server-runtime`: the server description is no longer a fixed sentence.
- `help/topics`: nine topics with the two renamed ids, a catalog's flavour, deprecated topic ids and anchors,
  paired examples.
- `cli/commands`: `serve` and `mcp` take `--flavor` and `--toolset`.
- `cli/read-only-storage`: its instruction rule points at the renamed requirement.

## Impact

- Code: `slayer/mcp/server.py`, `slayer/cli.py`, `slayer/api/server.py`, `slayer/help/` (catalog and content),
  `slayer/core/query.py` (field descriptions), `slayer/core/enums.py` (the flavour and toolset values),
  `slayer/engine/slayer_sql.py` (one print and one convert entry for the other packages), `slayer/memories/`,
  `slayer/search/`, `slayer/inspect/`, `slayer/client/`, error messages across `slayer/`,
  `scripts/mcp_surface_report.py`, `scripts/gen_mcp_reference.py`.
- Hosts: `create_mcp_server` / `create_app` gain `flavor` and `toolset`; `builtin_catalog` gains `flavor`; a host
  overriding `queries` or `sql` gets a deprecation warning.
- Docs: `docs/reference/mcp.md`, the generated CLI and Python references, `docs/upgrading/help-and-search.md`,
  `docs/concepts/search.md`, `docs/interfaces/slayer-sql.md`.
- Architecture: no model or arc42 change. `architecture/index.yaml` gains `python.memories` and `python.search` in
  the `touches` of `lang`.
