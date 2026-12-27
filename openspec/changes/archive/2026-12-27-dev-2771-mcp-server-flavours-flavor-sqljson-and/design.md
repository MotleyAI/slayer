## Context

See proposal.md for the motivation. The current state that shapes the approach:

- `create_mcp_server` (`slayer/mcp/server.py`) already switches on `read_only_storage`: it picks one of two
  instruction constants, one of two server descriptions, a per-tool description override, and filters tools in
  `_tool_registrar`. `always_load_query` only sets a meta flag.
- The CLI flags are registered once in `add_tool_config_args` and mapped once in `tool_config` (`slayer/cli.py`);
  `slayer mcp`, `slayer serve` and `scripts/mcp_surface_report.py` use both. `_env_flag` parses booleans only.
- Tool descriptions are handler docstrings; parameter texts are `Field(description=…)`; the query-object field
  texts live on `SlayerQuery`, `TimeDimension` and friends in `slayer/core/query.py`, which
  `scripts/gen_python_reference.py` also reads.
- The `query` tool takes `query` and `sql` as sibling arguments and refuses a call with both or neither.
- Help: `slayer/help/catalog.py` loads `content/NN_<id>.md`, with one `_DESCRIPTIONS` entry per topic.
  `HelpCatalog` holds `topics` and `context` only; `get` is an exact lookup; `compose` rejects unknown override
  keys; `_links_resolve` rejects unknown anchors. `RENAMED_TOPICS` applies only to the old `memory:help.<topic>`
  spelling.
- Search indexes one document per heading section of a help topic (`slayer/search/render.py`).
- Both conversions exist: `slayer.engine.slayer_sql.convert` (statement to query objects) and
  `slayer.lang.printer.to_slayer_sql` (query or stage list to statement; it refuses native set queries). Nothing
  outside `slayer.lang` imports the printer today.
- `MemoryService` has no engine; `SearchService`'s engine is optional and the CLI builds it without one. A memory
  stores one `SlayerQuery`.
- Measured today (default server): 61,497 characters in total, 27,296 of them the `query` tool; the seven tools of
  the `query` toolset are 36,312.

Principles that bind this change (`architecture/system.arc42.md` §3): 8 (one reader and writer of SLayer SQL), 13
(every SQL door converts through `lang`), 14 (carriers hold, never re-check), 17 (errors speak the query's
language). The import law: `surfaces`, `search` and `memories` have no arrow to `lang`; each has one to `engine`,
and `engine` has one to `lang`.

## Goals / Non-Goals

**Goals:**

- One place decides what a flavour and a toolset are; every text, schema and renderer reads it.
- Every agent-facing text has one owner and is as short as it can be.
- A SQL-flavour agent never has to read or write a query object.
- No stored link, host recipe or existing caller breaks.

**Non-Goals:**

- No size targets ahead of the texts (decision 7).
- No flavour switch for REST, the CLI or the Python client: they keep returning JSON queries (decision 6).
- No new warnings for behaviour that has no failure behind it (decision 13).
- No printing of native set queries; that is DEV-2570, and they fall back to JSON here.
- No change to the architecture model or to any arc42 file.

## Decisions

### Approach

- **Flavour and toolset are two enumerations in `slayer.core.enums`**, read by `slayer.help`, `slayer.mcp`,
  `slayer.api` and `slayer.cli` (all of which may import `core`).
- **One strict parser** in `slayer/cli.py` reads the flag, then the environment variable, and refuses an unknown
  value before `_server_storage` opens the store. `ToolConfig` gains `flavor` and `toolset`.
- **Tool registration** filters by toolset beside the read-only filter in `_tool_registrar`.
- **Server instructions are built from the served tool set**, not picked from constants, and checked against the
  1,000-character limit at build.
- **Unadvertised arguments** stay real parameters of the `query` handler and are removed from the listed schema
  per flavour (the same mechanism that hides `population_inferred` today, applied at registration). The SQL
  flavour's schema therefore carries no query-object definitions.
- **Per-flavour description text** for a tool comes through the registrar's existing `description=` override;
  per-flavour field text for the non-`query` tools the same way at the parameter.
- **Function names** are rendered into the owning field's description from `BUILTIN_AGGREGATIONS`, `ALL_TRANSFORMS`
  and `SCALAR_SPECS` at build.
- **Help content**: one markdown file per topic. In the seven shared topics an example pair is two adjacent fenced
  blocks tagged by flavour; the catalog loader keeps the block of its flavour and drops the other, before links and
  anchors are derived. `builtin_catalog(context=, flavor=)`; `HelpCatalog` gains `flavor`; `compose` keeps it.
- **Renames are resolved in the catalog's own lookup** (`get` / `require`, and `compose`'s override keys), from one
  table of retired topic ids and one of retired anchors, so `inspect`, search, memory links and catalog link
  validation all inherit them. The retired-anchor table is keyed by `(topic, anchor)`.
- **The engine owns one convert entry and one print entry** for the other packages. `MemoryService` and
  `SearchService` take the engine's statement converter as a dependency; MCP, REST, the CLI and the local Python
  client pass it. The MCP server passes its flavour to the inspect and search renderers, which call the engine's
  print entry. No surface, search or memory module imports `slayer.lang`.
- **`architecture/index.yaml`**: `lang`'s `touches` gains `python.memories` and `python.search`.

### Decisions log

1. Shape topics are `help:json_queries` and `help:sql_queries`, both served in both flavours, each flavour pointing
   only to its own. Weighed: `queries` / `sql` with fixed meanings; one `queries` whose body depends on the
   flavour. **(user)**
2. The old ids `help:queries` and `help:sql` resolve as deprecated spellings. Weighed: refusing them, which breaks
   stored links and host overrides. **(default)**
3. Sections are rewritten freely, with a rename table for retired anchors checked in CI. Weighed: a free rewrite
   with no table; keeping every existing heading. **(user)**
4. The three query-taking arguments accept a statement, stored as its JSON query, and results print in the
   server's flavour. Weighed: text only; inputs only. **(user)**
5. Statement input applies on every surface, not only MCP. **(user)**
6. Printing a stored query as SQL is MCP-only; REST, the CLI and the Python client return JSON. **(default)**
7. No size targets ahead of the text. Each flavour's CI budget is its measured size plus about 1%, set once the
   texts exist; until then each flavour must be no larger than today's 62,000. **(user)**
8. Shared-topic examples are authored as pairs in one file, and only the catalog's flavour is shown. Weighed:
   printing the SQL version from the JSON one (correct but not idiomatic, and fragments cannot be printed); a full
   copy of each topic per flavour. **(user)**
9. Environment variables `SLAYER_MCP_FLAVOR` and `SLAYER_MCP_TOOLSET`, after `SLAYER_MCP_ALWAYS_LOAD_QUERY`; an
   invalid value stops startup. **(default)**
10. `conformance` and `result_binding` are unadvertised in both flavours and documented in `help:sql_queries`.
    From the issue's "out of always-loaded text" and its list of SQL-flavour arguments. **(default)**
11. A catalog records its flavour, and a factory refuses a catalog of another flavour. Weighed: silently serving
    help in the wrong language. **(default)**
12. `slayer serve --flavor` sets the help catalog for the whole app, REST routes included; CLI commands outside a
    server use the JSON catalog. **(default)**
13. A caveat with no failure behind it goes to help; no new warning is invented for it. From the issue's rule 5.
    **(default)**
14. Tool titles stay pinned by their test: they are names. The server description sentence is prose, and its
    equality test goes. **(default)**
15. Vocabulary rules stay as tests (no retired identifiers, functional spelling, qualified examples); bans on
    specific retired phrases go with the wording tests. **(default)**
16. The generated Python reference reads the same field descriptions, so it shortens with them and points to the
    concept docs. **(default)**
17. `recommend_population`'s result is unchanged; only its description is flavoured. **(default)**
18. A memory refuses a statement that converts to a set query or to more than one stage, because a memory stores
    one query. **(default)**
19. Printing and conversion go through the engine, so the architecture model is untouched. **(default)**
20. The engine owns the one print entry and the one convert entry; no surface, search or memory code imports
    `slayer.lang`. **(codex)**
21. `MemoryService` and `SearchService` take the engine's statement converter as a dependency, passed by every
    surface. **(codex)**
22. A statement is converted first and refused on the converted result, with nothing saved. **(codex)**
23. `compose()` keeps the catalog's flavour; tests cover `compose()` and `create_app`. **(codex)**
24. Renames are resolved in the catalog's own lookup, so every reader inherits them. A new link to an anchor that
    names no section and is not retired is refused as today; a stored one gets the listing answer. **(codex)**
25. Instructions are built from the served tool set and tested for every flavour × toolset × read-only
    combination. **(codex)**
26. One strict parser for flag and environment variable, run before the store is opened. **(codex)**
27. One renderer prints stored queries for `inspect` and `search`. In markdown it is a SQL block; in
    `format="json"` the query's value is the statement text, so an agent can pass back what it reads; a multi-stage
    query prints as CTEs; anything the printer refuses falls back to JSON. **(codex)**
28. On the three arguments any string is a statement; none of them takes a saved name today. The spec lists each
    surface. **(codex)**
29. The surface report prints the configuration it measured. **(codex)**
30. Budgets keyed by flavour, toolset and read-only storage: rejected (codex). The issue asks for one budget per
    flavour, and a smaller toolset is a subset of a budgeted surface.

## Risks / Trade-offs

- [The rewrite removes guidance that current evals rely on] → the default stays JSON and is re-evaluated after the
  first flavoured eval run, as the issue says; every removed caveat is either answered by an error or kept in help.
- [A help search on one flavour returns a section of the other flavour's shape topic] → help is searched only when
  `kinds` asks for it, and the hit is the reference for a language the server still accepts.
- [Paired examples drift] → CI runs both versions of every pair and requires equal rows.
- [A SQL-flavour agent reads a JSON query for a native set query] → narrow, and tracked by DEV-2570.
- [A host passes a catalog composed without a flavour] → the factory refuses it with both flavours named, so the
  fix is one argument to `builtin_catalog`.
- [The JSON flavour's `format="json"` and the SQL flavour's differ in the type of a stored query's value] →
  intended (decision 27); REST and the Python client are unaffected.
