## Why

`search(question="which city does a customer live in", max_results=3)` returns two help topics and the built-in `time_spine` dataset, and not `customers.city` (DEV-2718). Three structural causes produce it:

- Help topics are package content stored as memories, so they sit in every search and need special cases in inspect, seeding, read-only storage and cleanup.
- Each retriever ranks memories and entities in separate lists that fusion interleaves, so the best memory always ties with the best entity.
- The lexical channel scores stop words.

## What Changes

- Help becomes its own read-only entity kind, `help`, with ids `help:<topic>`, served from a help catalog and never written to storage.
- `inspect` reads a topic (`entity_type='help'`) and, with no reference, lists every topic.
- `search` gains `kinds`. Its default is every kind except `help`; `kinds=['help']` searches the topics.
- `search` ranks memories and entities in one list per retriever. The earlier per-kind interleave stays selectable through `SLAYER_SEARCH_FUSION`.
- The lexical channel ignores English stop words.
- Help embeddings are cached in the per-user cache directory, outside the store.
- `cypher_filter` is deprecated until 3.0 in favour of `kinds`.
- The server no longer seeds help into the store at startup. Old help rows read as deleted, and `slayer storage upgrade` deletes them.
- Deprecated until 3.0: the reference spelling `memory:help.<topic>`, and the host entry points of `slayer.memories.help_seed` (`seed_help_memories` writes nothing and sets the process default catalog).

## Capabilities

### New Capabilities
- `help/topics`: the help kind, the catalog, reading and listing topics, the old spellings and entry points, old stored rows.
- `search/kinds`: the `kinds` filter, help as a searchable kind, the help embeddings cache, the `cypher_filter` deprecation.
- `search/ranking`: one ranking per retriever, the fusion setting, stop words.

### Modified Capabilities
- `mcp/tool-surface`: instructions and descriptions cite `help:` topics; the two help-topic requirements move to `help/topics`.
- `cli/read-only-storage`: the bundled-help requirement is removed; agent-facing text cites `help:` topics.
- `compatibility/ossie-vocabulary`: old help references convert to `help:` ids; the warm-store scenario follows the new behaviour; old kind names convert in `kinds`.
- `queries/time-points`: server factories validate `SLAYER_NOW` before ingesting; help seeding is gone.
- `models/model-access`: `help:` references link no model.

## Impact

- Code: new package `slayer.help`; `slayer.search` (index, retrievers, service), `slayer.inspect`, `slayer.memories` (resolver, `help_seed` deprecated forms, the old-rows view), `slayer.mcp`, `slayer.api`, `slayer.cli`, `slayer.client`, the storage upgrade.
- Architecture: `architecture/model.c4` gains the node `help` and four relations (approved wording in design.md); the diagram in `architecture/system.arc42.md` is regenerated.
- Agent surface: server instructions, tool descriptions, query schema field descriptions, help topic bodies.
- Docs: search, memories, MCP, CLI, REST and Python client references, getting-started pages, configuration, upgrade notes.
- Follow-up: DEV-2728 serves the help kind as a skill over MCP.
