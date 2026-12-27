## Why

A SLayer SQL statement saved as a memory's example query or as a dataset's query is stored only as the JSON query it
converts to, so its author never reads it back: a `sql`-flavour `inspect` or `search` shows the printer's form of the
JSON query, which differs from what was written and is often not readable by SQL's own rules
(`WITH (native_names = TRUE)`), or JSON where the printer refuses the query. The reverse conversion cannot be exact
from the JSON query alone.

## What Changes

- A memory and a query-backed dataset saved from a statement keep the statement text, character for character,
  beside the JSON query. The JSON query stays what runs and what entities are read from.
- One door writes the pair: a statement stores both; a JSON query given alone stores no text and removes a stored
  one; a save giving both is refused when the text does not convert to that JSON query.
- A `sql`-flavour MCP `inspect` and `search` show the stored text. Each such read converts the text again and
  compares it with the stored query; on a mismatch the text is still shown, with a warning that names re-saving
  the statement as the fix. The printer is used only for a query stored without text.
- REST, the CLI and the Python client return the text as a field of the dataset, the memory and the search hit. A
  `json`-flavour MCP server replies as before.
- The text follows its query through every re-save, the access view, a store upgrade and an Ossie export.
- A dataset's text is held in its `SLAYER` entry, under a new payload version written only when a text is held.

## Capabilities

### New Capabilities
- `lang/stored-statements`: the statement text stored beside a saved JSON query: how it is saved and checked, where
  it is shown, and how it follows its query.

### Modified Capabilities
- `lang/statement-inputs`: what a saved statement stores is its text and its JSON query, not the JSON query alone.
- `mcp/flavours`: on a `sql`-flavour server a stored query is shown as its stored text; the printer writes it only
  when no text is stored.
- `models/stored-format`: a dataset's `SLAYER` entry holds the statement text, under a new payload version.

## Impact

- Models: `SlayerDataset.source_statement`, `Memory.query_statement`, the search hit's `query_statement`, and the
  dataset payload's `source` structure and payload version.
- Engine: `slayer/engine/slayer_sql.py` (the one door and the check), `SlayerQueryEngine.save_dataset` and
  `create_dataset_from_query`.
- Services and surfaces: `slayer/memories/service.py`, `slayer/search/service.py`, `slayer/inspect/` (learnings,
  dataset and memory renders), `slayer/mcp/server.py`, `slayer/api/server.py`, `slayer/cli.py`,
  `slayer/client/slayer_client.py`.
- Storage: document mapping and extensions, the YAML and SQLite memory rows, the access view, the Ossie export.
- Docs and help topics that say a saved statement is stored as its JSON query.
- Depends on DEV-2771 (unmerged): two of the modified requirements are added by its change.
- Out of scope: how a saved statement runs compared with a direct run (DEV-2838); a memory holding a multi-stage or
  set query (DEV-2845); the printer's own output (DEV-2841).
