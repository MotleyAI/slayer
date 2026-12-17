## Why

Ossie's `ai_context` and `dimension.is_time` have no typed home in memory. `ai_context` is a `meta["osi_ai_context"]` stash each reader parses by hand, so synonyms carry no search weight, compact views show nothing, a relationship's context shows nowhere, a `SLAYER`-held model metric loses it, and no tool edits it below the model. `dimension.is_time` is never read, so the time axis follows the datatype alone although the docs say the role is honoured.

## What Changes

- Datasets, fields, dataset metrics and relationships carry a typed `ai_context`; fields carry Ossie's `dimension` (`is_time`). One derivation gives a field's time role.
- **BREAKING**: a load no longer copies `ai_context` into `meta["osi_ai_context"]`. A dataset given with that key (or `meta["osi_is_time"]`) is still read into the attribute.
- Search: separate instructions, synonyms and examples lines; a boosted lexical field for synonyms; a relationship's context on its declaring dataset's entry.
- `inspect`: every part at every level in full views, relationships included; instructions wherever a compact view shows a description; a dataset view shows its model's instructions once.
- `datasets_summary` lists each semantic model once with its description and instructions, and shows instructions beside each description.
- `create_dataset` / `edit_dataset` set and clear `ai_context` on the dataset and on each field, metric and relationship, and a field's `dimension`. `edit_semantic_model` clears a model's `ai_context` with `null`.
- A `SLAYER`-held model-scoped metric keeps its `ai_context` on load.
- A dataset's axis is a field with the time role and a calendar type. **BREAKING**: a temporal field marked `is_time: false` is no axis candidate, and a declared `default_time_dimension` naming it is refused at save.
- A non-calendar field marked `is_time: true` is classified as a time dimension and stays refused as an axis and as a query time dimension, with a message naming the remedy.
- The stored format is unchanged: no new `SLAYER` payload version.

## Capabilities

### New Capabilities
- `models/time-role`: a field's time role, how it is derived, where it shows, and how it follows a field through query stages.
- `search/agent-context`: how `ai_context` is held, indexed, shown to agents and edited.

### Modified Capabilities
- `models/semantic-model-documents`: `ai_context` is read into a typed attribute, not into `meta`; `dimension.is_time` is read as written.
- `queries/time-spine`: an axis needs the time role and a calendar type; a declared default without the role is refused at save.

## Impact

- `slayer/core` (dataset models, time-axis rule, typed errors), `slayer/storage` (document load, save and export mapping, `SLAYER` payload boundary), `slayer/search` (rendering, index schema, lexical query), `slayer/inspect`, `slayer/mcp`, `slayer/api`, `slayer/cli`, `slayer/client`, `slayer/graphql`, `slayer/engine` (stage field metadata).
- Docs: datasets, semantic-models and search concept pages, Ossie import, export and compliance pages, `reference/mcp.md`, an upgrade note for the `meta` key and the refused default.
- No stored document changes and no migration.
