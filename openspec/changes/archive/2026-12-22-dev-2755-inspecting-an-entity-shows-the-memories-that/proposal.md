## Why

A memory tagged with `orders.order_total` shows in `inspect('orders', compact=False)` but not in an inspect of the
field itself, nor in any compact view. An agent that goes straight to the entity it is about to use never sees the
memory written about it.

## What Changes

- Every `inspect` of an entity a memory can reference — field, metric, aggregation, model-scoped metric, dataset,
  datasource, memory and help topic — lists, in a `Learnings` block (JSON `learnings`), the memories whose explicit
  entities name it. A dataset keeps its wider rule: the dataset and its fields, metrics and aggregations.
- A memory can reference a model-scoped metric: a `linked_entities` entry or a text link naming it, bare or as
  `<ds>.<name>`, is stored as `<ds>.<name>`. `inspect` of the memory lists it as a `metric`, the access view hides it
  when it hides the metric, and removing the metric strips it from memory tags.
- A memory's explicit entities are its text links plus, when it carries no query, its tags. Whether a memory carries a
  query no longer decides whether it shows; a query memory shows only through its text links.
- Compact mode (the default) lists a one-line preview per memory; `compact=false` lists the body, or its linking
  sections, and a query memory's query. A compact dataset now lists its memories too.
- Whole-memory entries are labelled `memory:<id>` (was `M<id>`), and a full entry's body is cut by
  `descriptions_max_chars`.
- A full `inspect` of a memory shows its query.
- The same on MCP, REST, the CLI and the Python client, in markdown and JSON, for single and batch references.
- Docs and the `compact` descriptions say so.

## Capabilities

### New Capabilities

- `memories/learnings`: which memories an `inspect` lists for the inspected entity, and how compact and full views
  render them, the query a memory carries included.

### Modified Capabilities

- `memories/links`: an inspect's `Learnings` read a memory's explicit entities rather than all its entities, and the
  linking-sections rule applies to the `Learnings` of any inspect, not only a dataset's; a model-scoped metric is an
  entity a memory can reference.

## Impact

- `slayer/inspect/` (`service.py`, `dataset_render.py`): one shared Learnings lookup and render, called by every
  inspect kind; the memory inspect renders its query.
- `slayer/memories/resolver.py` (model-scoped metrics, bare and as `<ds>.<name>`), `slayer/storage/base.py`
  (`live_entity`; stripping memory tags when a model-scoped metric is removed), `slayer/storage/access_filtered.py`
  (a hidden model-scoped metric's id hides as a hidden dataset's does).
- `slayer/mcp/server.py` (`inspect` `compact` description), `slayer/cli.py` (`--no-compact` help) and the regenerated
  CLI reference.
- `docs/concepts/memories.md`, `docs/reference/mcp.md`, `docs/reference/rest-api.md`,
  `docs/reference/python-client.md`.
- Output change on every inspect surface: compact views gain a `Learnings` block when memories match; dataset entries
  are labelled `memory:<id>`; dataset `Learnings` now include query memories that link the dataset in their text.
