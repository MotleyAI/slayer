## Why

MetricFlow v2 adds two kinds of searchable context beside the semantic layer: document indexes (a dataset whose rows are documents) and markdown pages linked to datasets, fields and metrics. SLayer's memories already play the role of pages, but they cannot link entities from their text, and a long memory is searched as one block, so the part that answers a question is not what search returns.

## What Changes

- A dataset can declare a document index (`content`, `title`, `url`, optional `id` fields) in its stored definition, checked when saved. No surface exposes it yet and no rows are read: building and searching document indexes is later work.
- A memory's text can link entities with markdown links whose targets are SLayer references (`[amount](orders.amount)`, `[intro](memory:notes#setup)`, `[time](help:time)`). `save_memory` resolves each target and stores it as its canonical id; an unresolvable link refuses the save on every surface. The link targets are entities of the memory, as its tags are.
- `linked_entities` may be omitted when the text links an entity.
- Memories and help topics are split into sections at their headings. Search indexes each section and returns a memory or help topic with its best-matching section; `inspect` reads one section by `#<anchor>`.
- `inspect` of a memory lists the entities it links; a dataset's `Learnings` shows only the linking sections of a sectioned memory.
- The bundled help topics link each other with inline links, checked when a help catalog is composed.
- Forgetting a memory no longer deletes the embedding of another memory whose id extends it with a dot.

## Capabilities

### New Capabilities
- `models/document-indexes`: declaring a dataset's document index, storing it and checking it when the dataset is saved.
- `memories/links`: inline entity links in a memory's text, their canonicalisation at save, the entities they add, and how `inspect`, `Learnings`, search and the access view read them.
- `search/sections`: splitting memories and help topics into sections, indexing and embedding each section, section hits, and reading a section by anchor.
- `help/links-and-sections`: inline links between help topics, checked at catalog composition, and help sections.

### Modified Capabilities
<!-- none: no existing requirement changes -->

## Impact

- Code: `slayer.core` (markdown link and section parser, `SlayerDataset.document_index`, SLAYER dataset payload), `slayer.memories` (save-time link canonicalisation, effective entities), `slayer.storage` (memory entity index, access view, embedding cascade, document-index save checks), `slayer.search` (section documents, best-section reduction, section embeddings, graph mentions), `slayer.inspect` (memory linked entities, section reads, `Learnings`), `slayer.help` (catalog link checks, linked topics, help content).
- Surfaces: `save_memory` (MCP, REST, CLI, Python client) accepts text links and an omitted `linked_entities`; search hits gain `section` and `heading_trail`; `inspect` accepts `#<anchor>` references.
- Architecture: `architecture/model.c4` gives the `memories` bucket the `memories` spec group.
- Builds on DEV-2718 (help kind, `kinds`, unified ranking), merged into this branch; this change merges after it.
