# Memories

SLayer carries an agent-memory layer alongside the semantic layer. A
**memory** is a free-form note that an agent has written about a part of
the schema, optionally bundled with an example `SlayerQuery`. Memories
are indexed by the **canonical entities** they reference (datasets,
fields, named metrics, custom aggregations), so before issuing a new
query an agent can call [`search`](search.md) and pull back every note
or example previously saved against the entities in its draft (plus
canonical entity matches via tantivy full-text — see the search docs).

A memory has two flavours:

- **Learning** — a memory with no attached query. Surfaces in a dataset
  `inspect` and as a `kind="memory"` hit in `search` with
  `hit.query is None`.
- **Query-bearing** — a memory whose `query` field carries a
  `SlayerQuery`. Surfaces only via `search`, as a `kind="memory"` hit
  with `hit.query is not None`. Not rendered in a dataset `inspect`.

Both flavours land in the same flat `SearchResponse.results` list;
callers split on `hit.query` rather than on separate
buckets. The split is implicit at save time: pass an entity list to
`save_memory` to record a learning; pass a `SlayerQuery` and the
memory carries that query.

SLayer's conceptual help is not a memory: it is the read-only kind `help` (`help:intro` … `help:queries`, see [Help topics](../reference/mcp.md#help-topics)), shipped with the package and never written to the store. A memory can link a help topic (`linked_entities=["help:time"]`), and `search(entities=["help:time"])` returns the memories linked to it. Help memory rows written by earlier versions read as deleted; [`slayer storage upgrade`](../reference/cli.md#slayer-storage) deletes them.

## The canonical entity form

Every persisted entity is exactly one of:

| Form | Example |
|------|---------|
| `<datasource>` | `mydb` |
| `<datasource>.<dataset>` | `mydb.orders` |
| `<datasource>.<dataset>.<leaf>` | `mydb.orders.amount` |

Inputs that aren't already in this shape are normalised at save time:

- **Aggregation suffixes are stripped.** `sum(orders.revenue)`,
  `weighted_avg(orders.revenue, weight=orders.qty)`, and `corr(orders.revenue, other=orders.qty)` all
  canonicalise to `<ds>.orders.revenue`. The aggregation itself is
  not an independent entity.
- **`count(orders.*)` collapses to its dataset.** It's "count of all rows
  on this dataset," so the entity is the dataset (`count(*)` collapses to the population).
- **Multi-hop dotted paths keep only the leaf.** A query referencing
  `orders.customers.regions.name` produces `{mydb.orders,
  <regions-ds>.regions.name}` — intermediate hops on the relationship path
  are discarded.
- **Named metrics and custom aggregations are opaque.** A learning
  tagged against `mydb.orders.aov` does **not** also recurse into the
  `aov` expression and tag every field it references.

Equality is plain string equality on the canonical form, so two
callers using `sum(orders.revenue)` and `mydb.orders.revenue` reach the same
record.

## The two write-side MCP tools

Memory retrieval is part of [`search`](search.md) (one tool covers
both memories and canonical entity discovery). This page covers only
the write side.

### `save_memory(learning, linked_entities?, id?, description?)`

Persist a memory. `linked_entities` accepts either form, and may be
omitted when the learning links an entity (see
[Links in the learning](#links-in-the-learning)):

- **List of entity strings** — each is resolved strictly; ambiguous
  bare-field matches and unknown segments raise. `memory:<id>`
  references to other memories are also valid (cross-memory linking),
  and so are `help:<topic>` references to help topics.
- **An inline `SlayerQuery` (dict)** — the entity extractor walks
  `population`, `dimensions`, `time_dimensions`, `metrics`, and
  `filters`; resolution warnings are non-fatal. The query is also
  stored on the memory.

`id` is optional. Omit it to let the allocator pick the next monotonic
int-shaped id (`"1"`, `"2"`, ...). Supply a string for a stable
user-controlled id (`"kb.policy.42"`) — useful for knowledge-base
ingestion pipelines. Charset excludes `:`, `/`, `?`, `#`, whitespace,
and ASCII control characters. Duplicate id → unconditional **upsert**,
`created_at` preserved. In the default YAML storage, an id that differs
only by letter case from an existing one (`X` vs `x`) raises
`IdCollisionError` — ids are filenames there, and case variants collide
on macOS / Windows.

`description` is optional (≤ 500 chars). When set, `search(compact=True)`
and `inspect(entity_type="dataset", compact=True)` surface this short preview instead of
the full `learning` body — the token-saving counterpart of the verbose
body. Empty / whitespace-only `description` is normalized to `None` at
save time. When unset, compact rendering falls back to the first
non-empty paragraph of `learning` (capped at 500 chars).

Returns `memory_id` (a non-empty string), the canonical entities
stored, and any non-fatal warnings.

**Embedding side effect.** When the `advanced_search` extra is
installed and `SLAYER_EMBEDDING_MODEL` resolves to a configured
provider, `save_memory` also embeds the new memory inline so it
participates in the embedding-similarity search channel right away.
Embed failures are non-fatal and surface as warnings; the memory is
still persisted. Without the extra installed, no embedding is created
and search continues via the tantivy + BM25 channels.

Learning form:

```json
{
  "learning": "orders.is_returned in {0,1,NULL}; treat NULL as not returned",
  "linked_entities": ["orders.is_returned"]
}
```

Query-bearing form:

```json
{
  "learning": "Total paid revenue",
  "linked_entities": {
    "population": "orders",
    "metrics": ["sum(orders.amount)"],
    "filters": ["orders.status = 'paid'"]
  }
}
```

### Links in the learning

A markdown link whose destination is a SLayer reference links that
entity: `[amount](orders.amount)`, `[setup](memory:notes#setup)`,
`[time](help:time)`. Reference definitions (`[t]: orders.amount`) count
too; external links (`https://…`, `mailto:`), images and text in code
spans or code blocks do not. `save_memory` resolves each destination as
it resolves a `linked_entities` item and stores it as its canonical id
(`shop.orders.amount`), changing only the destination; the response's
`rewritten_links` lists each rewrite. A link that does not resolve,
resolves ambiguously, or names an unknown section refuses the save on
every surface.

`#<anchor>` names a section: in-text (`[below](#margin)`) or after a
`memory:<id>` / `help:<topic>` destination. A section's anchor is its
heading lower-cased, with every character but letters, digits, `-`, `_`
and spaces removed and spaces as `-`; a repeated heading takes `-1`,
`-2`, ….

A memory's entities are its `linked_entities` tags together with its
link destinations (without anchors): listing by entity, the `search`
datasource filter, `matched_entities`, `Learnings` and access policies
all read both. Removing a link from the text removes that entity unless
a tag names it. Text is never rewritten after its save: a link to a
deleted entity stays in the text and reads as dangling.

```json
{
  "learning": "Net revenue is [amount](orders.amount) minus refunds."
}
```

### `forget_memory(id)`

Delete by id. Accepts the canonical string id (`"1"`, `"kb.policy.42"`)
or — for back-compat — a legacy int that is stringified decimally.
Raises a friendly error if the id is invalid or the memory does not
exist.

**Cascade-on-delete.** Removing a memory also strips every
`memory:<id>` reference to it from every other memory's `entities`
list (exact-match only — `memory:42` never strips `memory:421`).

## Recommended agent workflow

1. **Plan the query.** Decide the population and the fields / metrics you
   intend to use.
2. **Call `search` first.** Pass the entities you're considering (and/or
   the draft query, and/or a free-text `question`). Walk
   `response.results`: hits with `kind="memory"` are prior notes (a
   `hit.query is not None` marks a saved example query); other kinds
   surface canonical entities matched by the full-text / embedding
   channels. Memory hits may flag pitfalls you'd otherwise hit (NULL
   handling, units, deprecated fields, etc.).
3. **Issue the actual query** via the `query` tool.
4. **Save what you learn.** When you discover a non-obvious quirk
   (encoding, NULL semantics, business rule), call `save_memory`
   with the entities involved so the next agent benefits.

## `inspect` integration

A dataset `inspect` (`compact=False`) automatically renders a `Learnings` section listing
every memory **whose `query` is `None`** and whose entities (tags and
links) overlap the dataset's own entity set (the dataset itself, every field,
every named metric, every custom aggregation). A memory with headings
that matches only through its links shows only the sections linking the
dataset, each labelled `memory:<id>#<anchor>`. Query-bearing memories
appear only via `search` (as `kind="memory"` hits with
`hit.query is not None`). The section is auto-pruned when there are
no matches — no header is emitted in that case.

`inspect(reference="memory:<id>")` lists the memory's linked entities
(tags and links) with their kind and description, flagging each
dangling or not-canonical destination; `memory:<id>#<anchor>` reads one
section with the sections nested under it.

## Surfaces

The memory write-side tools are also available outside MCP:

- **REST**: `POST /memories`, `DELETE /memories/{id}`.
- **CLI**: `slayer memory save --learning ... --entities ...`,
  `slayer memory forget <id>`.
- **Python client**: `SlayerClient.save_memory(...)`,
  `forget_memory(...)` — all async; the local-mode client
  (constructed with `storage=`) skips HTTP and goes through
  `MemoryService` directly.

For retrieval, see [`search`](search.md) (MCP `search`, REST `POST
/search`, CLI `slayer search`, `SlayerClient.search`).

## Storage layout

YAML stores one Markdown file per memory at `memories/<id>.md` — YAML
frontmatter for the structured fields (`description`, `entities`,
`query`, `created_at`, `version`) and the Markdown body as the
`learning`. The id is the filename (not repeated in the frontmatter).
A legacy flat `memories.yaml` is migrated into per-file `.md` on first
open (and then deleted). SQLite uses a `memories` table plus a
`memory_entities` index table for the entity-overlap filter.

IDs are non-empty strings. The auto-allocator walks
`max(int-shaped id) + 1` over the existing corpus where "int-shaped"
means pure-digit, no-leading-zero (`"42"` counts; `"001"` and
`"42abc"` do not). User-supplied ids share the namespace; duplicates
upsert (and preserve the original `created_at`). Ids of deleted
memories may be reused by the allocator; `delete_memory` cascades to
drop the matching embedding row AND strips every other memory's
`memory:<id>` reference to it, so reuse never strands data.

### Cascade-on-delete

When a `delete_dataset` / `delete_datasource` / `forget_memory` /
`edit_dataset_remove` call removes a leaf, every dangling reference to
it is stripped from every memory's `entities` list. The match
predicate splits by ref kind:

- `<ds>.<dataset>[.<leaf>]` — exact match OR strict dotted-path
  descendant (`mydb.orders` strips both `mydb.orders` and
  `mydb.orders.amount`; `mydb.orders_archive` is **not** touched).
- `memory:<id>` — exact-match only (`memory:42` does not strip
  `memory:421` or `memory:42.y`).

Memories with zero entities after the strip are kept — the learning
text stands alone, and the memory still surfaces via the tantivy and
embedding channels.

The embedded text for a memory is `learning` only (entity tags are
excluded), so cascade-strip rewrites do **not** change the embedding
content hash and the per-memory refresh hash-skips. Zero embedding
calls per deleted entity. A memory with headings is embedded one
section at a time (`memory:<id>#<anchor>`): a save embeds only the
sections whose text changed and deletes the rows of sections it no
longer has. Forgetting a memory deletes its own rows only, never those
of `memory:<id>.<more>`.

### Defense-in-depth cleanup at ingest

`slayer ingest` / `--ingest-on-startup` runs a second cleanup pass
over each datasource's memories: every reference is probed against
storage, and ones that resolve to a definitive "not found" are
stripped from the persisted `entities` list. Transient lookup failures
keep the reference (a raise is treated as "ref intact"), so infra
hiccups never drop data.

Stale `Memory.query` (the optional inline query attached to
example-queries memories) gets a warning rather than a rewrite — the
query is left alone, and an agent reading the warning re-saves the
memory to clean it.

### Search-time semantics

`search(entities=...)` is **lenient**: unresolved entities and memory
references become warnings rather than raising. The surviving
canonical set shows up in `resolved_input_entities`.

Stale tags on persisted memories are filtered out at retrieval time
(belt) before BM25 ranking, so they neither contribute to scoring nor
surface in `matched_entities`. No write-back — the persisted entity
list is unchanged.
