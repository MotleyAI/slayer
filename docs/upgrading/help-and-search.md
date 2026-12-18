# Upgrading Help Topics and Search

SLayer's help topics are no longer memories seeded into the store: they are a read-only entity kind, `help`, served
from a catalog shipped with the package. `search` gains a `kinds` filter that replaces `cypher_filter`, and ranks
memories and entities in one list. Every earlier spelling and entry point keeps working until 3.0, with a deprecation
warning.

## Help topics have `help:` ids

| Before | Now |
|---|---|
| `inspect(reference="memory:help.intro", entity_type="memory")` | `inspect(reference="help:intro", entity_type="help")` |
| `slayer inspect memory:help.intro --type memory` | `slayer inspect help:intro --type help` |
| `memory:help.models` | `help:datasets` |
| `memory:help.joins` | `help:relationships` |
| `search(question="…")` surfacing a help topic | `search(question="…", kinds=["help"])` |
| `linked_entities=["memory:help.time"]` | `linked_entities=["help:time"]` |

`inspect(entity_type="help")` with no reference lists every topic (CLI: `slayer inspect --type help`). A bare topic
name (`reference="time"`) also works with `entity_type="help"`. `memory:help.<topic>` still resolves, with a
`deprecated_input` warning naming the new id. See [Help topics](../reference/mcp.md#help-topics).

## Hosts pass a help catalog

A host that customised the topics with `seed_help_memories` passes a catalog to the server factory instead:

```python
from slayer.help import HelpTopic, builtin_catalog

catalog = builtin_catalog(context={"product": "Motley"}).compose(
    override={"time": HelpTopic(id="time", description="Read before any time filter.", body="...")},
    extra=[HelpTopic(id="motley.reports", description="Read before building a report.", body="...")],
)
mcp = create_mcp_server(storage=storage, help_catalog=catalog)  # slayer.mcp.server
app = create_app(storage=storage, help_catalog=catalog)         # slayer.api.server
```

`InspectService` and `SearchService` take the same `help_catalog` argument. `seed_help_memories` writes nothing now:
it sets the process default catalog, used by every surface given no catalog, and warns. `with_bundled_help` returns
the storage it is given, and the factories ignore `_seed_help`.

## Old help rows are deleted by `slayer storage upgrade`

The `help.<topic>` memory rows an earlier version seeded stay in the store but read as deleted everywhere: they are not
listed, inspected as memories or returned by `search`. [`slayer storage upgrade`](../reference/cli.md#slayer-storage)
deletes them with their embeddings; `--dry-run` reports each as `would delete`.

## `kinds` replaces `cypher_filter`

| Before | Now |
|---|---|
| `cypher_filter="MATCH (n:Memory) RETURN n.id AS id"` | `kinds=["memory"]` |
| `cypher_filter="MATCH (n:DatasetField:Metric) RETURN n.id AS id"` | `kinds=["field", "metric"]` |
| `--cypher-filter 'MATCH (n:Dataset) RETURN n.id AS id'` | `--kind dataset` |

`cypher_filter` keeps working until 3.0 with a `deprecated_input` warning; given with `kinds`, both apply. It never
returns help hits. See [Search](../concepts/search.md#kinds-filter).

## Search ranks memories and entities together

Each retriever now ranks memories and entities in one list, so a weakly matching note no longer takes a top place for
being a memory. The full-text channel also ignores English stop words. To get the earlier interleave back, set
`SLAYER_SEARCH_FUSION=per_kind`; see [Search configuration](../configuration/search.md).
