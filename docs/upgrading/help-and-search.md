# Upgrading help topics and search

SLayer's help topics are no longer memories in your store. They ship with SLayer, as their own kind of entity:
`help`. Search gets a `kinds` filter in place of `cypher_filter`, and ranks memories and other hits in one list.

Read this page if you used SLayer 2.4 or earlier and your agent, app or prompts name help topics such as
`memory:help.intro`, or call search with `cypher_filter`. You can skip it if you only send queries.

Your agent needs no change. The help it reads already uses the new names.

## What to do

1. **Copy your store.** Step 4 deletes the old help rows. See [Rolling back](#rolling-back).
2. **Rename help topics** in your prompts, code and memory links. See [What changes](#what-changes).
3. **Replace `cypher_filter` with `kinds`.**
4. **Delete the old help rows.**

    ```bash
    slayer storage upgrade --storage ./slayer_data --dry-run
    slayer storage upgrade --storage ./slayer_data
    ```

    The dry run lists each old help row as `would delete`. The upgrade deletes them, and rewrites memory links
    `memory:help.<topic>` as `help:<topic>`.

You can wait. Every earlier spelling keeps working until SLayer 3.0, with a deprecation warning. Until you run step 4,
the old help rows stay in the store, but SLayer hides them. The upgrade is safe to run again.

<a id="kinds-replaces-cypher_filter"></a>

## What changes

| Before | Now |
|--------|-----|
| `inspect(reference="memory:help.intro", entity_type="memory")` | `inspect(reference="help:intro", entity_type="help")` |
| `slayer inspect memory:help.intro --type memory` | `slayer inspect help:intro --type help` |
| `memory:help.models` | `help:datasets` |
| `memory:help.joins` | `help:relationships` |
| `memory:help.<topic>` | `help:<topic>` |
| `search(question="…")` returning help topics | `search(question="…", kinds=["help"])` |
| `linked_entities=["memory:help.time"]` | `linked_entities=["help:time"]` |
| `cypher_filter="MATCH (n:Memory) RETURN n.id AS id"` | `kinds=["memory"]` |
| `cypher_filter="MATCH (n:DatasetField:Metric) RETURN n.id AS id"` | `kinds=["field", "metric"]` |
| `--cypher-filter 'MATCH (n:Dataset) RETURN n.id AS id'` | `--kind dataset` |
| `seed_help_memories(...)`, `with_bundled_help(...)`, `_seed_help` | A `help_catalog` passed to the server. See [Custom help topics](#custom-help-topics). |

To list every help topic, your agent calls `inspect` with the entity type `help` and no reference. On the CLI, run
`slayer inspect --type help`. See [Help topics](../reference/mcp.md#help-topics).

## What you can rely on

Every spelling in the "Before" column works until SLayer 3.0. Each use returns a `deprecated_input` warning that names
the new spelling.

## What you may notice

- **Search leaves help topics out.** Add `help` to `kinds` to search them. See
  [Search the help topics](../concepts/search.md#search-the-help-topics).
- **Notes no longer jump to the top.** Search ranks memories and other hits in one list, by score. A weak match on a
  note takes a lower place than before.
- **Common words match nothing.** Words such as "the" or "in" no longer find entries.
- **`cypher_filter` never returns help topics.** Use `kinds` instead.
- **Old help ids are reserved.** Until SLayer 3.0, you cannot save a memory with an id such as `help.time`.
- **A topic name works on its own.** With the entity type `help`, `inspect` reads `time` as `help:time`.

## What you may need to change

### The old ranking

To rank memories and other hits apart, as before, set `SLAYER_SEARCH_FUSION=per_kind` where SLayer runs. See
[Search configuration](../configuration/search.md#fusion-method).

### Custom help topics

This applies if your Python app replaced or added help topics with `seed_help_memories`. Pass a help catalog to the
server instead:

```python
from slayer.help import HelpTopic, builtin_catalog

catalog = builtin_catalog(context={"product": "Motley"}).compose(
    override={"time": HelpTopic(id="time", description="Read before any time filter.", body="...")},
    extra=[HelpTopic(id="motley.reports", description="Read before building a report.", body="...")],
)
mcp = create_mcp_server(storage=storage, help_catalog=catalog)  # slayer.mcp.server
app = create_app(storage=storage, help_catalog=catalog)         # slayer.api.server
```

`InspectService` and `SearchService` take the same `help_catalog` argument.

A server with `flavor="sql"` needs a catalog built with `builtin_catalog(flavor="sql", ...)`. Given a catalog of
the other flavour, it refuses to start and names both. That catalog has two topics, `sql_queries` and `datasets`.
An override of any other topic, such as `time`, is refused: override one of the two, or add your own topic. On a
`sql` server, `help:time` and the other topics only the `json` catalog has read as `help:sql_queries`. A memory
saved there with such a link stores `help:sql_queries`, without its section, and the reply warns. To keep the link
to the section, save the memory through a `json` server.

The topics `queries` and `sql` are now `json_queries` and `sql_queries`:

- `help:queries` and `help:sql` still read as the new topics, with a deprecation warning. This holds in `inspect`,
  `search`, a memory's links and your own topics' links.
- An override keyed `queries` or `sql` still replaces the renamed topic, with the same warning. Key it by the new id.
  A `sql` catalog has no `json_queries`, so it refuses an override keyed `queries`.

- `seed_help_memories` writes nothing now. It makes its topics the default for every server given no catalog, and
  warns.
- `with_bundled_help` returns the storage it is given, and warns.
- The servers ignore `_seed_help`.

`slayer storage upgrade` does not delete the rows of your own topics. To delete them, list them with
`stored_help_rows(storage, catalog=catalog)` from `slayer.memories.help_rows`, then delete them through the storage.

## Rolling back

SLayer changes no help row until you run `slayer storage upgrade`. To go back to an earlier release after the
upgrade, restore the copy of the store you made in step 1.
