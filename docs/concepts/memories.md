# Memories

A memory is a free-form note about your data, such as "order_total includes tax". It can be linked to datasets,
fields or metrics.

Memories are useful for storing any context that doesn't fit in datasets. You or your agents add them, if allowed.
Your agent finds them through [`search`](search.md). `inspect` on a field, metric, dataset, datasource or memory lists
the memories linked to it. On a dataset, that includes the memories linked to its fields and metrics.

!!! example "How it works"

    Your agent saves a note about `orders.order_total`:

    ```json
    {
      "learning": "order_total includes tax. Subtract tax_paid for net revenue.",
      "linked_entities": ["orders.order_total"]
    }
    ```

    A later search for that field returns the note next to the field itself:

    ```text
    $ slayer search --entity orders.order_total --max-results 2
    Resolved input entities: jaffle_shop.orders.order_total

    Results (2):
      [field] jaffle_shop.orders.order_total (score=0.0164)
        Final order amount including tax, in dollars.
      M 1 (score=0.0164)
        order_total includes tax. Subtract tax_paid for net revenue.
    ```

## The parts of a memory

- **Learning**: the note itself, in plain text or Markdown.
- **Linked entities**: the datasets, fields and metrics the note is about. Search matches on these. You list them,
  or [link them in the note](#link-a-name-in-the-note).
- **Query**: an example query saved with the note. Optional.
- **Description**: a one-line preview. Search shows it instead of the whole note. Optional.
- **Id**: SLayer numbers memories `1`, `2`, `3`. You can choose a name instead, such as `sales.refunds`.

## How an agent uses memories

1. It plans a query and picks the fields.
2. It calls `search` with those fields, or with its draft query.
3. It reads the memories in the result, such as units, NULL meanings or business rules.
4. It runs the query.
5. When it learns something new, it calls `save_memory`, so the next session knows.

## Examples

The examples are `save_memory` arguments. They run on the bundled demo (`slayer datasources create demo --ingest`).

### Save an example query

Pass a query instead of a list. SLayer links the memory to every field the query reads and keeps the query.

```json
{
  "learning": "Completed revenue",
  "linked_entities": {
    "metrics": ["sum(orders.order_total)"],
    "filters": ["orders.status = 'completed'"]
  }
}
```

This memory is linked to `jaffle_shop.orders`, `jaffle_shop.orders.order_total` and `jaffle_shop.orders.status`.
Search returns it with its `query`. A [SLayer SQL](../interfaces/slayer-sql.md#where-a-query-is-saved) statement
works too, and is kept as written.

### Name a memory and give it a preview

Saving again with the same `id` replaces the memory. Search shows the `description` instead of the full note.

```json
{
  "id": "sales.refunds",
  "learning": "Refunded orders stay in orders with status 'refunded'.\n\nThey still count in order_total.",
  "description": "Refunds are rows with status refunded",
  "linked_entities": ["orders.status"]
}
```

### Link a name in the note

A Markdown link to a name links the memory to it, so you can leave out `linked_entities`. SLayer stores the link with
the full name: `[order_total](jaffle_shop.orders.order_total)`.

```json
{
  "learning": "Net revenue is [order_total](orders.order_total) minus [tax_paid](orders.tax_paid)."
}
```

This memory is linked to `jaffle_shop.orders.order_total` and `jaffle_shop.orders.tax_paid`. A link to a name SLayer
cannot find stops the save. Web links do not count.

### Link to another memory or a help topic

`memory:<id>` links one memory to another. `help:<topic>` links a [help topic](../reference/mcp.md#help-topics).

```json
{
  "learning": "See also the refunds note.",
  "linked_entities": ["memory:sales.refunds", "help:time", "orders"]
}
```

### Split a long note into sections

Headings split a memory into sections. Search ranks the memory by its best section and names it in the hit's
`section`. `inspect` reads one section by its reference.

```json
{
  "id": "kb.orders",
  "learning": "# Orders notes\n\n## Refunds\n\nRefunded orders keep status refunded.\n\n## Tax\n\norder_total includes tax.",
  "linked_entities": ["orders"]
}
```

`memory:kb.orders#tax` is the section under "Tax". A section's name is its heading in lower case, with `-` for
spaces.

### Forget a memory

`forget_memory` deletes a memory by its id. Links to it from other memories go too.

```json
{"id": "sales.refunds"}
```

### From the CLI

Each command prints the memory's id and the full names it stored.

```bash
slayer memory save --learning "order_total includes tax." --entities orders.order_total
slayer memory save --learning "Completed revenue" --query @completed_revenue.json
slayer memory save --id sales.refunds --learning "..." --description "..." --entities orders.status
slayer memory forget sales.refunds
```

## Reference

### Where to save and read memories

| Interface | Save | Delete | Read |
|-----------|------|--------|------|
| MCP | `save_memory` | `forget_memory` | `search`, `inspect` |
| REST | `POST /memories` | `DELETE /memories/{id}` | `POST /search`, `POST /inspect` |
| CLI | `slayer memory save` | `slayer memory forget <id>` | `slayer search`, `slayer inspect` |
| [Python client](../reference/python-client.md) | `save_memory` | `forget_memory` | `search`, `inspect` |

### `save_memory`

| Argument | CLI flag | What it does |
|----------|----------|--------------|
| `learning` | `--learning` | Required. The note. |
| `linked_entities` | `--entities` or `--query` | A list of names, or a query. A query is saved with the note. Required unless the note links a name. |
| `id` | `--id` | A name for the memory. Default: the next number. An existing id is replaced. |
| `description` | `--description` | A preview of at most 500 characters. Default: the note's first paragraph. |

On the CLI, `--entities` takes a comma-separated list, and `--query` takes JSON or `@file.json`.

It returns the `memory_id`, the `resolved_entities` it stored, the `rewritten_links` it changed to full names, and any
`warnings`.

### `forget_memory`

| Argument | What it does |
|----------|--------------|
| `id` | The memory to delete. |

It returns the `deleted_id`.

### Ids

An id is any non-empty text without `:`, `/`, `?`, `#` or spaces. A number such as `42` and a name such as
`kb.policy.42` work the same way. Saving with the id `42` replaces memory `42`.

<a id="the-canonical-entity-form"></a>

### Full names

SLayer stores each linked name in its full form, starting with the datasource.

| Form | Example |
|------|---------|
| `<datasource>` | `jaffle_shop` |
| `<datasource>.<dataset>` | `jaffle_shop.orders` |
| `<datasource>.<dataset>.<field or metric>` | `jaffle_shop.orders.order_total` |

You can write names the short way. SLayer turns them into the full form when it saves:

| You write | Stored as |
|-----------|-----------|
| `orders.order_total` | `jaffle_shop.orders.order_total` |
| `status` | `jaffle_shop.orders.status`, if only one dataset has a `status` |
| `sum(orders.order_total)` | `jaffle_shop.orders.order_total` |
| `count(orders.*)` | `jaffle_shop.orders` |
| `orders.stores.name` | `jaffle_shop.stores.name` |
| `orders.total_revenue` | `jaffle_shop.orders.total_revenue`. A saved metric is not split into its fields. |

In a list, a name SLayer cannot find, or that matches more than one field, is an error. In a query, it is a warning.

## Worth knowing

- **Deleting a datasource, dataset, metric or memory removes the links to it** from every memory's list. A link in the
  note's text stays, and `inspect` on the memory flags it as dangling.
- **`inspect` lists the memories about an entity in a Learnings section.** By default each shows as one line. With
  `compact` off, each shows in full, or only the sections that link the entity, with its query. A memory with a query shows only where its text links.
- **A replaced memory keeps its first creation time.**
- **SLayer's own help is not a memory.** Topics such as `help:intro` are read with `inspect`, with entity type `help`.
  See [Help topics](../reference/mcp.md#help-topics).
- **In a YAML store, each memory is a Markdown file** in the `memories/` folder. You can read what your agent saved.

## See also

- [Search](search.md): how `search` ranks memories, fields and datasets.
- [MCP reference](../reference/mcp.md): every tool's arguments.
- [Datasets](datasets.md): descriptions on datasets and fields. Memories add what they leave out.
