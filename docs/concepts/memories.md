# Memories

A memory is a note about your data, such as "order_total includes tax". It is linked to the datasets, fields or
metrics it is about. SLayer keeps it, so the next session finds it.

Your agent saves a memory with the MCP `save_memory` tool when it learns something the datasets do not say. In later
sessions, [`search`](search.md) returns the memories linked to the fields the agent is about to use, and `inspect` on
a dataset lists them. You can save, read and delete memories too, from the CLI or the REST API.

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
  M 1 (score=0.0164)
    order_total includes tax. Subtract tax_paid for net revenue.
  [field] jaffle_shop.orders.order_total (score=0.0164)
    Final order amount including tax, in dollars.
```

## The parts of a memory

- **Learning**: the note itself, in plain text or Markdown.
- **Linked entities**: the datasets, fields and metrics the note is about. Search matches on these.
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
Search returns it with its `query`.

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

### Link to another memory

`memory:<id>` links one memory to another.

```json
{
  "learning": "See also the refunds note.",
  "linked_entities": ["memory:sales.refunds", "orders"]
}
```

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
| `linked_entities` | `--entities` or `--query` | Required. A list of names, or a query. A query is saved with the note. |
| `id` | `--id` | A name for the memory. Default: the next number. An existing id is replaced. |
| `description` | `--description` | A preview of at most 500 characters. Default: the note's first paragraph. |

On the CLI, `--entities` takes a comma-separated list, and `--query` takes JSON or `@file.json`.

It returns the `memory_id`, the `resolved_entities` it stored, and any `warnings`.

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

- **Deleting a datasource, dataset, metric or memory removes the links to it** from every memory. The note itself stays.
- **A dataset's `inspect` lists its memories in a Learnings section**, but only memories without a query, and only
  with `compact` off.
- **A replaced memory keeps its first creation time.**
- **SLayer ships its own help as memories**, such as `help.intro`. Your agent reads one with `inspect`, with entity
  type `memory`.
- **In a YAML store, each memory is a Markdown file** in the `memories/` folder. You can read what your agent saved.

## See also

- [Search](search.md): how `search` ranks memories, fields and datasets.
- [MCP reference](../reference/mcp.md): every tool's arguments.
- [Datasets](datasets.md): descriptions on datasets and fields. Memories add what they leave out.
