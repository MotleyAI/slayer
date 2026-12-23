# Storage

Storage is where SLayer keeps what you define: datasources, datasets, semantic models, ontologies and memories. By
default it is a folder of YAML files. It can also be one SQLite file.

Your agent works from the store. Through MCP it reads the datasets, their descriptions and the memories to find what
to query, and it saves new memories back. You choose the store with `--storage` or the `SLAYER_STORAGE` environment
variable, and every interface pointed at it sees the same definitions.

!!! example "What it looks like"

    ```bash
    slayer mcp --storage ./slayer_data       # a folder of YAML files
    slayer serve --storage slayer.db         # one SQLite file

    export SLAYER_STORAGE=./slayer_data      # the store for every command after this
    slayer mcp
    ```

    Without either setting, SLayer uses a folder in your user data directory, so `slayer mcp` works with no flags.
    SLayer creates the store the first time you use it.

## What a store holds

- **Datasources**: how to connect to each database.
- **Datasets and semantic models**: what your agent can query. Every dataset belongs to a [semantic
  model](../concepts/semantic-models.md).
- **Ontologies and mappings**: shared business terms. See [Ontologies](../concepts/ontologies.md).
- **Memories**: notes your agent saves. See [Memories](../concepts/memories.md). The built-in help topics ship with
  SLayer and are not stored.
- **Search index**: embeddings for the agent's [semantic search](../concepts/search.md). SLayer builds it for you.
- **Datasource priority**: which datasource wins when two hold a dataset with the same name.

## YAML or SQLite

Use a YAML folder when you want to review changes in git or edit them by hand. Use a SQLite file when you want one
file and no folder to manage. Both hold the same things.

### YAML storage (default)

<a id="yamlstorage-default"></a>Each datasource gets a folder of [Ossie](../concepts/semantic-models.md#the-stored-format)
documents. Here is a store with one datasource, `jaffle_shop`:

```
slayer_data/
  datasources/
    jaffle_shop.yaml                         # the connection
  semantic_models/
    jaffle_shop/
      jaffle_shop.semantic_model.yaml        # the datasource's model, listing its datasets
      orders.dataset.yaml                    # one file per dataset
      customers.dataset.yaml
      sales.semantic_model.yaml              # a model you created
  ontologies/
    retail.yaml
  ontology_mappings/
    jaffle_shop/
      retail.yaml
  memories/
    1.md                                     # one file per memory
    2.md
  priority.yaml                              # datasource priority, if set
  embeddings.db                              # the search index
```

You can edit the files by hand. SLayer reads the change on the next query, with no restart. `embeddings.db` is rebuilt by
`slayer ingest`, so you do not need to commit it.

A semantic model is stored **split** or **flat**. Split gives each dataset its own file, as above. Flat keeps every
dataset inside the model file.

- A model that SLayer creates is split.
- A model saved from text you write keeps the layout of that text.
- To switch, pass `layout: flat` or `layout: split` when you create or edit the model. On the CLI, use
  `slayer semantic-models create --layout` or `edit --layout`.

### SQLite storage

Everything lives in one file, in these tables:

| Table | What it holds |
|-------|---------------|
| `documents` | Semantic-model and dataset documents, as written. |
| `datasources` | Datasource connections. |
| `ontologies`, `ontology_mappings` | Ontology and mapping documents. |
| `memories`, `memory_entities` | Memories, and the names each one is linked to. |
| `embeddings` | The search index. |
| `settings` | The datasource priority list. |
| `models`, `semantic_models` | Datasets stored by SLayer 2.0, read until you [upgrade the store](#upgrading-stored-documents). |

## Default location

Without `--storage` or `SLAYER_STORAGE`, SLayer uses a YAML folder here:

| Platform | Folder |
|----------|--------|
| Linux | `~/.local/share/slayer`, or `$XDG_DATA_HOME/slayer` when that is set |
| macOS | `~/Library/Application Support/slayer` |
| Windows | `%LOCALAPPDATA%\slayer` |

## Read-only storage

A read-only server lets your agent query without changing your definitions. The agent can still query, search and
inspect. It cannot save datasets, memories or anything else.

```bash
slayer mcp --read-only-storage --storage ./slayer_data
SLAYER_READ_ONLY_STORAGE=1 slayer serve --storage ./slayer_data
```

The flag locks the store, not your databases. SLayer always reads databases read-only.

- **Write tools are hidden.** MCP lists only its read-only tools, so the agent never sees the others. REST has no
  write routes, and its OpenAPI schema shows none.
- **Nothing is written to the store**, not even an upgrade of its files.
- **It refuses to start** with `--demo` or `--ingest-on-startup`, on a store that does not exist, and on a store that
  needs `slayer storage upgrade` first.
- **Sample values** missing from the store are computed in memory and never saved. Run
  `slayer datasources refresh-samples` on the writable store first to avoid this.
- `slayer pg-serve` and `slayer flight-serve` do not take the flag. They already refuse statements that write.

## Upgrading stored documents

SLayer reads stores written by older releases. It upgrades each document in memory and warns with
`stored_upgrade_needed`. The file stays as it is, so the older release can still read it.

To rewrite every document in the current format, run:

```bash
slayer storage upgrade --storage ./slayer_data --dry-run   # show what would change
slayer storage upgrade --storage ./slayer_data
```

Saving a document also rewrites it. Opening an older store may move its files into the current folder layout. What
the files say does not change. For stores written by SLayer 2.0, see
[Upgrading to the Ossie stored format](../upgrading/stored-format.md).

## Reference

### Choosing a store

| Setting | What it does |
|---------|--------------|
| `--storage <path>` | The store for this command. Every command that reads or writes the store takes it. |
| `SLAYER_STORAGE` | The store when `--storage` is not given. |
| `--read-only-storage` | On `slayer mcp` and `slayer serve`: serve the store without writing to it. |
| `SLAYER_READ_ONLY_STORAGE` | `1`, `true` or `yes` does the same as `--read-only-storage`. |

### Path forms

| `--storage` value | Store |
|-------------------|-------|
| `./slayer_data` | A YAML folder. |
| `slayer.db`, `slayer.sqlite`, `slayer.sqlite3` | A SQLite file, chosen by the extension. |
| `yaml://./slayer_data` | A YAML folder, named outright. |
| `sqlite:///abs/path/slayer.db` | A SQLite file at an absolute path. `sqlite://slayer.db` is relative. |
| `<scheme>://...` | A [custom backend](#custom-backends) registered in Python. |

### Commands

| Command | What it does |
|---------|--------------|
| `slayer storage upgrade` | Rewrites every document that loads in an older format in the current one. Also deletes the help topics that older releases stored as memories. |
| `slayer storage upgrade --dry-run` | Prints each change without writing. |
| `slayer storage upgrade --data-source <name>` | Upgrades one datasource only. |
| `slayer storage upgrade --datasource-type <name>=<type>` | Gives the database type of a datasource the store has no connection for, such as `warehouse=duckdb`. Repeatable. |
| `slayer storage migrate-types` | For datasets from old releases: a number field becomes an integer where its database column is one. Every datasource must be reachable. Takes `--dry-run` and `--data-source`. |

The [CLI reference](../reference/cli.md) lists every command.

## Worth knowing

- **`slayer datasets`, `slayer datasources` and `slayer memory` take `--storage` before the subcommand**:
  `slayer datasets --storage ./slayer_data list`.
- **In a YAML store, names that differ only in case clash.** You cannot save both `Orders` and `orders`. A SQLite
  store keeps them apart.
- **A save never leaves a half-written file.** If it fails, the previous file stays as it was.

## Embedding SLayer in Python

<a id="custom-backends"></a><a id="access-filtered-storage"></a><a id="open-a-store-in-code"></a>A Python app can
open a store in code, keep it in its own system, or show each caller only part of it. See
[Storage in Python](storage-in-python.md).

## See also

- [Datasources](datasources.md): connect a database.
- [Storage in Python](storage-in-python.md): open a store in code, or write your own backend.
- [Semantic models](../concepts/semantic-models.md): the documents a store holds.
- [Upgrading to the Ossie stored format](../upgrading/stored-format.md): moving a SLayer 2.0 store.
- [Row-level security](../concepts/row-level-security.md): limit which rows a caller sees.
