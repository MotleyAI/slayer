# Storage in Python

!!! info "Build with Python"
    This page is for Python apps that embed SLayer. A server you start with the `slayer` command does not need it.

A Python app that embeds SLayer opens its [store](storage.md) in code. The store holds your datasets, datasources and
memories.

Your app can use a store as it is, keep it in a system of your own, or show each caller only part of it.

## Open a store in code

`resolve_storage` takes the same path forms as `--storage`. Pass the store to the MCP server, the REST server or the
client.

```python
from slayer.storage.base import resolve_storage
from slayer.mcp.server import create_mcp_server
from slayer.api.server import create_app
from slayer.client.slayer_client import SlayerClient

storage = resolve_storage("./slayer_data")          # or "slayer.db"

mcp = create_mcp_server(storage=storage)
app = create_app(storage=storage)
client = SlayerClient(storage=storage)
```

You can also build a backend directly: `YAMLStorage(base_dir="./slayer_data")` from `slayer.storage.yaml_storage`,
or `SQLiteStorage(db_path="slayer.db")` from `slayer.storage.sqlite_storage`. Both take `read_only=True`.

## Custom backends

To keep the store somewhere else, subclass `StorageBackend` from `slayer.storage.base`. Register it for a URI scheme,
and `--storage` accepts that scheme everywhere.

```python
from slayer.storage.base import register_storage
from my_package import RedisStorage

register_storage("redis", lambda path: RedisStorage(url=f"redis://{path}"))
# slayer mcp --storage redis://localhost:6379/0
```

The base class runs the shared checks. Your backend implements only the hooks below. All of them are `async`.

| Group | Hooks |
|-------|-------|
| Datasets | `_save_dataset_impl`, `_list_all_dataset_identities`, `get_dataset`, `_delete_dataset_row`, `update_field_sampled`. Datasets are keyed by datasource and name. |
| Datasources | `_save_datasource_impl`, `get_datasource`, `list_datasources`, `_delete_datasource_row`, `get_datasource_priority`, `_set_datasource_priority_raw`. |
| Memories | `_save_memory_row`, `_get_memory_row`, `_list_memories_rows`, `_delete_memory_row`, `_next_memory_seq`. `_list_memories_rows` returns `(memories, failed_rows)`. |
| Embeddings | `save_embedding`, `get_embedding`, `list_embeddings`, `delete_embeddings_for_canonical`. |
| Semantic models, optional | `_save_semantic_model_text_impl`, `_get_semantic_model_text_impl`, `_list_semantic_model_identities`, `_delete_semantic_model_row`, `_patch_semantic_model_text`. |
| Ontologies, optional | `_save_ontology_text_impl`, `_get_ontology_text_impl`, `_list_ontology_names`, `_delete_ontology_row`, and the same four for mappings: `_save_ontology_mapping_text_impl`, `_get_ontology_mapping_text_impl`, `_list_ontology_mapping_identities`, `_delete_ontology_mapping_row`. |
| Upgrades, optional | `_write_raw_dataset_dict`, `_write_raw_memory_dict`, `_write_raw_datasource_dict`, used by `slayer storage upgrade`. Override `_write_raw_if_unchanged` to compare and write in one transaction. |
| Caching, optional | `graph_fingerprint`: a string that changes whenever stored content changes. SLayer reuses what it read until the string changes. The default `None` rereads every time. |
| Shared cache, optional | `cache_identity`: a value that names the store. Instances that return the same value share what SLayer read. By default each instance has its own. |

- **Without the semantic-model hooks**, datasets stay standalone, outside any model. Datasets, datasources and memories
  still work. Any semantic-model operation fails with an error naming your backend.
- **Without the ontology hooks**, the store lists no ontologies, and any ontology operation fails the same way.
- **If names are case-insensitive in your store**, as file names are, set `_ids_collide_as_filenames = True`. Then call
  `await self.check_datasource_id_collision(datasource.name)` at the top of `_save_datasource_impl`.
- **`get_datasource`** returns the datasource as stored, its `${NAME}` references unresolved. A datasource whose
  references were resolved, such as a client's `client.datasource`, is refused by `save_datasource`.
- **`save_datasets`** saves many datasets and returns the ones that failed. By default it saves them one by one.

## Access-filtered storage

`AccessFilteredStorage` from `slayer.storage.access_filtered` shows a store as one caller sees it, such as one agent
or one team. Wrap the store once per caller, with the caller's tags.

```python
from slayer.storage.access_filtered import AccessFilteredStorage

finance_view = AccessFilteredStorage(storage, tags={"fin"}, bypass=False)
```

A dataset with [`access_tags`](../concepts/datasets.md#fields-at-a-glance) is visible only to callers that hold at
least one of them. A dataset with no tags is visible to everyone. `bypass=True` sees and writes everything.

For a caller who cannot see a dataset:

- The dataset reads as deleted, and so does every dataset that reads it.
- Relationships to it are dropped, and so are memories linked only to hidden datasets.
- Model-scoped metrics that read it, directly or through other metrics, are unknown.
- The caller's writes still keep the hidden parts of the stored documents.

Saving a dataset that reads a tagged dataset, without covering its tags, gives a `narrowed_access` warning.
`validate_datasets` reports each such dataset as a `narrowed_access` finding.

## See also

- [Storage](storage.md): what a store holds, and the YAML and SQLite stores.
- [Python client](../reference/python-client.md): the client and the query engine that read a store.
- [Row-level security](../concepts/row-level-security.md): limit the rows a caller sees, not the datasets.
