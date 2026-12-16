"""Both read-only stores refuse every write, naming their reader."""

from collections.abc import Awaitable, Callable

import pytest

from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.embeddings.models import Embedding
from slayer.graphql.snapshot import StoredSnapshot
from slayer.memories.models import Memory
from slayer.storage.read_only import ReadOnlyBackend
from slayer.storage.upgrade import _Snapshot

_DATASET = SlayerDataset(name="orders", data_source="ds", sql_table="orders")
_DATASOURCE = DatasourceConfig(name="ds", type="duckdb", database=":memory:")
_MEMORY = Memory(id="m1", learning="orders ship on Mondays", entities=["ds.orders"])
_EMBEDDING = Embedding(canonical_id="ds.orders", embedding_model_name="m", entity_kind="dataset", embedding=[0.0],
                       content_hash="h")

_WRITES: list[tuple[str, Callable[[ReadOnlyBackend], Awaitable[object]]]] = [
    ("saving a dataset", lambda s: s._save_dataset_impl(_DATASET)),
    ("deleting a dataset", lambda s: s._delete_dataset_row(data_source="ds", name="orders")),
    ("recording a field sample", lambda s: s.update_field_sampled(
        data_source="ds", dataset_name="orders", field_name="id", sampled=None, sampled_values=None,
        distinct_count=None)),
    ("saving a datasource", lambda s: s._save_datasource_impl(_DATASOURCE)),
    ("deleting a datasource", lambda s: s._delete_datasource_row("ds")),
    ("setting the datasource priority", lambda s: s._set_datasource_priority_raw(["ds"])),
    ("saving a memory", lambda s: s._save_memory_row(_MEMORY)),
    ("deleting a memory", lambda s: s._delete_memory_row("m1")),
    ("allocating a memory id", lambda s: s._next_memory_seq()),
    ("saving an embedding", lambda s: s.save_embedding(_EMBEDDING)),
    ("deleting embeddings", lambda s: s.delete_embeddings_for_canonical(canonical_id_prefix="ds.")),
]


def _stores() -> list[tuple[str, ReadOnlyBackend]]:
    return [
        ("upgrade_datasets", _Snapshot(documents={}, data_source="ds", datasource=None)),
        ("a schema build", StoredSnapshot(datasources={}, datasets={}, model_scoped={}, priority=[], ontologies=[],
                                          mappings=[], uses={})),
    ]


@pytest.mark.parametrize(("what", "write"), _WRITES, ids=[w for w, _ in _WRITES])
async def test_every_write_is_refused_naming_the_reader(
    what: str, write: Callable[[ReadOnlyBackend], Awaitable[object]],
) -> None:
    for reader, store in _stores():
        # a schema build refuses a field sample earlier, at the owner lookup it does not hold
        refusal = f"^{reader} " if what == "recording a field sample" else f"^{reader} writes nothing: {what}$"
        with pytest.raises(RuntimeError, match=refusal):
            await write(store)
