"""A storage backend that refuses every write."""

from __future__ import annotations

from typing import Any, ClassVar, NoReturn

from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.embeddings.models import Embedding
from slayer.memories.models import Memory
from slayer.storage.base import StorageBackend


class ReadOnlyBackend(StorageBackend):
    """Refuses every write, naming ``reader``; subclasses supply the reads."""

    reader: ClassVar[str]

    def _refuse(self, what: str) -> NoReturn:
        raise RuntimeError(f"{self.reader} writes nothing: {what}")

    async def _save_dataset_impl(self, dataset: SlayerDataset) -> None:
        self._refuse("saving a dataset")

    async def _delete_dataset_row(self, *, data_source: str, name: str) -> bool:
        self._refuse("deleting a dataset")

    async def update_field_sampled(self, **_: Any) -> None:
        self._refuse("recording a field sample")

    async def _save_datasource_impl(self, datasource: DatasourceConfig) -> None:
        self._refuse("saving a datasource")

    async def _delete_datasource_row(self, name: str) -> bool:
        self._refuse("deleting a datasource")

    async def _set_datasource_priority_raw(self, priority: list[str]) -> None:
        self._refuse("setting the datasource priority")

    async def _save_memory_row(self, memory: Memory) -> None:
        self._refuse("saving a memory")

    async def _delete_memory_row(self, memory_id: str) -> bool:
        self._refuse("deleting a memory")

    async def _next_memory_seq(self) -> str:
        self._refuse("allocating a memory id")

    async def save_embedding(self, row: Embedding) -> None:
        self._refuse("saving an embedding")

    async def delete_embeddings_for_canonical(self, *, canonical_id_prefix: str) -> int:
        self._refuse("deleting embeddings")
