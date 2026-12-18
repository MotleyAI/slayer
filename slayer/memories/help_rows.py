"""Help rows an earlier version seeded into a store: hidden from every read, deleted by the storage upgrade."""

from __future__ import annotations

from collections.abc import Hashable

from slayer.core.models import SlayerDataset
from slayer.help import RETIRED_TOPICS, HelpCatalog, default_catalog
from slayer.memories.models import Memory
from slayer.storage.access_filtered import AccessFilteredStorage
from slayer.storage.base import StorageBackend
from slayer.storage.document_loading import Loaded

_SEEDED_PREFIX = "help."


def seeded_help_ids(catalog: HelpCatalog) -> frozenset[str]:
    """The memory ids an earlier version seeded for ``catalog``'s topics, and for the retired built-in ones."""
    return frozenset(f"{_SEEDED_PREFIX}{t}" for t in (*catalog.ids, *RETIRED_TOPICS))


async def stored_help_rows(storage: StorageBackend, *, catalog: HelpCatalog | None = None) -> list[str]:
    """The ids of the seeded help rows ``storage`` holds, sorted; read raw, so nothing is loaded or upgraded."""
    seeded = seeded_help_ids(catalog or default_catalog())
    return sorted(i for i in await storage._raw_memory_dicts() if i in seeded)


class WithoutHelpRows(AccessFilteredStorage):
    """``backend`` with its seeded help rows read as deleted; everything else passes through."""

    def __init__(self, backend: StorageBackend, *, catalog: HelpCatalog) -> None:
        super().__init__(backend, tags=(), bypass=True)
        self._hidden = seeded_help_ids(catalog)

    async def _get_memory_row(self, memory_id: str) -> Memory | None:
        return None if memory_id in self._hidden else await self._inner._get_memory_row(memory_id)

    async def _list_memories_rows(self, *, entities: list[str] | None) -> Loaded[Memory]:
        rows, errors = await self._inner._list_memories_rows(entities=entities)
        return [m for m in rows if m.id not in self._hidden], [e for e in errors if e.name not in self._hidden]

    async def load_datasets(self, *, data_source: str | None = None, exclude: str | None = None) -> Loaded[SlayerDataset]:
        return await self._inner.load_datasets(data_source=data_source, exclude=exclude)

    async def _peers(self, *, data_source: str | None, exclude: str | None = None) -> Loaded[SlayerDataset]:
        return await self._inner._peers(data_source=data_source, exclude=exclude)

    async def _memory_ids(self) -> list[str]:
        return [i for i in await self._inner._memory_ids() if i not in self._hidden]

    async def cache_identity(self) -> Hashable:
        return (await self._inner.cache_identity(), "without-help-rows")


def without_help_rows(storage: StorageBackend, *, catalog: HelpCatalog | None = None) -> StorageBackend:
    """``storage`` with the seeded help rows of ``catalog`` (the default catalog when ``None``) hidden."""
    if isinstance(storage, WithoutHelpRows):
        return storage
    return WithoutHelpRows(storage, catalog=catalog or default_catalog())
