"""Help rows an earlier version seeded into a store: hidden from every read, refused on write, deleted by the storage
upgrade."""

from __future__ import annotations

from collections.abc import Hashable

from slayer.core.deprecation import scheduled_notice
from slayer.core.models import SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.core.enums import McpFlavor
from slayer.help import HELP_PREFIX, RENAMED_TOPICS, RETIRED_TOPICS, HelpCatalog, builtin_catalog, default_catalog
from slayer.memories.models import MEMORY_CANONICAL_PREFIX, Memory
from slayer.storage.access_filtered import AccessFilteredStorage
from slayer.storage.base import StorageBackend
from slayer.storage.document_loading import Loaded

_SEEDED_PREFIX = "help."


def _seeded_topics(catalog: HelpCatalog) -> dict[str, str | None]:
    """Each memory id an earlier version seeded, for ``catalog``'s topics, both built-in sets' and the retired
    built-in ones, and the ``help:`` id of the topic it now is (``None`` for a retired topic with no successor)."""
    current = set(catalog.ids)
    retired = {f"{_SEEDED_PREFIX}{old}": f"{HELP_PREFIX}{new}" if (new := RENAMED_TOPICS.get(old, old)) in current
               else None for old in RETIRED_TOPICS}
    builtin = [t for f in McpFlavor for t in builtin_catalog(flavor=f).ids]
    return {**retired, **{f"{_SEEDED_PREFIX}{t}": catalog.read_as(f"{HELP_PREFIX}{t}")
                          for t in dict.fromkeys([*builtin, *catalog.ids])}}


def seeded_help_ids(catalog: HelpCatalog) -> frozenset[str]:
    """The memory ids an earlier version seeded for ``catalog``'s topics, and for the retired built-in ones."""
    return frozenset(_seeded_topics(catalog))


def help_links(catalog: HelpCatalog | None = None) -> dict[str, str]:
    """Each old ``memory:help.<topic>`` link to a topic ``catalog`` (the default when ``None``) still holds, and its
    ``help:`` spelling."""
    held = catalog or default_catalog()
    return {f"{MEMORY_CANONICAL_PREFIX}{i}": ref for i, ref in _seeded_topics(held).items()
            if ref is not None and held.get(ref) is not None}


async def stored_help_rows(storage: StorageBackend, *, catalog: HelpCatalog | None = None) -> list[str]:
    """The ids of the seeded help rows ``storage`` holds, sorted; read raw, so nothing is loaded or upgraded."""
    seeded = seeded_help_ids(catalog or default_catalog())
    return sorted(i for i in await storage._raw_memory_dicts() if i in seeded)


def _refusal(memory_id: str, *, topic: str | None) -> str:
    named = (f"the help topic {topic!r}" if topic is not None
             else f"the retired help topic {memory_id.removeprefix(_SEEDED_PREFIX)!r}")
    return scheduled_notice(f"memory id {memory_id!r} is reserved until 3.0: it names {named}, which is not a "
                            f"memory; choose another id.", removal="3.0")


class WithoutHelpRows(AccessFilteredStorage):
    """``backend`` with its seeded help rows read as deleted and their ids unwritable; everything else passes
    through."""

    def __init__(self, backend: StorageBackend, *, catalog: HelpCatalog) -> None:
        super().__init__(backend, tags=(), bypass=True)
        self._topics = _seeded_topics(catalog)
        self._hidden = frozenset(self._topics)

    @property
    def hidden(self) -> frozenset[str]:
        return self._hidden

    @property
    def inner(self) -> StorageBackend:
        return self._inner

    async def _get_memory_row(self, memory_id: str) -> Memory | None:
        return None if memory_id in self._hidden else await self._inner._get_memory_row(memory_id)

    async def _list_memories_rows(self, *, entities: list[str] | None) -> Loaded[Memory]:
        rows, errors = await self._inner._list_memories_rows(entities=entities)
        return [m for m in rows if m.id not in self._hidden], [e for e in errors if e.name not in self._hidden]

    def _refuse_seeded(self, memory_id: str | None) -> None:
        if memory_id in self._hidden:
            raise ValueError(_refusal(memory_id, topic=self._topics[memory_id]))

    async def save_memory(self, *, learning: str, entities: list[str], query: SlayerQuery | None = None,
                          id: str | None = None, description: str | None = None,  # noqa: A002
                          query_statement: str | None = None) -> Memory:
        self._refuse_seeded(id)
        return await super().save_memory(learning=learning, entities=entities, query=query, id=id,
                                         description=description, query_statement=query_statement)

    async def _save_memory_row(self, memory: Memory) -> None:
        self._refuse_seeded(memory.id)
        await self._inner._save_memory_row(memory)

    async def load_datasets(self, *, data_source: str | None = None, exclude: str | None = None) -> Loaded[SlayerDataset]:
        return await self._inner.load_datasets(data_source=data_source, exclude=exclude)

    async def _peers(self, *, data_source: str | None, exclude: str | None = None) -> Loaded[SlayerDataset]:
        return await self._inner._peers(data_source=data_source, exclude=exclude)

    async def _memory_ids(self) -> list[str]:
        return [i for i in await self._inner._memory_ids() if i not in self._hidden]

    async def cache_identity(self) -> Hashable:
        return (await self._inner.cache_identity(), "without-help-rows", self._hidden)


def without_help_rows(storage: StorageBackend, *, catalog: HelpCatalog | None = None) -> StorageBackend:
    """``storage`` with the seeded help rows of ``catalog`` (the default catalog when ``None``) hidden."""
    hidden = seeded_help_ids(catalog or default_catalog())
    if isinstance(storage, WithoutHelpRows):
        if storage.hidden == hidden:
            return storage
        storage = storage.inner
    return WithoutHelpRows(storage, catalog=catalog or default_catalog())
