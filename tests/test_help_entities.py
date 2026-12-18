"""``help:<topic>`` ids are entities: memories link them, search finds memories by them, and they link no model.

Spec: help/topics › Help topics are entities that references can name; › The reference spelling memory:help.<topic> is
deprecated. models/model-access › Memories follow the models they link to (Unlinked memories stay visible).
"""

from __future__ import annotations

from pathlib import Path

import pytest

from slayer.memories.service import MemoryService
from slayer.search.service import SearchService
from slayer.storage.access_filtered import AccessFilteredStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests._dataset_access_fixtures import ACCESS_PARAMS, access_store
from tests._deprecated_input_helpers import recorded
from tests._help_fixtures import host_catalog, warehouse


def _deprecated(warnings: list[str], new: str) -> bool:
    return any("deprecated" in w and new in w for w in warnings)


class TestLinks:
    async def test_a_memory_links_a_help_topic(self, tmp_path: Path) -> None:
        storage = await warehouse(tmp_path)
        saved = await MemoryService(storage).save_memory(learning="Use date_range for look-backs.",
                                                         linked_entities=["help:time"], id="kb.time")
        assert saved.warnings == []
        assert saved.resolved_entities == ["help:time"]
        assert (await storage.get_memory("kb.time")).entities == ["help:time"]

    async def test_an_unknown_topic_does_not_resolve(self, tmp_path: Path) -> None:
        storage = await warehouse(tmp_path)
        try:
            saved = await MemoryService(storage).save_memory(learning="x", linked_entities=["help:nope"],
                                                             id="kb.nope")
        except ValueError as exc:
            assert "help:nope" in str(exc)
        else:
            assert "help:nope" not in saved.resolved_entities
            assert any("help:nope" in w for w in saved.warnings)

    async def test_the_old_spelling_is_linked(self, tmp_path: Path) -> None:
        storage = await warehouse(tmp_path)
        with recorded():
            saved = await MemoryService(storage).save_memory(learning="Look-backs.",
                                                             linked_entities=["memory:help.time"], id="kb.old")
        assert (await storage.get_memory("kb.old")).entities == ["help:time"]
        assert _deprecated(saved.warnings, "help:time"), saved.warnings


class TestFoundByTopic:
    async def test_memories_linked_to_a_topic_are_found_by_it(self, tmp_path: Path) -> None:
        storage = await warehouse(tmp_path)
        await storage.save_memory(id="kb.time", learning="Use date_range for look-backs.", entities=["help:time"])
        await storage.save_memory(id="kb.other", learning="Unrelated.", entities=["warehouse.orders"])
        response = await SearchService(storage=storage).search(entities=["help:time"])
        [hit] = [h for h in response.results if h.kind == "memory"]
        assert hit.id == "kb.time"
        assert "help:time" in hit.matched_entities

    async def test_the_old_spelling_names_the_topic(self, tmp_path: Path) -> None:
        storage = await warehouse(tmp_path)
        await storage.save_memory(id="kb.time", learning="Use date_range for look-backs.", entities=["help:time"])
        with recorded():
            response = await SearchService(storage=storage).search(entities=["memory:help.time"])
        assert response.resolved_input_entities == ["help:time"]
        assert [h.id for h in response.results if h.kind == "memory"] == ["kb.time"]
        assert _deprecated(response.warnings, "help:time"), response.warnings

    async def test_a_host_topic_named_in_entities_resolves_against_the_service_catalog(self, tmp_path: Path) -> None:
        storage = await warehouse(tmp_path)
        await storage.save_memory(id="kb.host", learning="Decks.", entities=["help:motley.x"])
        response = await SearchService(storage=storage, help_catalog=host_catalog()).search(entities=["help:motley.x"])
        assert response.resolved_input_entities == ["help:motley.x"]
        assert [h.id for h in response.results if h.kind == "memory"] == ["kb.host"]


@pytest.fixture(params=ACCESS_PARAMS)
async def access(request):
    backend, dialect = request.param
    async with access_store(backend=backend, dialect=dialect) as s:
        await s.storage.save_memory(id="helplinked", learning="See the time topic.", entities=["help:time"])
        yield s


class TestModelAccess:
    @pytest.mark.parametrize("tags", [(), ("fin",)], ids=["untagged", "fin"])
    async def test_a_memory_linked_only_to_help_stays_visible(self, access, tags: tuple[str, ...]) -> None:
        view = AccessFilteredStorage(access.storage, tags=set(tags), bypass=False)
        memories = {m.id: m for m in await view.list_memories()}
        assert "helplinked" in memories
        assert memories["helplinked"].entities == ["help:time"]


async def test_a_help_link_does_not_name_a_model(tmp_path: Path) -> None:
    storage = YAMLStorage(base_dir=str(tmp_path))
    await storage.save_memory(id="kb.time", learning="x", entities=["help:time"])
    view = AccessFilteredStorage(storage, tags={"fin"}, bypass=False)
    assert (await view.get_memory("kb.time")).entities == ["help:time"]
