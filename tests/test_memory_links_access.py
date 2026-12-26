"""Memory links through an access view: they hide a memory as tags do, read as dangling when hidden, and survive a save.

Spec: memories/links › Links follow the access view (Only hidden links hide the memory; A hidden link in a visible
memory; Saving after reading keeps the hidden link; A new hidden link is refused).
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from slayer.core import errors as core_errors
from slayer.core.enums import DataType
from slayer.core.errors import MemoryNotFoundError
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.help import builtin_catalog
from slayer.inspect.service import InspectService
from slayer.memories.service import MemoryService
from slayer.search.service import SearchService
from slayer.storage.access_filtered import AccessFilteredStorage
from slayer.storage.yaml_storage import YAMLStorage

HIDDEN_ONLY = "See [salary](shop.payroll.salary) PAYMARK."
MIXED = "Use [amount](shop.orders.amount) MIXMARK. Compare [salary](shop.payroll.salary)."


def _dataset(name: str, *fields: str, access_tags: list[str] | None = None) -> SlayerDataset:
    return SlayerDataset(name=name, source=name, data_source="shop", access_tags=access_tags or [],
                         fields=[DatasetField(name="id", datatype=DataType.INTEGER),
                                 *(DatasetField(name=f, datatype=DataType.FLOAT) for f in fields)],
                         primary_key=["id"])


@pytest.fixture
async def storage(tmp_path: Path) -> YAMLStorage:
    store = YAMLStorage(base_dir=str(tmp_path / "store"))
    await store.save_datasource(DatasourceConfig(name="shop", type="sqlite", database=":memory:"))
    await store.save_dataset(_dataset("orders", "amount"))
    await store.save_dataset(_dataset("payroll", "salary", "bonus", access_tags=["hr"]))
    await store.save_memory(id="pay", learning=HIDDEN_ONLY, entities=[])
    await store.save_memory(id="mix", learning=MIXED, entities=[])
    return store


@pytest.fixture
def view(storage: YAMLStorage) -> AccessFilteredStorage:
    return AccessFilteredStorage(storage, tags={"fin"}, bypass=False)


async def _inspect_json(view: AccessFilteredStorage, memory_id: str) -> dict:
    return json.loads(await InspectService(storage=view, help_catalog=builtin_catalog()).inspect(
        reference=f"memory:{memory_id}", entity_type="memory", compact=False, format="json"))


class TestHiding:
    async def test_the_bypass_view_sees_both(self, storage: YAMLStorage) -> None:
        bypass = AccessFilteredStorage(storage, tags=set(), bypass=True)
        assert {m.id for m in await bypass.list_memories()} == {"pay", "mix"}

    async def test_only_hidden_links_hide_the_memory(self, view: AccessFilteredStorage) -> None:
        assert "pay" not in {m.id for m in await view.list_memories()}
        response = await SearchService(storage=view).search(question="salary PAYMARK", max_results=50)
        assert "pay" not in [h.id for h in response.results if h.kind == "memory"]
        with pytest.raises(MemoryNotFoundError):
            await view.get_memory("pay")
        text = await InspectService(storage=view).inspect(reference="memory:pay", entity_type="memory")
        assert "PAYMARK" not in text


class TestVisibleMemory:
    async def test_a_hidden_link_in_a_visible_memory(self, view: AccessFilteredStorage) -> None:
        memory = await view.get_memory("mix")
        assert memory.learning == MIXED
        linked = {e["id"]: e for e in (await _inspect_json(view, "mix"))["linked_entities"]}
        assert linked["shop.orders.amount"]["dangling"] is False
        assert linked["shop.payroll.salary"]["dangling"] is True
        response = await SearchService(storage=view).search(entities=["shop.orders.amount"])
        hit = next(h for h in response.results if h.kind == "memory" and h.id == "mix")
        assert hit.matched_entities == ["shop.orders.amount"]

    async def test_saving_after_reading_keeps_the_hidden_link(self, storage: YAMLStorage,
                                                              view: AccessFilteredStorage) -> None:
        edited = (await view.get_memory("mix")).learning.replace("MIXMARK", "MIXMARK2")
        await MemoryService(storage=view).save_memory(learning=edited, id="mix")
        stored = await storage.get_memory("mix")
        assert stored.learning == edited
        assert "shop.payroll.salary" in stored.effective_entities

    async def test_a_new_hidden_link_is_refused(self, storage: YAMLStorage, view: AccessFilteredStorage) -> None:
        added = MIXED + " And [bonus](shop.payroll.bonus)."
        service = MemoryService(storage=view)
        with pytest.raises(core_errors.MemoryLinkError, match="shop.payroll.bonus"):
            await service.save_memory(learning=added, linked_entities=["shop.orders"], id="mix")
        assert (await storage.get_memory("mix")).learning == MIXED


async def test_a_hidden_link_is_no_entity_of_the_memory(view: AccessFilteredStorage) -> None:
    assert (await view.get_memory("mix")).effective_entities == ["shop.orders.amount"]


async def test_a_hidden_link_does_not_match_its_datasource(storage: YAMLStorage) -> None:
    await storage.save_datasource(DatasourceConfig(name="hr", type="sqlite", database=":memory:"))
    await storage.save_dataset(SlayerDataset(name="staff", source="staff", data_source="hr", access_tags=["hr"],
                                             fields=[DatasetField(name="id", datatype=DataType.INTEGER)],
                                             primary_key=["id"]))
    await storage.save_memory(id="cross", learning="Use [amount](shop.orders.amount) CROSSMARK; [staff](hr.staff).",
                              entities=[])
    service = SearchService(storage=AccessFilteredStorage(storage, tags={"fin"}, bypass=False))

    async def found(datasource: str) -> bool:
        response = await service.search(question="CROSSMARK", datasource=datasource, max_results=50)
        return "cross" in [h.id for h in response.results if h.kind == "memory"]

    assert await found("shop")
    assert not await found("hr")
