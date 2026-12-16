"""Entity references on inspect, search and memories spell names as query references do.

Spec: queries/identifier-case › Entity references spell names as query references do. Data:
``tests/_dev2696_fixtures.py``.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from slayer.memories.models import Memory
from slayer.memories.service import MemoryService
from slayer.search.service import SearchService
from tests._dataset_access_fixtures import mcp_text
from tests._dev2243_fixtures import DS, STORAGES
from tests._dev2696_fixtures import CLASSES, DOTTED, names_engine, quoted

#: The stored Memory version every memory written before this change carries.
PRE_MEMORY_VERSION = 17
ORDER_TOTAL = f'{DS}."My Orders"."Order Total"'


async def test_a_printed_reference_reads_back() -> None:
    """Spec scenario: A printed reference reads back."""
    async with names_engine() as eng:
        hits = await SearchService(storage=eng.storage).search(question="Order Total", max_results=50)
        ids = [h.id for h in hits.results if h.kind == "field"]
        assert ORDER_TOTAL in ids, ids
        inspected = await mcp_text(eng.storage, "inspect", reference=ORDER_TOTAL, entity_type="field", compact=False)
    assert "Order Total" in inspected
    assert "not found" not in inspected.lower()


@pytest.mark.parametrize("name", [n for n, _ in CLASSES.values()])
async def test_every_name_class_inspects_by_its_printed_reference(name: str) -> None:
    async with names_engine() as eng:
        inspected = await mcp_text(eng.storage, "inspect", reference=f'{DS}."My Orders".{quoted(name)}', compact=False,
                                   entity_type="field")
    assert name in inspected
    assert "not found" not in inspected.lower()


async def test_search_spells_every_non_regular_segment_quoted() -> None:
    async with names_engine() as eng:
        metric_hits = await SearchService(storage=eng.storage).search(question="Total Revenue", max_results=50)
        field_hits = await SearchService(storage=eng.storage).search(question="Full Name", max_results=50)
    ids = [h.id for h in [*metric_hits.results, *field_hits.results] if h.kind != "memory"]
    assert f'{DS}."My Orders"."Total Revenue"' in ids
    assert f'{DS}.customers."Full Name"' in ids
    assert not [i for i in ids if i.startswith(f"{DS}.My Orders") or i.endswith(".Full Name")]


async def test_a_dotted_name_is_one_segment() -> None:
    """Spec scenario: A dotted name is one segment."""
    async with names_engine(documents=(DOTTED,)) as eng:
        inspected = await mcp_text(eng.storage, "inspect", reference=f'{DS}.orders."amount.usd"', entity_type="field",
                                   compact=False)
    assert "amount.usd" in inspected
    assert "not found" not in inspected.lower()


async def test_regular_references_are_unchanged() -> None:
    """Spec scenario: Regular references are unchanged."""
    async with names_engine(data_source="shop-1") as eng:
        saved = await MemoryService(storage=eng.storage).save_memory(
            learning="Amounts are net.", linked_entities=["sum(orders.amount)"])
        hits = await SearchService(storage=eng.storage).search(question="region", max_results=50)
    assert saved.resolved_entities == ["shop-1.orders.amount"]
    assert "shop-1.customers.region" in [h.id for h in hits.results]


async def test_a_memory_on_a_non_regular_name_links_its_printed_reference() -> None:
    async with names_engine() as eng:
        service = MemoryService(storage=eng.storage)
        by_query = await service.save_memory(learning="Totals include tax.",
                                             linked_entities=['sum("My Orders"."Order Total")'])
        by_reference = await service.save_memory(learning="x.y is a ratio.",
                                                 linked_entities=[f'{DS}."My Orders"."x.y"'])
    assert by_query.resolved_entities == [ORDER_TOTAL]
    assert by_reference.resolved_entities == [f'{DS}."My Orders"."x.y"']


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_memory_stored_with_an_unquoted_non_regular_name_still_resolves(kind: str) -> None:
    """Spec scenario: A memory stored with an unquoted non-regular name still resolves."""
    old = Memory.model_construct(version=PRE_MEMORY_VERSION, id="old-1", learning="Order totals include tax.",
                                 description=None, entities=[f"{DS}.My Orders.Order Total"], query=None,
                                 created_at=datetime.now(UTC))
    async with names_engine(kind=kind) as eng:
        await eng.storage._save_memory_row(old)  # noqa: SLF001 — writes the row as an earlier release stored it
        loaded = await eng.storage.get_memory("old-1")
        hits = await SearchService(storage=eng.storage).search(entities=[ORDER_TOTAL], max_results=50)
    assert loaded.entities == [ORDER_TOTAL]
    assert "old-1" in [h.id for h in hits.results if h.kind == "memory"]
