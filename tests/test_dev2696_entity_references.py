"""Entity references on inspect, search and memories spell names as query references do.

Spec: queries/identifier-case › Entity references spell names as query references do. Data:
``tests/_dev2696_fixtures.py``.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest

from slayer.live_schema.ingestion import _entity_ref_exists
from slayer.memories.models import Memory
from slayer.memories.service import MemoryService
from slayer.search.service import SearchService
from slayer.storage.access_filtered import entity_dataset
from slayer.storage.stored_datasource import raw_memory_datasource
from tests._dataset_access_fixtures import mcp_text
from tests._dev2243_fixtures import DS, STORAGES, dataset, document_text, field
from tests._dev2696_fixtures import CLASSES, DOTTED, NAMES, names_engine, quoted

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


async def test_a_memory_query_aggregating_a_dotted_name_links_it() -> None:
    async with names_engine() as eng:
        saved = await MemoryService(storage=eng.storage).save_memory(
            learning="x.y is a ratio.", linked_entities={"population": "My Orders",
                                                         "metrics": ['sum("My Orders"."x.y")']})
    assert f'{DS}."My Orders"."x.y"' in saved.resolved_entities


def test_an_entity_id_reads_a_dotted_dataset_name_as_one_segment() -> None:
    entity = f'{DS}."orders.v1".amount'
    assert entity_dataset(entity) == (DS, "orders.v1")
    assert raw_memory_datasource({"entities": [entity]}, identities=[(DS, "orders.v1"), ("other", "z")]) == DS


async def test_an_entity_id_of_a_dotted_field_still_exists() -> None:
    async with names_engine() as eng:
        assert await _entity_ref_exists(entity=f'{DS}."My Orders"."x.y"', storage=eng.storage) is True


#: ``stars`` declares a field named ``*`` reading ``amount``.
STARS = document_text(name="stars", datasets=[dataset("stars", source="my_orders", primary_key=["order_id"], fields=[
    field("order_id"), field("*", "amount", datatype="Float")])])


async def test_a_field_named_star_is_a_name_not_a_wildcard() -> None:
    async with names_engine(documents=(NAMES, STARS)) as eng:
        response = await eng.execute({"metrics": [{"metric": 'sum(stars."*")', "alias": "s"}]})
        saved = await MemoryService(storage=eng.storage).save_memory(
            learning="Star is the amount.", linked_entities={"population": "stars", "metrics": ['sum(stars."*")']})
        inspected = await mcp_text(eng.storage, "inspect", reference=f'{DS}.stars."*"', entity_type="field",
                                   compact=False)
    assert [r["s"] for r in response.data] == [650.0]
    assert f'{DS}.stars."*"' in saved.resolved_entities
    assert "not found" not in inspected.lower()


# --------------------------------------------------------------------------- #
# Readers of the references SLayer prints
# --------------------------------------------------------------------------- #
async def test_inspect_reads_a_quoted_semantic_model_and_model_metric_id() -> None:
    odd_model = document_text(name="Sales Model", datasets=[dataset("Odd", source="my_orders",
                                                                    primary_key=["order_id"], fields=[field("order_id")])])
    async with names_engine(documents=(NAMES, odd_model)) as eng:
        model = await mcp_text(eng.storage, "inspect", reference=f'{DS}."Sales Model"', entity_type="semantic_model")
        metric = await mcp_text(eng.storage, "inspect", reference=f'{DS}."Rev / Customer"', entity_type="metric")
    assert "names no semantic model" not in model
    assert "Odd" in model
    assert "Rev / Customer" in metric
    assert "not found" not in metric.lower()


async def test_recommend_reads_non_regular_names() -> None:
    async with names_engine() as eng:
        by_field = await eng.recommend_population(['customers."Full Name"'], data_source=DS)
        hinted = await eng.recommend_population(['"My Orders"."Order Total"'], data_source=DS, root_hint='"My Orders"')
        row_count = await eng.recommend_population([f"count({DS}.orders.*)"], data_source=DS)
    assert by_field.population == "customers"
    assert hinted.population == "My Orders"
    assert [p.path for p in row_count.item_paths] == ["count(orders.*)"]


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


async def test_semantic_model_inspect_spells_relationship_paths_as_references() -> None:
    async with names_engine() as eng:
        inspected = json.loads(await mcp_text(eng.storage, "inspect", reference=f"{DS}.sales",
                                              entity_type="semantic_model", format="json"))
    assert '"My Orders"."order customer" → customers' in inspected["relationships"]
