"""Search over ``ai_context``: labelled lines, a boosted synonym field, relationship lines on their dataset.

Spec: ``search/agent-context`` › Search indexes each part of ai_context, synonyms with their own weight; › Compact views
show instructions beside each description (search hits); › A model's instructions reach the agent once per response.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.inspect.service import InspectService
from slayer.search.retrievers.tantivy import TantivyRetriever
from slayer.search.service import SearchHit, SearchService
from slayer.storage.base import StorageBackend
from tests._dev2243_fixtures import (
    DS,
    dataset,
    document_engine,
    document_text,
    field,
    make_storage,
    metric,
    place_document,
    relationship,
)
from tests._dev2698_fixtures import BACKENDS, TABLES, labelled

NOTE = field("note", description="free text, sometimes mentions turnover")
QUESTION = "turnover"


def _orders_doc(*, amount_context: Any = None, orders_context: Any = None, link_context: Any = None,
                root_context: Any = None, revenue_context: Any = None, arpu_context: Any = None) -> str:
    def given(value: Any) -> dict[str, Any]:
        return {} if value is None else {"ai_context": value}

    return document_text(
        **given(root_context),
        datasets=[
            dataset("orders", primary_key=["order_id"], **given(orders_context), fields=[
                field("order_id"), field("customer_id"), field("amount", datatype="Float", **given(amount_context)),
                field("status"), NOTE], metrics=[metric("revenue", "SUM(amount)", **given(revenue_context))]),
            dataset("customers", primary_key=["customer_id"], fields=[field("customer_id"), field("region")]),
        ],
        relationships=[{**relationship("orders_to_customers", src="orders", to="customers",
                                       from_columns=["customer_id"], to_columns=["customer_id"]), **given(link_context)}],
        metrics=[metric("arpu", "AGG(orders.revenue) / COUNT(DISTINCT customers.customer_id)", **given(arpu_context))],
    )


async def _search(storage: StorageBackend, question: str, *, tantivy_only: bool = False, compact: bool = True,
                  max_results: int = 50) -> list[SearchHit]:
    service = SearchService(storage=storage, retrievers=[TantivyRetriever()] if tantivy_only else None)
    return (await service.search(question=question, max_results=max_results, compact=compact)).results


def _rank(hits: list[SearchHit], entity: str) -> int:
    ids = [h.id for h in hits]
    return ids.index(entity) if entity in ids else len(ids) + 1_000


def _hit(hits: list[SearchHit], entity: str) -> SearchHit:
    [found] = [h for h in hits if h.id == entity]
    return found


# --------------------------------------------------------------------------- #
# Synonym weight
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("tantivy_only", [False, True], ids=["fused", "lexical"])
@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_synonym_outranks_a_mention(backend: str, tantivy_only: bool) -> None:
    """Spec scenario: A synonym outranks a mention."""
    doc = _orders_doc(amount_context={"synonyms": [QUESTION]})
    async with document_engine(backend=backend, documents=(doc,), tables=TABLES) as engine:
        hits = await _search(engine.storage, QUESTION, tantivy_only=tantivy_only)
    assert _rank(hits, f"{DS}.orders.amount") < _rank(hits, f"{DS}.orders.note"), [h.id for h in hits]


@pytest.mark.parametrize("tantivy_only", [False, True], ids=["fused", "lexical"])
async def test_a_synonym_weighs_only_on_its_own_entity(tantivy_only: bool) -> None:
    """Spec scenario: A synonym weighs only on its own entity."""
    ranks: dict[bool, list[SearchHit]] = {}
    for with_synonym in (False, True):
        doc = _orders_doc(amount_context={"synonyms": [QUESTION]} if with_synonym else None)
        async with document_engine(documents=(doc,), tables=TABLES) as engine:
            ranks[with_synonym] = await _search(engine.storage, QUESTION, tantivy_only=tantivy_only)
    others = [f"{DS}.orders", *(f"{DS}.orders.{n}" for n in ("order_id", "customer_id", "status", "note")),
              f"{DS}.orders.revenue"]
    for entity in others:
        assert _rank(ranks[True], entity) >= _rank(ranks[False], entity), entity


async def test_a_string_ai_context_carries_no_synonym_weight() -> None:
    doc = _orders_doc(amount_context=f"mentions {QUESTION}", orders_context={"synonyms": [QUESTION]})
    async with document_engine(documents=(doc,), tables=TABLES) as engine:
        hits = await _search(engine.storage, QUESTION, tantivy_only=True)
    assert _rank(hits, f"{DS}.orders") < _rank(hits, f"{DS}.orders.amount"), [h.id for h in hits]


async def test_a_string_field_context_ranks_below_a_synonym() -> None:
    doc = document_text(datasets=[dataset("orders", primary_key=["order_id"], fields=[
        field("order_id"), field("amount", datatype="Float", ai_context={"synonyms": [QUESTION]}),
        field("status", ai_context=QUESTION)])])
    async with document_engine(documents=(doc,), tables=TABLES) as engine:
        hits = await _search(engine.storage, QUESTION, tantivy_only=True)
    assert _rank(hits, f"{DS}.orders.amount") < _rank(hits, f"{DS}.orders.status"), [h.id for h in hits]


# --------------------------------------------------------------------------- #
# Labelled lines
# --------------------------------------------------------------------------- #
async def test_instructions_and_examples_are_found() -> None:
    """Spec scenario: Instructions and examples are found."""
    doc = _orders_doc(orders_context={"instructions": "exclude test accounts",
                                      "examples": ["Show total sales last month"]})
    async with document_engine(documents=(doc,), tables=TABLES) as engine:
        by_instruction = await _search(engine.storage, "test accounts", compact=False)
        by_example = await _search(engine.storage, "total sales last month", compact=False)
    for hits in (by_instruction, by_example):
        assert f"{DS}.orders" in {h.id for h in hits}
    text = _hit(by_instruction, f"{DS}.orders").text
    assert labelled(text, "Instructions", "exclude test accounts")
    assert labelled(text, "Examples", "Show total sales last month")


async def test_every_entity_renders_labelled_lines() -> None:
    structured = {"instructions": "read carefully", "synonyms": ["zebra"], "examples": ["How many zebras"]}
    doc = _orders_doc(root_context=structured, orders_context=structured, amount_context=structured,
                      revenue_context=structured, arpu_context=structured)
    async with document_engine(documents=(doc,), tables=TABLES) as engine:
        hits = await _search(engine.storage, "zebra", compact=False)
    texts = {h.id: h.text for h in hits}
    [model_text] = [h.text for h in hits if h.kind == "semantic_model"]
    for entity_text in (model_text, *(texts[f"{DS}.{e}"] for e in ("orders", "orders.amount", "orders.revenue",
                                                                    "arpu"))):
        assert labelled(entity_text, "Instructions", "read carefully"), entity_text
        assert labelled(entity_text, "Synonyms", "zebra"), entity_text
        assert labelled(entity_text, "Examples", "How many zebras"), entity_text


async def test_the_string_form_is_one_ai_context_line() -> None:
    doc = _orders_doc(amount_context="zebra stripes only")
    async with document_engine(documents=(doc,), tables=TABLES) as engine:
        hits = await _search(engine.storage, "zebra", compact=False)
    text = _hit(hits, f"{DS}.orders.amount").text
    assert labelled(text, "AI context", "zebra stripes only")
    assert not labelled(text, "Synonyms", "zebra")


async def test_a_relationships_ai_context_is_found_on_its_dataset() -> None:
    """Spec scenario: A relationship's ai_context is found on its dataset."""
    doc = _orders_doc(link_context={"instructions": "use for the billing customer only"})
    async with document_engine(documents=(doc,), tables=TABLES) as engine:
        hits = await _search(engine.storage, "billing customer", compact=False)
    assert f"{DS}.orders" in {h.id for h in hits}
    assert labelled(_hit(hits, f"{DS}.orders").text, "Instructions", "use for the billing customer only")


# --------------------------------------------------------------------------- #
# Hits carry instructions
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("compact", [True, False], ids=["compact", "full"])
async def test_a_search_hit_carries_the_instructions(compact: bool) -> None:
    """Spec scenario: A compact search hit carries the instructions."""
    doc = _orders_doc(amount_context="net of refunds", root_context={"instructions": "all amounts are in cents"})
    async with document_engine(documents=(doc,), tables=TABLES) as engine:
        hits = await _search(engine.storage, "net of refunds", compact=compact)
    amount = _hit(hits, f"{DS}.orders.amount")
    assert getattr(amount, "instructions") == "net of refunds"
    assert "all amounts are in cents" not in (amount.text or "")
    assert "all amounts are in cents" not in (amount.description or "")


@pytest.mark.parametrize("entity", ["orders", "orders.amount", "orders.revenue"])
async def test_a_named_entity_hit_carries_the_instructions(entity: str) -> None:
    doc = _orders_doc(orders_context={"instructions": "read carefully"}, amount_context="read carefully",
                      revenue_context={"instructions": "read carefully"})
    async with document_engine(documents=(doc,), tables=TABLES) as engine:
        response = await SearchService(storage=engine.storage).search(entities=[f"{DS}.{entity}"])
    assert _hit(response.results, f"{DS}.{entity}").instructions == "read carefully"


@pytest.mark.filterwarnings("ignore:skipped stored semantic model")
async def test_a_non_string_document_description_is_read_as_absent(tmp_path: Path) -> None:
    doc = yaml.safe_load(_orders_doc(root_context={"instructions": "zebra rules"}))
    place_document(tmp_path, yaml.safe_dump({**doc, "description": {"en": "zebra"}}), name=doc["name"])
    storage = make_storage("yaml", tmp_path)
    hits = (await SearchService(storage=storage).search(question="zebra", max_results=50)).results
    [model] = [h for h in hits if h.kind == "semantic_model"]
    assert (model.description, model.instructions) == (None, "zebra rules")
    shown = await InspectService(storage=storage).inspect(reference=f"{DS}.{doc['name']}", entity_type="semantic_model",
                                                          descriptions_max_chars=3, format="json")
    assert json.loads(shown)["description"] is None


async def test_a_hit_without_instructions_carries_none() -> None:
    doc = _orders_doc(amount_context={"synonyms": ["turnover"]}, root_context={"instructions": "in cents"})
    async with document_engine(documents=(doc,), tables=TABLES) as engine:
        hits = await _search(engine.storage, QUESTION)
    assert getattr(_hit(hits, f"{DS}.orders.amount"), "instructions") is None
