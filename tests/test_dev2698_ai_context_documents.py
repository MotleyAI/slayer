"""``ai_context`` as a typed attribute of datasets, fields, metrics, relationships and model-scoped metrics.

Spec: ``search/agent-context`` › ai_context is an attribute of every entity that can carry it, and
``models/semantic-model-documents`` › ai_context is an attribute, not metadata.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, SlayerDataset
from slayer.osi.exporter import export_osi
from slayer.search.service import SearchService
from tests._dev2243_fixtures import (
    DS, SALES, STORAGES, dataset, document_engine, document_text, field, make_storage, metric, relationship,
    store_document,
)
from tests._dev2698_fixtures import OPTED_OUT, ai, dimension, reply
from tests._stored_format_fixtures import (
    link, reopen, slayer_entry, store_with_datasource, stored_dataset, table_dataset,
)

STRUCTURED = {"instructions": "Gross order value.", "synonyms": ["turnover"], "examples": ["Total sales"],
              "owner": "finance"}
REVENUE = {"instructions": "Net of refunds.", "synonyms": ["takings"], "owner": "finance"}
LINK = {"instructions": "Use for the billing customer only.", "synonyms": ["buyer"], "owner": "finance"}
ARPU = {"instructions": "Per paying customer.", "synonyms": ["ARPU"], "owner": "finance"}
#: A string ``ai_context`` on ``orders``, structured ones (with an extra key) on every other level.
BOTH_FORMS = document_text(
    datasets=[
        dataset("orders", primary_key=["order_id"], ai_context="One row per order.",
                fields=[field("order_id"), field("customer_id"), field("amount", datatype="Float", ai_context=STRUCTURED),
                        field("status")],
                metrics=[metric("revenue", "SUM(amount)", ai_context=REVENUE)]),
        dataset("customers", primary_key=["customer_id"], fields=[field("customer_id"), field("region")]),
    ],
    relationships=[{**relationship("orders_to_customers", src="orders", to="customers", from_columns=["customer_id"],
                                   to_columns=["customer_id"]), "ai_context": LINK}],
    metrics=[metric("arpu", "AGG(orders.revenue) / COUNT(DISTINCT customers.customer_id)", ai_context=ARPU)],
)


def _no_stash(*entities: Any) -> None:
    for entity in entities:
        assert "osi_ai_context" not in (entity.meta or {}), entity


def _ai_contexts(doc: dict[str, Any]) -> dict[str, Any]:
    """Every ``ai_context`` of a flat Ossie document, by entity."""
    [orders] = [d for d in doc["datasets"] if d["name"] == "orders"]
    by_field = {f["name"]: f for f in orders["fields"]}
    return {
        "orders": orders.get("ai_context"), "amount": by_field["amount"].get("ai_context"),
        "revenue": next(m for m in orders["metrics"] if m["name"] == "revenue").get("ai_context"),
        "orders_to_customers": next(r for r in doc["relationships"] if r["name"] == "orders_to_customers")
        .get("ai_context"),
        "arpu": next(m for m in doc["metrics"] if m["name"] == "arpu").get("ai_context"),
    }


# --------------------------------------------------------------------------- #
# Load, save and export
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_both_forms_load_at_every_level(kind: str) -> None:
    """Spec scenario: Both forms load at every level."""
    async with document_engine(kind=kind, documents=(BOTH_FORMS,)) as engine:
        storage = engine.storage
        orders = await storage.get_dataset("orders", data_source=DS)
        assert orders is not None
        amount, revenue = orders.get_field("amount"), orders.get_metric("revenue")
        assert amount is not None
        assert revenue is not None
        [link_rel] = [r for r in orders.relationships if r.name == "orders_to_customers"]
        [arpu] = [m for m in await storage.list_model_scoped_metrics(DS) if m.name == "arpu"]
        assert (ai(orders), ai(amount), ai(revenue), ai(link_rel), ai(arpu)) == (
            "One row per order.", STRUCTURED, REVENUE, LINK, ARPU)
        _no_stash(orders, amount, revenue, link_rel)
        exported = (await export_osi(engine=engine, datasource=DS)).document
        assert _ai_contexts(exported) == _ai_contexts(yaml.safe_load(BOTH_FORMS))
        await storage.save_dataset(orders)
        assert await storage.get_semantic_model_text("sales", data_source=DS) == BOTH_FORMS


@pytest.mark.parametrize("kind", STORAGES)
async def test_ai_context_is_an_attribute_not_metadata(tmp_path: Path, kind: str) -> None:
    """Spec scenario: ai_context is an attribute, not metadata."""
    storage = make_storage(kind, tmp_path)
    await store_document(storage, BOTH_FORMS)
    orders = await storage.get_dataset("orders", data_source=DS)
    assert orders is not None
    amount, revenue = orders.get_field("amount"), orders.get_metric("revenue")
    assert amount is not None
    assert revenue is not None
    [link_rel] = orders.relationships
    assert [ai(e) for e in (orders, amount, revenue, link_rel)] == ["One row per order.", STRUCTURED, REVENUE, LINK]
    _no_stash(orders, amount, revenue, link_rel)
    await storage.save_dataset(orders)
    assert await storage.get_semantic_model_text("sales", data_source=DS) == BOTH_FORMS


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_slayer_held_model_metric_keeps_its_ai_context(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A SLAYER-held model metric keeps its ai_context."""
    storage = make_storage(kind, tmp_path)
    await store_document(storage, SALES)
    out = await reply(storage, "edit_semantic_model", name="sales", data_source=DS, metrics=[
        {"name": "margin", "expression": "revenue_per_customer * 2", "ai_context": {"synonyms": ["profit rate"]}}])
    assert "Error" not in out, out
    reopened = reopen(kind, tmp_path)
    [margin] = [m for m in await reopened.list_model_scoped_metrics(DS) if m.name == "margin"]
    assert ai(margin) == {"synonyms": ["profit rate"]}
    hits = await SearchService(storage=reopened).search(question="profit rate", max_results=20)
    assert f"{DS}.margin" in {h.id for h in hits.results}


# --------------------------------------------------------------------------- #
# Input
# --------------------------------------------------------------------------- #
async def test_a_stashed_1x_value_is_read() -> None:
    """Spec scenario: A stashed 1.x value is read."""
    async with document_engine(documents=()) as engine:
        out = await reply(engine.storage, "create_dataset", name="orders", sql_table="orders", data_source=DS,
                          fields=[{"name": "order_id", "primary_key": True},
                                  {"name": "amount", "datatype": "Float",
                                   "meta": {"osi_ai_context": {"synonyms": ["revenue"]}}}])
        assert "Error" not in out, out
        orders = await engine.storage.get_dataset("orders", data_source=DS)
    assert orders is not None
    amount = orders.get_field("amount")
    assert amount is not None
    assert ai(amount) == {"synonyms": ["revenue"]}
    _no_stash(amount)


@pytest.mark.parametrize("entity", ["dataset", "field", "metric", "relationship"])
def test_a_stashed_value_is_read_on_each_entity(entity: str) -> None:
    stash = {"osi_ai_context": {"synonyms": ["revenue"]}, "owner": "finance"}
    values: dict[str, Any] = {"name": "orders", "sql_table": "orders", "data_source": DS,
                              "fields": [{"name": "amount", "datatype": "Float"}],
                              "metrics": [{"name": "revenue", "expression": "sum(amount)"}],
                              "relationships": [{"to": "customers", "from_columns": ["amount"], "to_columns": ["id"]}]}
    holder = values if entity == "dataset" else values[{"field": "fields", "metric": "metrics",
                                                        "relationship": "relationships"}[entity]][0]
    holder["meta"] = stash
    built = SlayerDataset.model_validate(values)
    target: Any = {"dataset": built, "field": built.fields[0], "metric": built.metrics[0],
                   "relationship": built.relationships[0]}[entity]
    assert ai(target) == {"synonyms": ["revenue"]}
    assert target.meta == {"owner": "finance"}


@pytest.mark.parametrize(("cls", "values"), [
    pytest.param(DatasetField, {"name": "amount"}, id="field"),
    pytest.param(DatasetMetric, {"name": "revenue", "expression": "sum(amount)"}, id="metric"),
    pytest.param(DatasetRelationship, {"to": "customers", "from_columns": ["a"], "to_columns": ["b"],
                                       "name": "orders_to_customers"}, id="relationship"),
    pytest.param(SlayerDataset, {"name": "orders", "sql_table": "orders", "data_source": DS}, id="dataset"),
])
@pytest.mark.parametrize("bad", [{"synonyms": "revenue"}, {"examples": [1]}, 5, ["a"]], ids=repr)
def test_a_malformed_value_is_refused_on_each_entity(cls: Any, values: dict[str, Any], bad: Any) -> None:
    with pytest.raises(ValueError):
        cls.model_validate({**values, "ai_context": bad})


def test_assignment_is_validated() -> None:
    amount = DatasetField(name="amount")
    with pytest.raises(ValueError):
        amount.ai_context = {"synonyms": "revenue"}  # pyright: ignore[reportAttributeAccessIssue] — invalid on purpose


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_malformed_value_is_refused(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A malformed value is refused."""
    storage = make_storage(kind, tmp_path)
    await store_document(storage, BOTH_FORMS)
    before = await storage.get_semantic_model_text("sales", data_source=DS)
    refused = await reply(storage, "edit_dataset", dataset_name="orders", data_source=DS,
                          fields=[{"name": "amount", "ai_context": {"synonyms": "revenue"}}])
    assert "amount" in refused
    assert "ai_context" in refused
    assert await storage.get_semantic_model_text("sales", data_source=DS) == before


# --------------------------------------------------------------------------- #
# The SLAYER payload keeps its version-4 spelling
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_slayer_only_members_round_trip_their_attributes(tmp_path: Path, kind: str) -> None:
    storage = await store_with_datasource(kind, tmp_path)
    await storage.save_dataset(table_dataset("customers", fields=["code", "segment"], primary_key=["code"]))
    base = table_dataset("orders", fields=["id", "code"], primary_key=["id"])
    seg = DatasetField.model_validate({"name": "seg", "expression": "customers.segment",
                                       "ai_context": {"synonyms": ["tier"]}, "dimension": OPTED_OUT})
    running = DatasetMetric.model_validate({"name": "running", "expression": "cumsum(count(*))",
                                            "ai_context": "Running count."})
    to_customers = DatasetRelationship.model_validate({
        **link("customers", from_columns=["code"], to_columns=["code"]).model_dump(exclude_none=True),
        "ai_context": {"instructions": "The billing customer."}})
    orders = base.model_copy(update={"fields": [*base.fields, seg], "metrics": [running],
                                     "relationships": [to_customers]})
    await storage.save_dataset(orders, _validate=False)
    stored = stored_dataset(kind, tmp_path, "orders")
    assert "seg" not in [f["name"] for f in stored["fields"]]
    assert "running" not in [m["name"] for m in stored.get("metrics") or []]
    entry = slayer_entry(stored)
    assert entry is not None
    assert entry["version"] == 4
    payload = json.dumps(entry)
    assert '"osi_ai_context"' in payload
    assert '"osi_is_time"' in payload
    assert '"ai_context"' not in payload
    assert '"dimension"' not in payload
    loaded = await reopen(kind, tmp_path).get_dataset("orders", data_source=DS)
    assert loaded is not None
    reread = loaded.get_field("seg")
    assert reread is not None
    [metric_back] = loaded.metrics
    [rel_back] = loaded.relationships
    assert (ai(reread), dimension(reread)) == ({"synonyms": ["tier"]}, OPTED_OUT)
    assert ai(metric_back) == "Running count."
    assert ai(rel_back) == {"instructions": "The billing customer."}
    for entity in (reread, metric_back, rel_back):
        assert not any(k in (entity.meta or {}) for k in ("osi_ai_context", "osi_is_time")), entity
