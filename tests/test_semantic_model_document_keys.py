"""Spec: models/semantic-model-documents › Datasets decompose into native datasets exposing exactly their declared
fields — a document's keys load as the dataset's keys, composite unique keys included; ``ai_context`` and foreign
non-portable extensions load as attributes."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core.models import SlayerDataset
from slayer.search.service import SearchService
from slayer.storage.base import StorageBackend
from tests._dataset_access_fixtures import mcp_text
from tests._dev1737_fixtures import TableSpec
from tests._dev2243_fixtures import (
    DS, STORAGES, dataset, document_engine, document_text, field, make_storage, metric, relationship, store_document,
)

SNOWFLAKE = {"vendor_name": "SNOWFLAKE", "data": {"unit": "usd"}}
DBT = {"vendor_name": "DBT", "data": {"tests": ["relationships"]}}
CONTEXT = {"instructions": "Gross order value.", "synonyms": ["revenue", "gross"]}


def plain(value: Any) -> Any:
    """``value`` as JSON-shaped data, a model or a list of models included."""
    if isinstance(value, list):
        return [plain(v) for v in value]
    return value.model_dump(mode="json", exclude_none=True) if hasattr(value, "model_dump") else value


async def must_get(storage: StorageBackend, name: str) -> SlayerDataset:
    found = await storage.get_dataset(name, data_source=DS)
    assert found is not None, name
    return found


async def text_of(storage: StorageBackend, name: str = "sales") -> str:
    text = await storage.get_semantic_model_text(name, data_source=DS)
    assert text is not None
    return text


def keys_of(dataset_: SlayerDataset) -> tuple[list[str], list[list[str]]]:
    return list(dataset_.primary_key), [list(k) for k in dataset_.unique_keys]


CUSTOMERS = document_text(datasets=[dataset(
    "customers", primary_key=["customer_id"], unique_keys=[["region", "manager_id"]],
    fields=[field("customer_id"), field("region"), field("manager_id")])])


# --------------------------------------------------------------------------- #
# Keys
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_a_composite_unique_key_loads_as_a_dataset_key(tmp_path: Path, kind: str) -> None:
    storage = make_storage(kind, tmp_path)
    await store_document(storage, CUSTOMERS)
    customers = await must_get(storage, "customers")
    assert keys_of(customers) == (["customer_id"], [["region", "manager_id"]])


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_one_field_unique_key_loads_as_a_dataset_key(tmp_path: Path, kind: str) -> None:
    storage = make_storage(kind, tmp_path)
    await store_document(storage, document_text(datasets=[dataset(
        "customers", unique_keys=[["customer_id"]], fields=[field("customer_id"), field("region")])]))
    assert keys_of(await must_get(storage, "customers")) == ([], [["customer_id"]])


@pytest.mark.parametrize("kind", STORAGES)
async def test_document_keys_round_trip_through_the_dataset(tmp_path: Path, kind: str) -> None:
    """Keys assigned at load survive a save of the loaded dataset and of one rebuilt from its dump."""
    storage = make_storage(kind, tmp_path)
    await store_document(storage, CUSTOMERS)
    customers = await must_get(storage, "customers")
    await storage.save_dataset(customers)
    assert await text_of(storage) == CUSTOMERS
    rebuilt = SlayerDataset.model_validate(customers.model_dump(mode="json"))
    assert keys_of(rebuilt) == (["customer_id"], [["region", "manager_id"]])
    await storage.save_dataset(rebuilt.model_copy(update={"description": "One row per customer."}))
    [stored] = yaml.safe_load(await text_of(storage))["datasets"]
    assert (stored["primary_key"], stored["unique_keys"]) == (["customer_id"], [["region", "manager_id"]])
    assert keys_of(await must_get(storage, "customers")) == (["customer_id"], [["region", "manager_id"]])


LINES = TableSpec(name="lines", columns=[("order_id", "INT"), ("line_number", "INT"), ("sku", "TEXT")],
                  rows=[(1, 1, "A"), (1, 2, "B"), (2, 1, "A")])


async def test_a_composite_primary_key_marks_every_member() -> None:
    """Spec scenario: A composite primary key marks every member."""
    text = document_text(datasets=[dataset("lines", primary_key=["order_id", "line_number"], fields=[
        field("order_id", datatype="Integer"), field("line_number", datatype="Integer"), field("sku")])])
    async with document_engine(documents=(text,), tables=[LINES]) as engine:
        lines = await must_get(engine.storage, "lines")
        assert list(lines.primary_key) == ["order_id", "line_number"]
        assert list(lines.unique_keys) == []
        resp = await engine.execute({"population": "lines", "metrics": [
            {"metric": "sum(lines.order_id)", "alias": "o"}, {"metric": "sum(lines.line_number)", "alias": "n"}]})
        assert [(float(r["o"]), float(r["n"])) for r in resp.data] == [(4.0, 4.0)]


# --------------------------------------------------------------------------- #
# ai_context and foreign extensions
# --------------------------------------------------------------------------- #
AI_AMOUNT = document_text(datasets=[dataset("orders", primary_key=["order_id"], fields=[
    field("order_id"),
    field("amount", datatype="Float", ai_context=CONTEXT, nonportable_extensions=[SNOWFLAKE]),
])])


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_fields_ai_context_reaches_inspect_and_search(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A field's ai_context reaches inspect and search."""
    storage = make_storage(kind, tmp_path)
    await store_document(storage, AI_AMOUNT)
    shown = await mcp_text(storage, "inspect", reference="orders.amount", entity_type="field", compact=False)
    assert "revenue" in shown
    assert "gross" in shown
    hits = await SearchService(storage=storage).search(question="gross", max_results=20)
    assert f"{DS}.orders.amount" in {h.id for h in hits.results}
    orders = await must_get(storage, "orders")
    amount = orders.get_field("amount")
    assert amount is not None
    assert plain(amount.nonportable_extensions) == [SNOWFLAKE]
    assert plain(amount.ai_context) == CONTEXT
    assert not {"osi_ai_context", "osi_nonportable_extensions"} & set(amount.meta or {})
    await storage.save_dataset(orders)
    assert await text_of(storage) == AI_AMOUNT


EVERY_LEVEL = document_text(
    datasets=[
        dataset("orders", primary_key=["order_id"], ai_context="One row per order.", nonportable_extensions=[SNOWFLAKE],
                fields=[field("order_id"), field("customer_id"), field("amount", datatype="Float")],
                metrics=[metric("total", "SUM(amount)", ai_context={"synonyms": ["turnover"]},
                                nonportable_extensions=[DBT])]),
        dataset("customers", primary_key=["customer_id"], fields=[field("customer_id")]),
    ],
    relationships=[{**relationship("orders_to_customers", src="orders", to="customers", from_columns=["customer_id"],
                                   to_columns=["customer_id"]), "ai_context": "Each order's buyer.",
                    "nonportable_extensions": [DBT]}],
)


def _dataset_entity(orders: SlayerDataset) -> Any:
    return orders


def _metric_entity(orders: SlayerDataset) -> Any:
    [total] = orders.metrics
    return total


def _relationship_entity(orders: SlayerDataset) -> Any:
    [link] = orders.relationships
    return link


@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize(("entity", "context", "extensions"), [
    (_dataset_entity, "One row per order.", [SNOWFLAKE]),
    (_metric_entity, {"synonyms": ["turnover"]}, [DBT]),
    (_relationship_entity, "Each order's buyer.", [DBT]),
], ids=["dataset", "metric", "relationship"])
async def test_ai_context_and_foreign_extensions_load_as_attributes(
        tmp_path: Path, kind: str, entity: Any, context: Any, extensions: list[dict[str, Any]]) -> None:
    storage = make_storage(kind, tmp_path)
    await store_document(storage, EVERY_LEVEL)
    loaded = entity(await must_get(storage, "orders"))
    assert plain(loaded.ai_context) == context
    assert plain(loaded.nonportable_extensions) == extensions
    assert not {"osi_ai_context", "osi_nonportable_extensions"} & set(loaded.meta or {})


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_slayer_entry_is_not_a_nonportable_extension_attribute(tmp_path: Path, kind: str) -> None:
    storage = make_storage(kind, tmp_path)
    await store_document(storage, EVERY_LEVEL)
    orders = await must_get(storage, "orders")
    await storage.save_dataset(orders.model_copy(update={"filters": ["amount > 0"]}))
    [stored] = [d for d in yaml.safe_load(await text_of(storage))["datasets"] if d["name"] == "orders"]
    assert {e["vendor_name"] for e in stored["nonportable_extensions"]} == {"SLAYER", "SNOWFLAKE"}
    reloaded = await must_get(storage, "orders")
    assert reloaded.filters == ["amount > 0"]
    assert plain(reloaded.nonportable_extensions) == [SNOWFLAKE]
