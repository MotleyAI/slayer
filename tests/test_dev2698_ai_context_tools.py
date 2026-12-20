"""Setting and clearing ``ai_context`` through the dataset tools, ``edit_semantic_model``, REST, the CLI and the client.

Spec: ``search/agent-context`` › The dataset tools set and clear ai_context.
"""

from __future__ import annotations

import difflib
import os
from pathlib import Path
from typing import Any

import pytest
import yaml
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.client.slayer_client import SlayerClient
from slayer.search.service import SearchService
from slayer.storage.base import StorageBackend
from tests._cli_inprocess import run_cli_in_process
from tests._dev2243_fixtures import DS, STORAGES, document_engine, make_storage, store_document
from tests._dev2698_fixtures import OPTED_OUT, TABLES, ai, dimension, orders_doc, reply

ORDERS_CONTEXT = {"instructions": "exclude test accounts"}
AMOUNT_CONTEXT = {"synonyms": ["turnover"]}


def _doc(text: str) -> dict[str, Any]:
    return yaml.safe_load(text)


def _orders(doc: dict[str, Any]) -> dict[str, Any]:
    [found] = [d for d in doc["datasets"] if d["name"] == "orders"]
    return found


def _by_name(entries: list[dict[str, Any]], name: str) -> dict[str, Any]:
    [found] = [e for e in entries if e["name"] == name]
    return found


def _strip(node: Any, key: str = "ai_context") -> Any:
    """``node`` with every ``key`` removed."""
    if isinstance(node, dict):
        return {k: _strip(v, key) for k, v in node.items() if k != key}
    if isinstance(node, list):
        return [_strip(v, key) for v in node]
    return node


def _removed_lines(before: str, after: str) -> list[str]:
    return [ln[2:] for ln in difflib.ndiff(before.splitlines(), after.splitlines()) if ln.startswith("- ")]


async def _text(storage: StorageBackend) -> str:
    text = await storage.get_semantic_model_text("sales", data_source=DS)
    assert text is not None
    return text


async def _ok(storage: StorageBackend, tool: str, **arguments: Any) -> str:
    out = await reply(storage, tool, **arguments)
    assert "Error" not in out, out
    assert "Invalid" not in out, out
    return out


# --------------------------------------------------------------------------- #
# edit_dataset
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_editing_each_entitys_ai_context(tmp_path: Path, kind: str) -> None:
    """Spec scenario: Editing each entity's ai_context."""
    storage = make_storage(kind, tmp_path)
    await store_document(storage, orders_doc())
    before = await _text(storage)
    await _ok(storage, "edit_dataset", dataset_name="orders", data_source=DS, ai_context=ORDERS_CONTEXT,
              fields=[{"name": "amount", "ai_context": AMOUNT_CONTEXT}],
              metrics=[{"name": "revenue", "ai_context": "net of refunds"}],
              relationships=[{"name": "orders_to_customers", "to": "customers",
                              "ai_context": {"instructions": "billing customer"}}])
    after = await _text(storage)
    orders = _orders(_doc(after))
    assert orders["ai_context"] == ORDERS_CONTEXT
    assert _by_name(orders["fields"], "amount")["ai_context"] == AMOUNT_CONTEXT
    assert _by_name(orders["metrics"], "revenue")["ai_context"] == "net of refunds"
    assert _by_name(_doc(after)["relationships"], "orders_to_customers")["ai_context"] == {
        "instructions": "billing customer"}
    assert _removed_lines(before, after) == []
    assert _strip(_doc(after)) == _doc(before)
    hits = await SearchService(storage=storage).search(question="turnover", max_results=20)
    assert f"{DS}.orders.amount" in {h.id for h in hits.results}


@pytest.mark.parametrize("kind", STORAGES)
async def test_null_clears_and_omission_keeps(tmp_path: Path, kind: str) -> None:
    """Spec scenario: null clears and omission keeps."""
    storage = make_storage(kind, tmp_path)
    both = _doc(orders_doc(ai_context=ORDERS_CONTEXT))
    _by_name(_orders(both)["fields"], "amount")["ai_context"] = AMOUNT_CONTEXT
    await store_document(storage, yaml.safe_dump(both, sort_keys=False))
    found = await SearchService(storage=storage).search(question="exclude test accounts", max_results=20)
    assert f"{DS}.orders" in {h.id for h in found.results}
    await _ok(storage, "edit_dataset", dataset_name="orders", data_source=DS, ai_context=None,
              fields=[{"name": "amount", "description": "Order total"}])
    orders = _orders(_doc(await _text(storage)))
    assert "ai_context" not in orders
    assert _by_name(orders["fields"], "amount")["ai_context"] == AMOUNT_CONTEXT
    loaded = await storage.get_dataset("orders", data_source=DS)
    assert loaded is not None
    assert ai(loaded) is None
    hits = await SearchService(storage=storage).search(question="exclude test accounts", max_results=20)
    assert f"{DS}.orders" not in {h.id for h in hits.results}


async def test_an_omitted_dataset_ai_context_is_kept(tmp_path: Path) -> None:
    storage = make_storage("yaml", tmp_path)
    await store_document(storage, orders_doc(ai_context=ORDERS_CONTEXT))
    await _ok(storage, "edit_dataset", dataset_name="orders", data_source=DS, description="One row per order.")
    assert _orders(_doc(await _text(storage)))["ai_context"] == ORDERS_CONTEXT


async def test_a_null_extra_key_is_kept(tmp_path: Path) -> None:
    storage = make_storage("yaml", tmp_path)
    context = {**ORDERS_CONTEXT, "owner": None}
    await store_document(storage, orders_doc(ai_context=context))
    await _ok(storage, "edit_dataset", dataset_name="orders", data_source=DS, ai_context=context,
              fields=[{"name": "amount", "ai_context": context}])
    orders = _orders(_doc(await _text(storage)))
    assert (orders["ai_context"], _by_name(orders["fields"], "amount")["ai_context"]) == (context, context)


@pytest.mark.parametrize("kind", STORAGES)
async def test_null_clears_a_field_metric_and_relationship(tmp_path: Path, kind: str) -> None:
    storage = make_storage(kind, tmp_path)
    await store_document(storage, orders_doc())
    before = await _text(storage)
    entries = {"fields": [{"name": "amount", "ai_context": AMOUNT_CONTEXT}],
               "metrics": [{"name": "revenue", "ai_context": "net of refunds"}],
               "relationships": [{"name": "orders_to_customers", "to": "customers", "ai_context": "billing"}]}
    await _ok(storage, "edit_dataset", dataset_name="orders", data_source=DS, **entries)
    cleared = {key: [{**e, "ai_context": None} for e in values] for key, values in entries.items()}
    await _ok(storage, "edit_dataset", dataset_name="orders", data_source=DS, **cleared)
    assert await _text(storage) == before


async def test_absent_keys_keep_a_field_metric_and_relationship(tmp_path: Path) -> None:
    storage = make_storage("yaml", tmp_path)
    await store_document(storage, orders_doc())
    await _ok(storage, "edit_dataset", dataset_name="orders", data_source=DS,
              fields=[{"name": "amount", "ai_context": AMOUNT_CONTEXT}],
              metrics=[{"name": "revenue", "ai_context": "net of refunds"}],
              relationships=[{"name": "orders_to_customers", "to": "customers", "ai_context": "billing"}])
    held = await _text(storage)
    await _ok(storage, "edit_dataset", dataset_name="orders", data_source=DS,
              fields=[{"name": "amount", "description": "Order total"}],
              metrics=[{"name": "revenue", "description": "Revenue"}],
              relationships=[{"name": "orders_to_customers", "to": "customers", "description": "Buyer"}])
    after = _doc(await _text(storage))
    orders = _orders(after)
    assert _by_name(orders["fields"], "amount")["ai_context"] == AMOUNT_CONTEXT
    assert _by_name(orders["metrics"], "revenue")["ai_context"] == "net of refunds"
    assert _by_name(after["relationships"], "orders_to_customers")["ai_context"] == "billing"
    assert _strip(_strip(after, "description"), "nonportable_extensions") == _strip(
        _strip(_doc(held), "description"), "nonportable_extensions")


# --------------------------------------------------------------------------- #
# create_dataset
# --------------------------------------------------------------------------- #
async def test_create_dataset_sets_ai_context_and_dimension() -> None:
    async with document_engine(documents=()) as engine:
        await _ok(engine.storage, "create_dataset", name="orders", source="orders", data_source=DS,
                  ai_context=ORDERS_CONTEXT, primary_key=["order_id"],
                  fields=[{"name": "order_id"},
                          {"name": "amount", "datatype": "Float", "ai_context": AMOUNT_CONTEXT},
                          {"name": "status", "dimension": OPTED_OUT}],
                  metrics=[{"name": "revenue", "expression": "sum(amount)", "ai_context": "net of refunds"}])
        orders = await engine.storage.get_dataset("orders", data_source=DS)
    assert orders is not None
    amount, status, revenue = orders.get_field("amount"), orders.get_field("status"), orders.get_metric("revenue")
    assert amount is not None
    assert status is not None
    assert revenue is not None
    assert (ai(orders), ai(amount), ai(revenue), dimension(status)) == (
        ORDERS_CONTEXT, AMOUNT_CONTEXT, "net of refunds", OPTED_OUT)


async def test_a_query_backed_create_dataset_sets_ai_context() -> None:
    query = {"population": "orders", "dimensions": ["orders.status"],
             "metrics": [{"metric": "count(orders.*)", "alias": "n"}]}
    async with document_engine(documents=(orders_doc(),), tables=TABLES) as engine:
        await _ok(engine.storage, "create_dataset", name="by_status", query=query, ai_context=ORDERS_CONTEXT)
        saved = await engine.storage.get_dataset("by_status", data_source=DS)
    assert saved is not None
    assert ai(saved) == ORDERS_CONTEXT


# --------------------------------------------------------------------------- #
# edit_semantic_model
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_a_models_ai_context_is_cleared(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A model's ai_context is cleared."""
    storage = make_storage(kind, tmp_path)
    await store_document(storage, orders_doc().replace("name: sales\n", "name: sales\nai_context: Sales model.\n", 1))
    assert _doc(await _text(storage))["ai_context"] == "Sales model."
    await _ok(storage, "edit_semantic_model", name="sales", data_source=DS, description="Kept context.")
    assert _doc(await _text(storage))["ai_context"] == "Sales model."
    await _ok(storage, "edit_semantic_model", name="sales", data_source=DS, ai_context=None)
    cleared = await _text(storage)
    assert "ai_context" not in _doc(cleared)
    await _ok(storage, "edit_semantic_model", name="sales", data_source=DS, description="Sales")
    described = await _text(storage)
    assert _doc(described)["description"] == "Sales"
    assert "ai_context" not in _doc(described)
    assert {k: v for k, v in _doc(described).items() if k != "description"} == {
        k: v for k, v in _doc(cleared).items() if k != "description"}


# --------------------------------------------------------------------------- #
# REST, Python client, CLI
# --------------------------------------------------------------------------- #
REVENUE_CONTEXT = "net of refunds"
LINK_CONTEXT = {"instructions": "billing customer"}


def _body(name: str) -> dict[str, Any]:
    return {"name": name, "source": "orders", "data_source": DS, "ai_context": ORDERS_CONTEXT, "primary_key": ["order_id"],
            "fields": [{"name": "order_id"}, {"name": "customer_id"},
                       {"name": "amount", "datatype": "Float", "ai_context": AMOUNT_CONTEXT},
                       {"name": "status", "dimension": OPTED_OUT}],
            "metrics": [{"name": "revenue", "expression": "sum(amount)", "ai_context": REVENUE_CONTEXT}],
            "relationships": [{"name": "buyer", "to": "customers", "from_columns": ["customer_id"],
                               "to_columns": ["customer_id"], "ai_context": LINK_CONTEXT}]}


def _check_body(data: dict[str, Any]) -> None:
    """A dumped dataset of ``_body``: every ``ai_context`` and the ``dimension`` as given."""
    assert data["ai_context"] == ORDERS_CONTEXT
    fields = {f["name"]: f for f in data["fields"]}
    assert fields["amount"]["ai_context"] == AMOUNT_CONTEXT
    assert fields["status"]["dimension"] == OPTED_OUT
    assert [m["ai_context"] for m in data["metrics"]] == [REVENUE_CONTEXT]
    assert [r["ai_context"] for r in data["relationships"]] == [LINK_CONTEXT]
    assert "osi_ai_context" not in str(data)


async def test_the_python_client_round_trips_ai_context() -> None:
    """Spec scenario: The Python client and REST round-trip ai_context."""
    async with document_engine(documents=()) as engine:
        client = SlayerClient(storage=engine.storage)
        await client.create_dataset(_body("orders"))
        got = await client.get_dataset("orders", data_source=DS)
    assert got is not None
    amount, status, revenue = got.get_field("amount"), got.get_field("status"), got.get_metric("revenue")
    assert amount is not None
    assert status is not None
    assert revenue is not None
    [buyer] = got.relationships
    assert (ai(got), ai(amount), dimension(status), ai(revenue), ai(buyer)) == (
        ORDERS_CONTEXT, AMOUNT_CONTEXT, OPTED_OUT, REVENUE_CONTEXT, LINK_CONTEXT)


async def test_rest_round_trips_ai_context() -> None:
    """Spec scenario: The Python client and REST round-trip ai_context."""
    async with document_engine(documents=()) as engine:
        client = TestClient(create_app(storage=engine.storage))
        created = client.post("/datasets", json=_body("orders"))
        assert created.status_code == 200, created.text
        got = client.get("/datasets/orders", params={"data_source": DS})
    assert got.status_code == 200, got.text
    _check_body(got.json())


async def test_the_cli_round_trips_ai_context(tmp_path: Path) -> None:
    source = tmp_path / "orders.yaml"
    source.write_text(yaml.safe_dump(_body("orders")), encoding="utf-8")
    env = {**os.environ, "SLAYER_STORAGE": str(tmp_path / "store")}
    created = run_cli_in_process(["datasets", "create", str(source)], env=env)
    assert created.returncode == 0, created.stderr
    shown = run_cli_in_process(["datasets", "show", "orders"], env=env)
    assert shown.returncode == 0, shown.stderr
    _check_body(yaml.safe_load(shown.stdout))
