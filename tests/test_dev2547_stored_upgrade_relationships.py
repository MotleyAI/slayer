"""Relationship ``SLAYER`` entries written by 2.1.0 (Ossie then had no ``cardinality`` key) upgrade to the core key.

Spec: models/stored-upgrade › Released relationship entries upgrade to the core cardinality.
"""

from __future__ import annotations

import difflib
import re
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core.enums import RelationshipCardinality
from slayer.core.models import DatasetRelationship
from slayer.storage.base import StorageBackend
from tests import _dev2547_stored_upgrade as fx
from tests._dataset_access_fixtures import mcp_text
from tests._deprecated_input_helpers import recorded
from tests._dev2217_fixtures import rows, strict
from tests._engine_helpers import owned_query_engine

STORES = pytest.mark.parametrize("backend", fx.BACKENDS)
#: The stored ``to_columns`` of ``billing``'s ``orders_to_invoices``, and a hand edit of it.
_TO_COLUMNS = "  to_columns:\n  - order_id\n  nonportable_extensions:"
_EDITED_TO_COLUMNS = "  to_columns:\n  - invoice_id\n  nonportable_extensions:"


def _shape(relationship: DatasetRelationship) -> tuple[Any, ...]:
    return (relationship.name, relationship.to, relationship.from_columns, relationship.to_columns,
            relationship.cardinality)


def _stored(tmp: Path, *, backend: str, data_source: str, name: str) -> dict[str, Any]:
    return yaml.safe_load(fx.document_text(tmp, backend=backend, data_source=data_source, name=name))


async def _upgraded(storage: StorageBackend, tmp: Path, *, backend: str, data_source: str, name: str) -> dict[str, Any]:
    """The stored document after ``slayer storage upgrade``."""
    result = await fx.run_upgrade(storage, data_source=data_source)
    assert result.code == 0, result
    return _stored(tmp, backend=backend, data_source=data_source, name=name)


async def _quiet_reload(tmp: Path, *, backend: str, data_source: str) -> dict[str, Any]:
    """The datasource's datasets through a fresh backend, loaded without an upgrade warning."""
    with recorded() as caught:
        datasets = await fx.load(fx.reopen(tmp, backend=backend), data_source=data_source)
    assert fx.upgrade_warnings(caught, data_source=data_source) == []
    return datasets


# --------------------------------------------------------------------------- #
# One-to-one
# --------------------------------------------------------------------------- #
ONE_TO_ONE = ("orders_to_invoices", "invoices", ["order_id"], ["order_id"], RelationshipCardinality.ONE_TO_ONE)


@STORES
async def test_a_released_one_to_one_entry(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A released one-to-one entry (the load)."""
    async with fx.store(tmp_path, backend=backend) as storage:
        with recorded() as caught:
            datasets = await fx.load(storage, data_source="o2o")
        assert [_shape(r) for r in datasets["orders"].relationships] == [ONE_TO_ONE]
        assert datasets["invoices"].relationships == []
        assert [n for d in datasets.values() for n in d.extension_notes] == []
        assert [w.name for w in fx.upgrade_warnings(caught, data_source="o2o")] == ["billing"]


@STORES
async def test_a_released_one_to_one_entry_steps_both_ways_under_ossie_l3(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A released one-to-one entry (the strict steps)."""
    async with fx.store(tmp_path, backend=backend) as storage, owned_query_engine(storage=storage) as engine:
        forward = await strict(engine, {"dimensions": ["invoices.invoice_id"], "metrics": ["orders.total_revenue"]},
                               data_source="o2o")
        assert rows(forward) == [("I1", 100.0), ("I2", 200.0), ("I3", 50.0), ("I4", 300.0)]
        backward = await strict(engine, {"dimensions": ["orders.order_id"], "metrics": ["invoices.invoice_total"]},
                                data_source="o2o")
        assert rows(backward) == [("O1", 110.0), ("O2", 220.0), ("O3", 55.0), ("O4", 330.0)]


@STORES
async def test_the_upgrade_stores_a_one_to_one_with_the_core_key(tmp_path: Path, backend: str) -> None:
    async with fx.store(tmp_path, backend=backend) as storage:
        doc = await _upgraded(storage, tmp_path, backend=backend, data_source="o2o", name="billing")
        [stored] = doc["relationships"]
        assert {k: stored.get(k) for k in ("name", "from", "to", "from_columns", "to_columns", "cardinality")} == {
            "name": "orders_to_invoices", "from": "orders", "to": "invoices", "from_columns": ["order_id"],
            "to_columns": ["order_id"], "cardinality": "OneToOne"}
        assert "cardinality" not in fx.slayer_text(stored)
        datasets = await _quiet_reload(tmp_path, backend=backend, data_source="o2o")
        assert [_shape(r) for r in datasets["orders"].relationships] == [ONE_TO_ONE]


# --------------------------------------------------------------------------- #
# Flipped one-to-many
# --------------------------------------------------------------------------- #
ONE_TO_MANY = ("customer_orders", "orders", ["customer_id"], ["buyer_id"], RelationshipCardinality.ONE_TO_MANY)


@STORES
async def test_a_released_flipped_one_to_many_entry(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A released flipped one-to-many entry."""
    async with fx.store(tmp_path, backend=backend) as storage:
        before = _stored(tmp_path, backend=backend, data_source="o2m", name="sales")
        assert [(r["from"], r["to"], r.get("cardinality")) for r in before["relationships"]] == [
            ("orders", "customers", None)]
        text = fx.document_text(tmp_path, backend=backend, data_source="o2m", name="sales")
        datasets = await fx.load(storage, data_source="o2m")
        assert [_shape(r) for r in datasets["customers"].relationships] == [ONE_TO_MANY]
        assert datasets["orders"].relationships == []
        assert fx.document_text(tmp_path, backend=backend, data_source="o2m", name="sales") == text
        doc = await _upgraded(storage, tmp_path, backend=backend, data_source="o2m", name="sales")
        [stored] = doc["relationships"]
        assert {k: stored.get(k) for k in ("name", "from", "to", "from_columns", "to_columns", "cardinality")} == {
            "name": "customer_orders", "from": "customers", "to": "orders", "from_columns": ["customer_id"],
            "to_columns": ["buyer_id"], "cardinality": "OneToMany"}
        assert "cardinality" not in fx.slayer_text(stored)
        datasets = await _quiet_reload(tmp_path, backend=backend, data_source="o2m")
        assert [_shape(r) for r in datasets["customers"].relationships] == [ONE_TO_MANY]
        assert datasets["orders"].relationships == []


# --------------------------------------------------------------------------- #
# Many-to-many
# --------------------------------------------------------------------------- #
MANY_TO_MANY = ("orders_to_tags", "tags", ["status"], ["status"], RelationshipCardinality.MANY_TO_MANY)


@STORES
async def test_a_released_many_to_many_entry(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A released many-to-many entry."""
    async with fx.store(tmp_path, backend=backend) as storage:
        before = _stored(tmp_path, backend=backend, data_source="m2m", name="tagging")
        assert [r["name"] for r in before["relationships"]] == ["orders_to_tags"]
        datasets = await fx.load(storage, data_source="m2m")
        assert [_shape(r) for r in datasets["orders"].relationships] == [MANY_TO_MANY]
        assert datasets["tags"].relationships == []
        doc = await _upgraded(storage, tmp_path, backend=backend, data_source="m2m", name="tagging")
        assert [r["name"] for r in doc.get("relationships") or []] == []
        entries = {d["name"]: fx.slayer_text(d) for d in doc["datasets"]}
        assert "orders_to_tags" in entries["orders"]
        assert "many_to_many" in entries["orders"]
        assert "orders_to_tags" not in entries["tags"]
        datasets = await _quiet_reload(tmp_path, backend=backend, data_source="m2m")
        assert [_shape(r) for r in datasets["orders"].relationships] == [MANY_TO_MANY]
        assert datasets["tags"].relationships == []


UNSET = ("orders_to_customers", "customers", ["customer_id"], ["customer_id"], None)


@STORES
async def test_a_released_unset_cardinality_entry(tmp_path: Path, backend: str) -> None:
    """An entry declaring no cardinality is read, and upgraded, as a many-to-many one is."""
    async with fx.store(tmp_path, backend=backend) as storage:
        before = _stored(tmp_path, backend=backend, data_source="unset", name="routing")
        assert [r["name"] for r in before["relationships"]] == ["orders_to_customers"]
        with recorded() as caught:
            datasets = await fx.load(storage, data_source="unset")
        assert [_shape(r) for r in datasets["orders"].relationships] == [UNSET]
        assert datasets["customers"].relationships == []
        assert [w.name for w in fx.upgrade_warnings(caught, data_source="unset")] == ["routing"]
        doc = await _upgraded(storage, tmp_path, backend=backend, data_source="unset", name="routing")
        assert [r["name"] for r in doc.get("relationships") or []] == []
        entries = {d["name"]: fx.slayer_text(d) for d in doc["datasets"]}
        assert "orders_to_customers" in entries["orders"]
        assert "orders_to_customers" not in entries["customers"]
        datasets = await _quiet_reload(tmp_path, backend=backend, data_source="unset")
        assert [_shape(r) for r in datasets["orders"].relationships] == [UNSET]
        assert datasets["customers"].relationships == []


# --------------------------------------------------------------------------- #
# Every reading is an upgrade change; hand edits; unrelated saves
# --------------------------------------------------------------------------- #
@STORES
@pytest.mark.parametrize(("data_source", "document"), [("o2m", "sales"), ("m2m", "tagging")])
async def test_reading_a_released_entry_counts_as_an_upgrade_change(tmp_path: Path, backend: str, data_source: str,
                                                                    document: str) -> None:
    async with fx.store(tmp_path, backend=backend) as storage:
        with recorded() as caught:
            await fx.load(storage, data_source=data_source)
        assert [w.name for w in fx.upgrade_warnings(caught, data_source=data_source)] == [document]


@STORES
async def test_a_hand_edit_still_makes_a_released_entry_stale(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A hand edit still makes a released entry stale."""
    async with fx.store(tmp_path, backend=backend) as storage:
        text = fx.document_text(tmp_path, backend=backend, data_source="o2o", name="billing")
        assert text.count(_TO_COLUMNS) == 1
        fx.write_document_text(tmp_path, backend=backend, data_source="o2o", name="billing",
                               text=text.replace(_TO_COLUMNS, _EDITED_TO_COLUMNS))
        datasets = await fx.load(storage, data_source="o2o")
        assert [_shape(r) for r in datasets["orders"].relationships] == [
            ("orders_to_invoices", "invoices", ["order_id"], ["invoice_id"], RelationshipCardinality.MANY_TO_ONE)]
        inspected = await mcp_text(storage, "inspect", reference="o2o.orders", entity_type="dataset", compact=False)
    [warning] = [line for line in inspected.splitlines() if line.startswith("> Warning")]
    assert "orders_to_invoices" in warning
    assert re.search(r"edited|stale|fingerprint", warning, re.IGNORECASE), warning


@STORES
async def test_an_unrelated_save_keeps_the_stored_text(tmp_path: Path, backend: str) -> None:
    """Spec scenario: An unrelated save keeps the stored text."""
    async with fx.store(tmp_path, backend=backend) as storage:
        before = fx.document_text(tmp_path, backend=backend, data_source="o2o", name="billing")
        await mcp_text(storage, "edit_dataset", dataset_name="customers", data_source="o2o", description="Who buys.")
        after = fx.document_text(tmp_path, backend=backend, data_source="o2o", name="billing")
    changes = [line for line in difflib.ndiff(before.splitlines(), after.splitlines()) if line[0] in "+-?"]
    assert changes == ["+   description: Who buys."]
