"""A save keeps the stored text of every entity it does not change, and an edit keeps every core key it does not touch.

Spec: models/stored-format › An unchanged entity is saved as stored; › A newer Ossie version needs no migration (the part
that runs while SLayer supports one Ossie version).
"""

from __future__ import annotations

import asyncio
import difflib
import re
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core.models import SlayerDataset
from slayer.storage.base import StorageBackend
from tests import _dev2547_stored_upgrade as fx
from tests import _release_stores as rs
from tests._storage_upgrade_cli import store_path, upgrade
from tests._stored_entry_fixtures import field_entry
from tests._stored_format_fixtures import (
    DS, STORAGES, model_file, recorded, reopen, slayer_entry, store_with_datasource, stored_dataset, texts,
    upgrade_warning_names,
)

BACKENDS = ["yaml", "sqlite"]
SNOWFLAKE = {"dialect": "SNOWFLAKE", "expression": "amount::NUMBER"}
NUMBERED = {"nonportable_dialects": [{"dialect": "ANSI_SQL", "expression": "amount"}, SNOWFLAKE]}


def _field(name: str, datatype: str = "String", **extra: Any) -> dict[str, Any]:
    return {"name": name, "expression": {"sql": name}, "datatype": datatype, **extra}


def document(**dataset_extra: Any) -> str:
    """Model ``sales``: dataset ``orders`` with a lowercase aggregate, and a field with a core ``SNOWFLAKE`` entry and
    a ``SLAYER`` entry."""
    numbered = {"name": "amount_number", "expression": NUMBERED, "datatype": "Integer"}
    numbered["nonportable_extensions"] = [field_entry(
        {"version": 4, "entity": "amount_number", "kind": "field", "field": {"format": {"type": "currency"}}},
        core_expression=NUMBERED)]
    orders = {"name": "orders", "source": "orders", "primary_key": ["order_id"],
              "fields": [_field("order_id"), _field("status"), _field("amount", "Integer"), numbered],
              "metrics": [{"name": "total", "expression": {"sql": "sum(amount)"}}], **dataset_extra}
    return yaml.safe_dump({"version": "0.3.0.dev0", "name": "sales", "datasets": [orders]}, sort_keys=False)


async def sales_store(kind: str, base: Path) -> StorageBackend:
    storage = await store_with_datasource(kind, base)
    await storage.save_semantic_model_text(data_source=DS, name="sales", text=document())
    return storage


async def orders_of(storage: StorageBackend) -> SlayerDataset:
    dataset = await storage.get_dataset("orders", data_source=DS)
    assert dataset is not None
    return dataset


def with_description(dataset: SlayerDataset, *, field: str, description: str) -> SlayerDataset:
    fields = [f.model_copy(update={"description": description}) if f.name == field else f for f in dataset.fields]
    return dataset.model_copy(update={"fields": fields})


def changed_spans(before: str, after: str) -> list[tuple[int, int]]:
    """The ``[start, end)`` line spans of ``before`` that ``after`` replaces, inserts into or deletes."""
    matcher = difflib.SequenceMatcher(a=before.splitlines(), b=after.splitlines(), autojunk=False)
    return [(i1, i2) for tag, i1, i2, _, _ in matcher.get_opcodes() if tag != "equal"]


def item_span(text: str, *, name: str, after: str) -> tuple[int, int]:
    """The line span of the list item ``- name: <name>`` that follows the first line matching ``after``."""
    lines = text.splitlines()
    anchor = next(n for n, line in enumerate(lines) if re.search(after, line))
    start = next(n for n in range(anchor, len(lines)) if lines[n].strip() == f"- name: {name}")
    indent = len(lines[start]) - len(lines[start].lstrip())
    end = next((n for n in range(start + 1, len(lines))
                if len(lines[n]) - len(lines[n].lstrip()) <= indent), len(lines))
    return start, end


def stored_field(kind: str, base: Path, name: str) -> dict[str, Any]:
    [hit] = [f for f in stored_dataset(kind, base, "orders")["fields"] if f["name"] == name]
    return hit


def inline_dataset(tmp: Path, *, backend: str) -> dict[str, Any]:
    """Dataset ``orders`` as the 2.1.0 store's document ``payload/labelled`` holds it."""
    text = fx.document_text(tmp, backend=backend, data_source="payload", name="labelled")
    [orders] = [d for d in yaml.safe_load(text)["datasets"] if d["name"] == "orders"]
    return orders


def without_fingerprints(entity: dict[str, Any]) -> dict[str, Any]:
    out = {k: v for k, v in entity.items() if k != "nonportable_extensions"}
    out["nonportable_extensions"] = [
        {**e, "data": {k: v for k, v in e["data"].items() if k != "fingerprint"}} if e.get("vendor_name") == "SLAYER"
        else e for e in entity.get("nonportable_extensions") or []]
    return out


# --------------------------------------------------------------------------- #
# Unchanged entities
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_an_unchanged_dataset_is_saved_as_stored(tmp_path: Path, kind: str) -> None:
    storage = await sales_store(kind, tmp_path)
    before = texts(kind, tmp_path)
    await storage.save_dataset(await orders_of(reopen(kind, tmp_path)))
    await storage.save_semantic_model_text(data_source=DS, name="sales",
                                           text=await storage.get_semantic_model_text("sales", data_source=DS) or "")
    assert texts(kind, tmp_path) == before
    assert "sum(amount)" in texts(kind, tmp_path)[model_file(kind, tmp_path, "sales")]


@pytest.mark.parametrize("backend", BACKENDS)
async def test_resaving_an_upgraded_store_changes_nothing(tmp_path: Path, backend: str) -> None:
    """Spec scenario: Re-saving an upgraded store changes nothing."""
    [release] = [r for r in rs.RELEASES if r.name == "v2_1_0"]
    async with fx.store(tmp_path, backend=backend) as storage:
        result = await asyncio.to_thread(upgrade, store_path(storage))
        assert rs.reported_documents(result.out) == list(release.refused), result.out
        upgraded = rs.snapshot(tmp_path, backend=backend)
        reopened = fx.reopen(tmp_path, backend=backend)
        assert await rs.resave_everything(reopened, refused=release.refused_saves) > 0
        assert rs.changed(upgraded, rs.snapshot(tmp_path, backend=backend)) == []


@pytest.mark.parametrize("backend", BACKENDS)
async def test_resaving_a_released_document_changes_nothing(tmp_path: Path, backend: str) -> None:
    """Spec scenario: Re-saving a released document changes nothing."""
    async with fx.store(tmp_path, backend=backend) as storage:
        before = fx.document_text(tmp_path, backend=backend, data_source="resave", name="totals")
        assert "sum(amount)" in before
        assert "triple(amount)" in before
        assert "dialects:" in before
        orders = (await fx.load(storage, data_source="resave"))["orders"]
        await storage.save_dataset(orders)
        assert fx.document_text(tmp_path, backend=backend, data_source="resave", name="totals") == before
        with recorded() as caught:
            await fx.load(fx.reopen(tmp_path, backend=backend), data_source="resave")
        assert [w.name for w in fx.upgrade_warnings(caught, data_source="resave")] == ["totals"]
        assert await fx.recorded_rows(storage, "resave_totals") == fx.released_rows("resave_totals")
        result = await fx.run_upgrade(storage, data_source="resave")
        assert result.code == 0, result
        with recorded() as caught:
            await fx.load(fx.reopen(tmp_path, backend=backend), data_source="resave")
        assert fx.upgrade_warnings(caught, data_source="resave") == []


@pytest.mark.parametrize("kind", STORAGES)
async def test_an_unchanged_save_keeps_the_declared_ossie_version(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A document declaring the earlier version (its unchanged save)."""
    storage = await sales_store(kind, tmp_path)
    await storage.save_dataset(await orders_of(reopen(kind, tmp_path)))
    stored = yaml.safe_load(texts(kind, tmp_path)[model_file(kind, tmp_path, "sales")])
    assert stored["version"] == "0.3.0.dev0"


# --------------------------------------------------------------------------- #
# Edited entities
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_an_edit_keeps_the_dialect_entries(tmp_path: Path, kind: str) -> None:
    """Spec scenario: An edit keeps the dialect entries."""
    storage = await sales_store(kind, tmp_path)
    before = stored_field(kind, tmp_path, "amount_number")
    assert slayer_entry(before) is not None
    edited = with_description(await orders_of(reopen(kind, tmp_path)), field="amount_number",
                              description="Amount as a number.")
    await storage.save_dataset(edited)
    after = stored_field(kind, tmp_path, "amount_number")
    assert after["description"] == "Amount as a number."
    assert after["expression"] == NUMBERED
    assert without_fingerprints({k: v for k, v in after.items() if k != "description"}) == without_fingerprints(before)
    field = (await orders_of(reopen(kind, tmp_path))).get_field("amount_number")
    assert field is not None
    assert field.format is not None


@pytest.mark.parametrize("backend", BACKENDS)
async def test_an_edit_of_a_released_metric_keeps_its_snowflake_entry(tmp_path: Path, backend: str) -> None:
    async with fx.store(tmp_path, backend=backend) as storage:
        assert (await fx.run_upgrade(storage, data_source="payload")).code == 0
        [labelled] = [m for m in inline_dataset(tmp_path, backend=backend)["metrics"] if m["name"] == "labelled_total"]
        assert {"dialect": "SNOWFLAKE", "expression": "SUM(amount)::NUMBER"} in labelled["expression"][
            "nonportable_dialects"]
        orders = (await fx.load(fx.reopen(tmp_path, backend=backend), data_source="payload"))["orders"]
        metrics = [m.model_copy(update={"description": "Labelled."}) if m.name == "labelled_total" else m
                   for m in orders.metrics]
        await storage.save_dataset(orders.model_copy(update={"metrics": metrics}))
        [after] = [m for m in inline_dataset(tmp_path, backend=backend)["metrics"] if m["name"] == "labelled_total"]
        assert after["description"] == "Labelled."
        assert after["expression"] == labelled["expression"]


@pytest.mark.parametrize("backend", BACKENDS)
async def test_only_the_edited_entity_is_rewritten(tmp_path: Path, backend: str) -> None:
    """Spec scenario: Only the edited entity is rewritten."""
    async with fx.store(tmp_path, backend=backend) as storage:
        before = fx.document_text(tmp_path, backend=backend, data_source="shop", name="ledger")
        assert before.count("dialects:") == 2
        orders = (await fx.load(storage, data_source="shop"))["orders"]
        await storage.save_dataset(with_description(orders, field="order_id", description="The order."))
        after = fx.document_text(tmp_path, backend=backend, data_source="shop", name="ledger")
        start, end = item_span(before, name="order_id", after=r"^- name: orders$")
        spans = changed_spans(before, after)
        assert spans
        assert all(start <= i1 and i2 <= end for i1, i2 in spans), (spans, (start, end))
        assert after.count("dialects:") == 2
        assert "The order." in after


def version_3_document() -> str:
    """Model ``sales`` whose ``status`` and ``amount`` fields hold version-3 ``SLAYER`` payloads, as 2.x wrote them."""
    fields = [_field("order_id")]
    for name, datatype, content in (("status", "String", {"meta": {"owner": "ops"}}),
                                    ("amount", "Integer", {"format": {"type": "currency"}})):
        field = _field(name, datatype)
        field["nonportable_extensions"] = [field_entry(
            {"version": 3, "entity": name, "kind": "field", "field": content}, core_expression=field["expression"])]
        fields.append(field)
    orders = {"name": "orders", "source": "orders", "primary_key": ["order_id"], "fields": fields}
    return yaml.safe_dump({"version": "0.3.0.dev0", "name": "sales", "datasets": [orders]}, sort_keys=False)


@pytest.mark.parametrize("kind", STORAGES)
async def test_only_the_edited_field_is_rewritten_beside_version_3_payloads(tmp_path: Path, kind: str) -> None:
    """Spec scenario: Only the edited entity is rewritten (siblings holding version-3 payloads)."""
    storage = await store_with_datasource(kind, tmp_path)
    await storage.save_semantic_model_text(data_source=DS, name="sales", text=version_3_document())
    before = texts(kind, tmp_path)[model_file(kind, tmp_path, "sales")]
    await storage.save_dataset(with_description(await orders_of(reopen(kind, tmp_path)), field="order_id",
                                                description="The order."))
    after = texts(kind, tmp_path)[model_file(kind, tmp_path, "sales")]
    start, end = item_span(before, name="order_id", after=r"^  fields:$")
    spans = changed_spans(before, after)
    assert spans
    assert all(start <= i1 and i2 <= end for i1, i2 in spans), (spans, (start, end))
    assert after.count("version: 3") == 2


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_renamed_field_counts_as_changed(tmp_path: Path, kind: str) -> None:
    storage = await sales_store(kind, tmp_path)
    orders = await orders_of(reopen(kind, tmp_path))
    fields = [f.model_copy(update={"name": "state"}) if f.name == "status" else f for f in orders.fields]
    await storage.save_dataset(orders.model_copy(update={"fields": fields}))
    names = [f["name"] for f in stored_dataset(kind, tmp_path, "orders")["fields"]]
    assert "state" in names
    assert "status" not in names


@pytest.mark.parametrize("kind", STORAGES)
async def test_an_edit_leaves_the_other_entities_as_stored(tmp_path: Path, kind: str) -> None:
    storage = await sales_store(kind, tmp_path)
    before = texts(kind, tmp_path)[model_file(kind, tmp_path, "sales")]
    await storage.save_dataset(with_description(await orders_of(reopen(kind, tmp_path)), field="status",
                                                description="Order status."))
    after = texts(kind, tmp_path)[model_file(kind, tmp_path, "sales")]
    start, end = item_span(before, name="status", after=r"^  fields:$")
    spans = changed_spans(before, after)
    assert spans
    assert all(start <= i1 and i2 <= end for i1, i2 in spans), (spans, (start, end))
    with recorded() as record:
        await orders_of(reopen(kind, tmp_path))
    assert upgrade_warning_names(record) == []
