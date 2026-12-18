"""Spec: models/stored-upgrade › Labels a datasource stored before this release keep displaying, and
models/semantic-model-documents › Datasets decompose into native datasets (display_name vs label)."""

from __future__ import annotations

import asyncio
import contextlib
import gc
import json
import shutil
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, SlayerDataset
from slayer.osi.importer import import_osi
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_conn import transaction
from tests import _stored_upgrade_fixtures as su
from tests._dataset_access_fixtures import mcp_text
from tests._storage_upgrade_cli import store_path, upgrade
from tests._stored_format_fixtures import (
    DS, STORAGES, Interrupted, file_ops, parse, recorded, reopen, sqlite_path, store_with_datasource, stored_dataset,
    texts, upgrade_warning_names,
)
from tests.test_stored_format_upgrade import (
    _legacy_dataset, _legacy_field, legacy_store, place_2_0_document, seeded_db, store_root, stored_state,
)

#: The version ``slayer storage upgrade`` stamps: every gated document upgrade stored.
UPGRADED_VERSION = 6
RELEASED_VERSION = 4

SALES = """\
version: 0.3.0.dev0
name: sales
# kept by hand
datasets:
  - name: orders
    source: orders
    primary_key: [order_id]
    fields:
      - name: order_id
        expression: {sql: order_id}
        datatype: Integer
      - name: amount
        expression: {sql: amount}
        datatype: Float
        label: Sales Amount
      - name: status
        expression: {sql: status}
        datatype: String
"""

SUPPORT = """\
version: 0.3.0.dev0
name: support
datasets:
  - name: tickets
    source: orders
    primary_key: [ticket_id]
    fields:
      - name: ticket_id
        expression: {sql: order_id}
        datatype: Integer
        label: Ticket
"""

STOCK = """\
version: 0.3.0.dev0
name: stock
# imported after the release
datasets:
  - name: stock
    source: orders
    primary_key: [stock_id]
    fields:
      - name: stock_id
        expression: {sql: order_id}
        datatype: Integer
      - name: qty
        expression: {sql: amount}
        datatype: Float
        label: Inventory
"""

CATEGORIZED = """\
version: 0.3.0.dev0
name: sales
datasets:
  - name: orders
    source: orders
    primary_key: [order_id]
    fields:
      - name: order_id
        expression: {sql: order_id}
        datatype: Integer
      - name: amount
        expression: {sql: amount}
        datatype: Float
        display_name: Sales Amount
        label: Finance
      - name: qty
        expression: {sql: amount}
        datatype: Float
        label: Inventory
"""

BY_AMOUNT = {"population": "orders", "dimensions": ["orders.amount"], "metrics": ["count(*)"]}


# --------------------------------------------------------------------------- #
# Stores
# --------------------------------------------------------------------------- #
def _write_config(kind: str, tmp: Path, *, version: int) -> None:
    """The ``shop`` datasource config as a release at ``version`` stored it, over the seeded shop database."""
    config = {"version": version, "name": DS, "type": "duckdb", "database": seeded_db(tmp)}
    if kind == "yaml":
        path = tmp / "store" / "datasources" / f"{DS}.yaml"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(yaml.safe_dump(config), encoding="utf-8")
        return
    with transaction(str(sqlite_path(tmp))) as conn:
        conn.execute("INSERT OR REPLACE INTO datasources (name, data) VALUES (?, ?)", (DS, json.dumps(config)))


def stored_config_version(kind: str, tmp: Path) -> int:
    """The ``version`` of the stored ``shop`` config, as stored."""
    if kind == "yaml":
        return int(yaml.safe_load((tmp / "store" / "datasources" / f"{DS}.yaml").read_text(encoding="utf-8"))["version"])
    with transaction(str(sqlite_path(tmp))) as conn:
        (data,) = conn.execute("SELECT data FROM datasources WHERE name = ?", (DS,)).fetchone()
    return int(json.loads(data)["version"])


async def store_2_3(kind: str, tmp: Path, *documents: str) -> StorageBackend:
    """A store as 2.3 wrote it: ``shop``'s config at version 4 and ``documents`` in its 2.0 document layout."""
    await su.raw_store(backend=kind, base=str(store_root(kind, tmp)), datasource=None)
    _write_config(kind, tmp, version=RELEASED_VERSION)
    for text in documents or (SALES, SUPPORT):
        place_2_0_document(kind, tmp, text, name=yaml.safe_load(text)["name"])
    return reopen(kind, tmp)


def copied(text: str, labels: dict[str, str]) -> dict[str, Any]:
    """``text``'s document with each field of ``labels`` given ``display_name`` = its ``label``."""
    doc = yaml.safe_load(text)
    for entry in doc["datasets"]:
        for f in entry["fields"]:
            if f["name"] in labels:
                assert f["label"] == labels[f["name"]]
                f["display_name"] = f["label"]
    return doc


async def stored_doc(storage: StorageBackend, name: str) -> dict[str, Any]:
    text = await storage.get_semantic_model_text(name, DS)
    assert text is not None, name
    return parse(text)


async def field_of(storage: StorageBackend, dataset: str, name: str) -> DatasetField:
    found = await storage.get_dataset(dataset, data_source=DS)
    assert found is not None, dataset
    return next(f for f in found.fields if f.name == name)


async def assert_reads_write_nothing(kind: str, tmp: Path) -> None:
    """Loading, listing and reading every document leave the stored bytes unchanged."""
    before = stored_state(kind, tmp)
    fresh = reopen(kind, tmp)
    await fresh.load_datasets(data_source=DS)
    for _, name in await fresh.list_semantic_models(data_source=DS):
        await fresh.get_semantic_model_text(name, DS)
    assert stored_state(kind, tmp) == before, "a load wrote"


def place_file(tmp: Path, text: str, *, name: str) -> Path:
    path = tmp / "incoming" / f"{name}.yaml"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


# --------------------------------------------------------------------------- #
# Scenarios
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_a_2_3_document_keeps_its_display_labels(tmp_path: Path, kind: str) -> None:
    """The gate reads the stored config version, whatever the in-memory config migration makes of it."""
    await store_2_3(kind, tmp_path)
    before = stored_state(kind, tmp_path)
    fresh = reopen(kind, tmp_path)
    amount = await field_of(fresh, "orders", "amount")
    assert amount.label == "Sales Amount"
    assert (amount.meta or {}).get("osi_label") == "Sales Amount"
    assert (await field_of(fresh, "tickets", "ticket_id")).label == "Ticket"
    resp = await su.run(fresh, BY_AMOUNT)
    assert resp.attributes.dimensions["orders.amount"].label == "Sales Amount"
    assert await fresh.get_semantic_model_text("sales", DS) == SALES
    assert stored_state(kind, tmp_path) == before
    assert stored_config_version(kind, tmp_path) == RELEASED_VERSION


@pytest.mark.parametrize("kind", STORAGES)
async def test_storage_upgrade_persists_the_copy(tmp_path: Path, kind: str) -> None:
    storage = await store_2_3(kind, tmp_path)
    result = await asyncio.to_thread(upgrade, store_path(storage))
    assert result.code == 0, result
    fresh = reopen(kind, tmp_path)
    assert await stored_doc(fresh, "sales") == copied(SALES, {"amount": "Sales Amount"})
    assert await stored_doc(fresh, "support") == copied(SUPPORT, {"ticket_id": "Ticket"})
    assert stored_config_version(kind, tmp_path) == UPGRADED_VERSION
    with recorded() as record:
        await reopen(kind, tmp_path).load_datasets(data_source=DS)
    assert upgrade_warning_names(record) == []
    assert (await field_of(reopen(kind, tmp_path), "orders", "amount")).label == "Sales Amount"
    await assert_reads_write_nothing(kind, tmp_path)
    state = stored_state(kind, tmp_path)
    again = await asyncio.to_thread(upgrade, store_path(storage))
    assert again.code == 0, again
    assert stored_state(kind, tmp_path) == state


@pytest.mark.parametrize("kind", STORAGES)
async def test_the_dry_run_shows_the_copy_and_writes_nothing(tmp_path: Path, kind: str) -> None:
    storage = await store_2_3(kind, tmp_path)
    before = stored_state(kind, tmp_path)
    result = await asyncio.to_thread(upgrade, store_path(storage), "--dry-run")
    assert result.code == 0, result
    assert "display_name: Sales Amount" in result.out
    assert "display_name: Ticket" in result.out
    assert stored_state(kind, tmp_path) == before
    assert stored_config_version(kind, tmp_path) == RELEASED_VERSION


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_document_imported_after_the_upgrade_is_not_copied(tmp_path: Path, kind: str) -> None:
    storage = await store_2_3(kind, tmp_path)
    assert (await asyncio.to_thread(upgrade, store_path(storage))).code == 0
    assert stored_config_version(kind, tmp_path) == UPGRADED_VERSION
    result = await import_osi(storage=reopen(kind, tmp_path), path=place_file(tmp_path, STOCK, name="stock"),
                              data_source=DS)
    assert result.stored == ["stock"]
    fresh = reopen(kind, tmp_path)
    assert await fresh.get_semantic_model_text("stock", DS) == STOCK
    qty = await field_of(fresh, "stock", "qty")
    assert qty.label is None
    assert (qty.meta or {}).get("osi_label") == "Inventory"
    await assert_reads_write_nothing(kind, tmp_path)


@pytest.mark.parametrize("kind", STORAGES)
async def test_the_first_write_after_the_release_persists_the_copy(tmp_path: Path, kind: str) -> None:
    """The copy runs before the import is stored, so the import is never copied."""
    await store_2_3(kind, tmp_path)
    await assert_reads_write_nothing(kind, tmp_path)
    result = await import_osi(storage=reopen(kind, tmp_path), path=place_file(tmp_path, STOCK, name="stock"),
                              data_source=DS)
    assert result.stored == ["stock"]
    fresh = reopen(kind, tmp_path)
    assert await stored_doc(fresh, "sales") == copied(SALES, {"amount": "Sales Amount"})
    assert await stored_doc(fresh, "support") == copied(SUPPORT, {"ticket_id": "Ticket"})
    assert await fresh.get_semantic_model_text("stock", DS) == STOCK
    assert (await field_of(fresh, "stock", "qty")).label is None
    assert (await field_of(fresh, "orders", "amount")).label == "Sales Amount"
    assert stored_config_version(kind, tmp_path) == UPGRADED_VERSION


def _labelled_orders() -> SlayerDataset:
    return SlayerDataset(name="orders", data_source=DS, source="orders", fields=[
        DatasetField(name="order_id", datatype=DataType.INTEGER),
        DatasetField(name="amount", datatype=DataType.FLOAT, label="Order Total")], primary_key=['order_id'])


def _labelled_orders_2_0() -> dict[str, Any]:
    """``_labelled_orders()`` as 2.0 stored it standalone."""
    return _legacy_dataset("orders", sql_table="orders", fields=[
        _legacy_field("order_id", "Integer", primary_key=True), _legacy_field("amount", "Float", label="Order Total")])


@pytest.mark.parametrize("route", ["storage upgrade", "save"])
@pytest.mark.parametrize("kind", STORAGES)
async def test_a_released_standalone_dataset_stores_display_name_only(tmp_path: Path, kind: str, route: str) -> None:
    storage = await legacy_store(kind, tmp_path, _labelled_orders_2_0())
    if route == "save":
        orders = await storage.get_dataset("orders", data_source=DS)
        assert orders is not None
        await storage.save_dataset(orders.model_copy(update={"description": "saved"}))
    else:
        assert (await asyncio.to_thread(upgrade, store_path(storage))).code == 0
    amount = next(f for f in stored_dataset(kind, tmp_path, "orders")["fields"] if f["name"] == "amount")
    assert amount.get("display_name") == "Order Total"
    assert "label" not in amount
    assert (await field_of(reopen(kind, tmp_path), "orders", "amount")).label == "Order Total"


def _final_state(base: Path) -> tuple[dict[str, Any], int]:
    return {f: parse(t) for f, t in texts("yaml", base).items()}, stored_config_version("yaml", base)


async def test_an_interrupted_copy_converges(tmp_path: Path) -> None:
    """The copy and the config version are one recoverable write: no interruption leaves a label uncopied."""
    reference = tmp_path / "reference"
    reference.mkdir()
    storage = await store_2_3("yaml", reference)
    with file_ops(reference / "store") as ops:
        assert (await asyncio.to_thread(upgrade, store_path(storage))).code == 0
    expected = _final_state(reference)
    assert expected[1] == UPGRADED_VERSION
    assert await stored_doc(reopen("yaml", reference), "sales") == copied(SALES, {"amount": "Sales Amount"})
    assert ops
    for n in range(len(ops)):
        run_dir = tmp_path / f"run{n}"
        run_dir.mkdir()
        shutil.copy(reference / "shop.duckdb", run_dir / "shop.duckdb")
        interrupted = await store_2_3("yaml", run_dir)
        with file_ops(run_dir / "store", stop_after=n), contextlib.suppress(Interrupted):
            await asyncio.to_thread(upgrade, store_path(interrupted))
        gc.collect()
        assert (await field_of(reopen("yaml", run_dir), "orders", "amount")).label == "Sales Amount", n
        result = await asyncio.to_thread(upgrade, store_path(interrupted))
        assert result.code == 0, (n, result)
        assert _final_state(run_dir) == expected, n


async def test_a_datasource_saved_after_an_interrupted_copy_keeps_its_edit(tmp_path: Path) -> None:
    storage = await store_2_3("yaml", tmp_path)
    with file_ops(tmp_path / "store", stop_after=1), contextlib.suppress(Interrupted):
        await asyncio.to_thread(upgrade, store_path(storage))
    gc.collect()
    edited = reopen("yaml", tmp_path)
    config = await edited.get_datasource(DS)
    assert config is not None
    await edited.save_datasource(config.model_copy(update={"description": "edited meanwhile"}))
    later = reopen("yaml", tmp_path)
    await later.save_dataset(_labelled_orders().model_copy(update={"name": "extra"}), _validate=False)
    kept = await reopen("yaml", tmp_path).get_datasource(DS)
    assert kept is not None
    assert kept.description == "edited meanwhile"


@pytest.mark.parametrize("kind", STORAGES)
async def test_display_name_is_the_display_label_and_label_a_categorization(tmp_path: Path, kind: str) -> None:
    storage = await store_with_datasource(kind, tmp_path, database=seeded_db(tmp_path))
    result = await import_osi(storage=storage, path=place_file(tmp_path, CATEGORIZED, name="sales"), data_source=DS)
    assert result.stored == ["sales"]
    await assert_reads_write_nothing(kind, tmp_path)
    fresh = reopen(kind, tmp_path)
    amount, qty = await field_of(fresh, "orders", "amount"), await field_of(fresh, "orders", "qty")
    assert (amount.label, (amount.meta or {}).get("osi_label")) == ("Sales Amount", "Finance")
    assert (qty.label, (qty.meta or {}).get("osi_label")) == (None, "Inventory")
    assert "Finance" in await mcp_text(fresh, "inspect", reference=f"{DS}.orders.amount", entity_type="field")
    assert "Inventory" in await mcp_text(fresh, "inspect", reference=f"{DS}.orders.qty", entity_type="field")
    resp = await su.run(fresh, {"population": "orders", "dimensions": ["orders.amount", "orders.qty"],
                                "metrics": ["count(*)"]})
    assert resp.attributes.dimensions["orders.amount"].label == "Sales Amount"
    assert getattr(resp.attributes.dimensions.get("orders.qty"), "label", None) is None
    orders = await fresh.get_dataset("orders", data_source=DS)
    assert orders is not None
    await fresh.save_dataset(orders)
    assert await reopen(kind, tmp_path).get_semantic_model_text("sales", DS) == CATEGORIZED
