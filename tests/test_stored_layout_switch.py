"""Spec: models/stored-format (Each Ossie construct is stored as Ossie defines it: the new constructs and the core
``hidden`` and display label; A model's layout is switched explicitly)."""

from __future__ import annotations

import asyncio
import contextlib
import threading
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import duckdb
import pytest
import yaml
from fastapi.testclient import TestClient
from httpx import ASGITransport, AsyncClient

from slayer.api.server import create_app
from slayer.client.slayer_client import SlayerClient
from slayer.core import slayer_extension as ext
from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasetMetric, DatasourceConfig
from slayer.core.ossie_expression import OSIExpression
from slayer.osi.exporter import export_osi
from slayer.osi.importer import import_osi
from slayer.sql.ossie_dialects import expression_digest
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_conn import transaction
from slayer.storage.upgrade import upgrade_store
from tests._cli_inprocess import run_cli_in_process
from tests._dataset_access_fixtures import mcp_text
from tests._dev2243_fixtures import SALES, store_document
from tests._engine_helpers import owned_query_engine
from tests._stored_format_fixtures import (
    DS, STORAGES, Interrupted, dataset_documents, dataset_file, entry_names, file_ops, folder, inline, make_storage,
    model_documents, model_file, parse, refs, reopen, slayer_entry, snapshot, sqlite_path, store_with_datasource,
    stored_dataset, table_dataset, texts, validate_dataset_document, validate_document, validate_split_model,
)

RACE_ROUNDS = 8
#: The model-level text of ``SALES`` a layout switch does not touch.
SALES_HEAD = SALES.split("datasets:")[0]
SALES_TAIL = SALES[SALES.index("relationships:"):]


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
async def resolved(storage: StorageBackend, name: str) -> dict[str, Any]:
    """Model ``name`` as its stored text resolves."""
    found = await storage.semantic_model_document(name, data_source=DS)
    assert found is not None, name
    return found[1]


def overwrite(kind: str, base: Path, *, file: str, text: str) -> None:
    """A hand edit of stored document ``file``."""
    if kind == "yaml":
        (folder(base) / file).write_text(text, encoding="utf-8")
        return
    with transaction(str(sqlite_path(base))) as con:
        con.execute("UPDATE documents SET text = ? WHERE data_source = ? AND file_name = ?", (text, DS, file))


def stamped(data: dict[str, Any], *, core: dict[str, Any]) -> dict[str, Any]:
    """``data`` as an earlier build wrote it, fingerprinted over the entity's core ``expression``."""
    return {**data, "fingerprint": ext.fingerprint(ext.decode(data), ossie=expression_digest(
        OSIExpression.model_validate(core)))}


def member(entity: dict[str, Any], key: str, name: str) -> dict[str, Any]:
    [hit] = [m for m in entity.get(key) or [] if m["name"] == name]
    return hit


async def split_sales(kind: str, base: Path) -> StorageBackend:
    """Model ``sales`` split, referencing ``orders`` then ``customers``."""
    storage = await store_with_datasource(kind, base)
    for name in ("orders", "customers"):
        await storage.save_dataset(table_dataset(name), _validate=False)
    await storage.create_semantic_model(data_source=DS, name="sales", datasets=["orders", "customers"])
    assert refs(model_documents(kind, base)["sales"]) == [dataset_file(kind, base, "orders"),
                                                         dataset_file(kind, base, "customers")]
    return storage


async def flat_sales(kind: str, base: Path) -> StorageBackend:
    """Model ``sales`` stored as the flat text ``SALES``."""
    storage = await store_with_datasource(kind, base)
    await store_document(storage, SALES)
    return storage


async def edit_layout(storage: StorageBackend, name: str, layout: str) -> None:
    await storage.edit_semantic_model(name, data_source=DS, layout=layout)  # type: ignore[call-arg]


# --------------------------------------------------------------------------- #
# New constructs survive a round trip
# --------------------------------------------------------------------------- #
CONSTRUCTS_DOC: dict[str, Any] = {
    "version": "0.3.0.dev0", "name": "sales",
    "datasets": [
        {"name": "orders", "source": "orders", "primary_key": ["order_id"], "fields": [
            {"name": "order_id", "expression": {"sql": "order_id"}, "datatype": "String", "label": "Finance"},
            {"name": "amount", "expression": {"sql": "amount"}, "datatype": "Float", "display_name": "Sales Amount",
             "extended_metadata": {"group_labels": ["Revenue"], "hidden": True, "default_aggregation": "sum"}},
            {"name": "ordered_on", "expression": {"sql": "ordered_on"}, "datatype": "Date",
             "extended_metadata": {"default_time_granularity": "month"}},
            {"name": "quarter", "datatype": "Float", "expression": {"nonportable_dialects": [
                {"dialect": "OSSIE_SQL_2026", "expression": "amount / 4"}]}},
        ], "metrics": [
            {"name": "revenue", "expression": {"sql": "SUM(amount)"}, "display_name": "Revenue",
             "extended_metadata": {"group_labels": ["Revenue"], "hidden": False,
                                   "desired_direction": "higher_is_better"}},
        ]},
        {"name": "eu_customers", "source": {"kind": "table", "identifier": ["main", "eu.customers"]},
         "primary_key": ["customer_id"],
         "fields": [{"name": "customer_id", "expression": {"sql": "customer_id"}, "datatype": "String"}]},
    ],
    "metrics": [{"name": "total", "expression": {"sql": "SUM(orders.amount)"}, "display_name": "Total",
                 "extended_metadata": {"desired_direction": "neutral", "hidden": True}}],
}

Getter = Callable[[dict[str, Any]], Any]


def _ds(doc: dict[str, Any], name: str) -> dict[str, Any]:
    return member(doc, "datasets", name)


NEW_CONSTRUCTS: list[tuple[str, Getter]] = [
    ("ossie-sql-2026-entry", lambda d: member(_ds(d, "orders"), "fields", "quarter")["expression"]),
    ("field-label", lambda d: member(_ds(d, "orders"), "fields", "order_id").get("label")),
    ("structured-source-with-a-dot", lambda d: _ds(d, "eu_customers")["source"]),
    ("field-display-name", lambda d: member(_ds(d, "orders"), "fields", "amount").get("display_name")),
    ("field-extended-metadata", lambda d: member(_ds(d, "orders"), "fields", "amount").get("extended_metadata")),
    ("time-field-extended-metadata",
     lambda d: member(_ds(d, "orders"), "fields", "ordered_on").get("extended_metadata")),
    ("metric-display-name", lambda d: member(_ds(d, "orders"), "metrics", "revenue").get("display_name")),
    ("metric-extended-metadata", lambda d: member(_ds(d, "orders"), "metrics", "revenue").get("extended_metadata")),
    ("model-metric-display-name", lambda d: member(d, "metrics", "total").get("display_name")),
    ("model-metric-extended-metadata", lambda d: member(d, "metrics", "total").get("extended_metadata")),
]


def _seed(db: Path) -> None:
    with contextlib.closing(duckdb.connect(str(db))) as con:
        con.execute("CREATE TABLE orders (order_id VARCHAR, amount DOUBLE, ordered_on DATE)")
        con.execute('CREATE TABLE "eu.customers" (customer_id VARCHAR)')


def _view(kind: str, base: Path) -> dict[str, Any]:
    doc = model_documents(kind, base)["sales"]
    return {**doc, "datasets": [stored_dataset(kind, base, e["name"]) for e in doc["datasets"]]}


async def _construct_flow(kind: str, base: Path) -> dict[str, dict[str, Any]]:
    db = base / "seed.duckdb"
    _seed(db)
    storage = make_storage(kind, base)
    source = base / "import.yaml"
    source.write_text(yaml.safe_dump(CONSTRUCTS_DOC, sort_keys=False), encoding="utf-8")
    async with owned_query_engine(storage=storage, datasources=[
            DatasourceConfig(name=DS, type="duckdb", database=str(db))]) as engine:
        result = await import_osi(storage=storage, path=source, data_source=DS, engine=engine)
        assert result.refused == [], result.refused
        imported = _view(kind, base)
        for name in ("orders", "eu_customers"):
            loaded = await reopen(kind, base).get_dataset(name, data_source=DS)
            assert loaded is not None, name
            await storage.save_dataset(loaded)
        orders = await storage.get_dataset("orders", data_source=DS)
        assert orders is not None
        await storage.save_dataset(orders.model_copy(update={"description": "Edited."}))
        saved = _view(kind, base)
        exported = (await export_osi(engine=engine, datasource=DS)).document
    return {"imported": imported, "saved": saved, "exported": exported}


_FLOWS: dict[str, dict[str, dict[str, Any]] | BaseException] = {}


@pytest.fixture(scope="module")
def construct_root(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return tmp_path_factory.mktemp("new_construct_flows")


def construct_flow(kind: str, root: Path) -> dict[str, dict[str, Any]]:
    """The cached run for ``kind``; its failure re-raised in every test that reads it."""
    if kind not in _FLOWS:
        base = root / kind
        base.mkdir()
        try:
            _FLOWS[kind] = asyncio.run(_construct_flow(kind, base))
        except Exception as exc:  # noqa: BLE001 — re-raised per test
            _FLOWS[kind] = exc
    run = _FLOWS[kind]
    if isinstance(run, BaseException):
        raise run
    return run


@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize(("construct", "get"), NEW_CONSTRUCTS, ids=[c for c, _ in NEW_CONSTRUCTS])
def test_a_new_construct_survives_a_round_trip(construct_root: Path, kind: str, construct: str, get: Getter) -> None:
    """Spec scenario: Constructs survive a round trip."""
    run = construct_flow(kind, construct_root)
    expected = get(CONSTRUCTS_DOC)
    for step in ("imported", "saved", "exported"):
        assert get(run[step]) == expected, f"{construct} after {step}"


@pytest.mark.parametrize("kind", STORAGES)
def test_the_round_tripped_export_validates(construct_root: Path, kind: str) -> None:
    validate_document(construct_flow(kind, construct_root)["exported"])


# --------------------------------------------------------------------------- #
# A payload's hidden flag and metric label move to core on save
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize("version", [3, 4], ids=["released-v3", "pre-release-v4"])
async def test_a_payloads_hidden_flag_moves_to_core_on_save(tmp_path: Path, kind: str, version: int) -> None:
    """Spec scenario: A released field's hidden flag moves to core on save."""
    storage = await store_with_datasource(kind, tmp_path)
    await storage.save_dataset(table_dataset("orders", fields=["id", "amount"]), _validate=False)
    file = dataset_file(kind, tmp_path, "orders")
    doc = parse(texts(kind, tmp_path)[file])
    amount = member(doc["dataset"], "fields", "amount")
    amount.pop("extended_metadata", None)
    amount["nonportable_extensions"] = [{"vendor_name": "SLAYER", "data": stamped(
        {"version": version, "kind": "field", "entity": "amount", "field": {"hidden": True}},
        core=amount["expression"])}]
    overwrite(kind, tmp_path, file=file, text=yaml.safe_dump(doc, sort_keys=False))

    loaded = await reopen(kind, tmp_path).get_dataset("orders", data_source=DS)
    assert loaded is not None
    assert {f.name: f.hidden for f in loaded.fields}["amount"] is True
    fields = [f.model_copy(update={"description": "Amount."}) if f.name == "amount" else f for f in loaded.fields]
    await reopen(kind, tmp_path).save_dataset(loaded.model_copy(update={"fields": fields}), _validate=False)

    stored = member(stored_dataset(kind, tmp_path, "orders"), "fields", "amount")
    assert stored.get("extended_metadata") == {"hidden": True}
    assert "hidden" not in ((slayer_entry(stored) or {}).get("field") or {})


@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize("version", [3, 4], ids=["released-v3", "pre-release-v4"])
async def test_a_payloads_metric_label_moves_to_core_on_save(tmp_path: Path, kind: str, version: int) -> None:
    storage = await store_with_datasource(kind, tmp_path)
    dataset = table_dataset("orders").model_copy(update={
        "fields": [DatasetField(name="id"), DatasetField(name="amount", datatype=DataType.FLOAT)],
        "metrics": [DatasetMetric(name="total", expression="SUM(amount)")]})
    await storage.save_dataset(dataset, _validate=False)
    file = dataset_file(kind, tmp_path, "orders")
    doc = parse(texts(kind, tmp_path)[file])
    total = member(doc["dataset"], "metrics", "total")
    total.pop("display_name", None)
    total["nonportable_extensions"] = [{"vendor_name": "SLAYER", "data": stamped(
        {"version": version, "kind": "metric", "entity": "total", "dataset": "orders",
         "metric": {"name": "total", "expression": "SUM(amount)", "label": "Total revenue"}},
        core=total["expression"])}]
    overwrite(kind, tmp_path, file=file, text=yaml.safe_dump(doc, sort_keys=False))

    loaded = await reopen(kind, tmp_path).get_dataset("orders", data_source=DS)
    assert loaded is not None
    assert {m.name: m.label for m in loaded.metrics}["total"] == "Total revenue"
    metrics = [m.model_copy(update={"description": "Gross."}) for m in loaded.metrics]
    await reopen(kind, tmp_path).save_dataset(loaded.model_copy(update={"metrics": metrics}), _validate=False)

    stored = member(stored_dataset(kind, tmp_path, "orders"), "metrics", "total")
    assert stored.get("display_name") == "Total revenue"
    payload_metric = (slayer_entry(stored) or {}).get("metric") or {}
    assert "label" not in payload_metric


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_tool_set_hidden_field_and_metric_label_are_stored_in_core(tmp_path: Path, kind: str) -> None:
    storage = await store_with_datasource(kind, tmp_path)
    dataset = table_dataset("orders", fields=["id"]).model_copy(update={
        "fields": [DatasetField(name="id"), DatasetField(name="ssn", hidden=True)],
        "metrics": [DatasetMetric(name="total", expression="COUNT(*)", label="Orders")]})
    await storage.save_dataset(dataset, _validate=False)
    stored = stored_dataset(kind, tmp_path, "orders")
    ssn, total = member(stored, "fields", "ssn"), member(stored, "metrics", "total")
    assert ssn.get("extended_metadata") == {"hidden": True}
    assert "hidden" not in ((slayer_entry(ssn) or {}).get("field") or {})
    assert total.get("display_name") == "Orders"
    assert "label" not in ((slayer_entry(total) or {}).get("metric") or {})


# --------------------------------------------------------------------------- #
# A model's layout is switched explicitly
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_a_split_model_switched_to_flat(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A split model switched to flat."""
    storage = await split_sales(kind, tmp_path)
    before = await resolved(storage, "sales")
    await edit_layout(storage, "sales", "flat")
    doc = model_documents(kind, tmp_path)["sales"]
    assert model_file(kind, tmp_path, "sales") == "sales.semantic_model.yaml"
    assert (inline(doc), refs(doc)) == (["orders", "customers"], [])
    assert dataset_documents(kind, tmp_path) == {}
    assert await resolved(reopen(kind, tmp_path), "sales") == before


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_flat_model_switched_to_split_and_back(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A flat model switched to split and back."""
    storage = await flat_sales(kind, tmp_path)
    original = await resolved(storage, "sales")

    await edit_layout(storage, "sales", "split")
    doc = model_documents(kind, tmp_path)["sales"]
    assert inline(doc) == []
    assert entry_names(doc) == ["orders", "customers"]
    assert refs(doc) == ["orders.dataset.yaml", "customers.dataset.yaml"]
    validate_split_model(doc)
    for dataset_doc in dataset_documents(kind, tmp_path).values():
        validate_dataset_document(dataset_doc)
    assert await resolved(reopen(kind, tmp_path), "sales") == original

    await edit_layout(storage, "sales", "flat")
    doc = model_documents(kind, tmp_path)["sales"]
    assert (inline(doc), refs(doc)) == (["orders", "customers"], [])
    assert dataset_documents(kind, tmp_path) == {}
    assert await resolved(reopen(kind, tmp_path), "sales") == original


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_switch_keeps_the_text_it_does_not_touch(tmp_path: Path, kind: str) -> None:
    storage = await flat_sales(kind, tmp_path)
    await edit_layout(storage, "sales", "split")
    text = texts(kind, tmp_path)[model_file(kind, tmp_path, "sales")]
    head = SALES_HEAD + "datasets:"
    assert text.startswith(head)
    assert text.endswith(SALES_TAIL)
    block = text[len(head):len(text) - len(SALES_TAIL)]
    assert yaml.safe_load("datasets:" + block) == {"datasets": [
        {"name": "orders", "iri": "orders.dataset.yaml"}, {"name": "customers", "iri": "customers.dataset.yaml"}]}


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_mixed_model_switched_to_split(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A mixed model switched to split."""
    storage = await store_with_datasource(kind, tmp_path)
    await storage.save_dataset(table_dataset("customers"), _validate=False)
    orders = yaml.safe_load(SALES)["datasets"][0]
    await store_document(storage, yaml.safe_dump({"version": "0.3.0.dev0", "name": "sales", "datasets": [orders]},
                                                 sort_keys=False))
    await storage.edit_semantic_model("sales", data_source=DS, add_datasets=["customers"])
    doc = model_documents(kind, tmp_path)["sales"]
    assert (inline(doc), refs(doc)) == (["orders"], [dataset_file(kind, tmp_path, "customers")])
    before = await resolved(storage, "sales")

    await edit_layout(storage, "sales", "split")
    doc = model_documents(kind, tmp_path)["sales"]
    assert inline(doc) == []
    assert entry_names(doc) == ["orders", "customers"]
    assert refs(doc) == [dataset_file(kind, tmp_path, "orders"), dataset_file(kind, tmp_path, "customers")]
    assert await resolved(reopen(kind, tmp_path), "sales") == before


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_mixed_model_switched_to_flat(tmp_path: Path, kind: str) -> None:
    storage = await store_with_datasource(kind, tmp_path)
    await storage.save_dataset(table_dataset("customers"), _validate=False)
    orders = yaml.safe_load(SALES)["datasets"][0]
    await store_document(storage, yaml.safe_dump({"version": "0.3.0.dev0", "name": "sales", "datasets": [orders]},
                                                 sort_keys=False))
    await storage.edit_semantic_model("sales", data_source=DS, add_datasets=["customers"])
    before = await resolved(storage, "sales")
    await edit_layout(storage, "sales", "flat")
    doc = model_documents(kind, tmp_path)["sales"]
    assert (inline(doc), refs(doc)) == (["orders", "customers"], [])
    assert dataset_documents(kind, tmp_path) == {}
    assert await resolved(reopen(kind, tmp_path), "sales") == before


@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize("layout", ["flat", "split"])
async def test_a_model_already_in_the_layout_is_left_unchanged(tmp_path: Path, kind: str, layout: str) -> None:
    storage = await (flat_sales if layout == "flat" else split_sales)(kind, tmp_path)
    before = texts(kind, tmp_path)
    await edit_layout(storage, "sales", layout)
    assert texts(kind, tmp_path) == before


@pytest.mark.parametrize("kind", STORAGES)
async def test_the_datasource_model_switched_to_flat(tmp_path: Path, kind: str) -> None:
    """Spec scenario: The datasource model switched to flat."""
    storage = await store_with_datasource(kind, tmp_path)
    for name in ("orders", "customers"):
        await storage.save_dataset(table_dataset(name), _validate=False)
    before = await resolved(storage, DS)
    await edit_layout(storage, DS, "flat")
    doc = model_documents(kind, tmp_path)[DS]
    assert model_file(kind, tmp_path, DS) == f"{DS}.semantic_model.yaml"
    assert (inline(doc), refs(doc)) == (["orders", "customers"], [])
    assert dataset_documents(kind, tmp_path) == {}
    assert await resolved(reopen(kind, tmp_path), DS) == before

    await mcp_text(reopen(kind, tmp_path), "create_dataset", name="returns", sql_table="returns", data_source=DS,
                   fields=[{"name": "return_id", "datatype": "String"}])
    doc = model_documents(kind, tmp_path)[DS]
    assert (inline(doc), refs(doc)) == (["orders", "customers", "returns"], [])
    assert dataset_documents(kind, tmp_path) == {}


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_dataset_added_after_a_switch_to_split_is_a_dataset_document(tmp_path: Path, kind: str) -> None:
    storage = await flat_sales(kind, tmp_path)
    await edit_layout(storage, "sales", "split")
    await storage.save_dataset(table_dataset("returns").model_copy(update={"semantic_model": "sales"}),
                               _validate=False)
    doc = model_documents(kind, tmp_path)["sales"]
    assert inline(doc) == []
    assert refs(doc)[-1] == dataset_file(kind, tmp_path, "returns")


async def test_an_unknown_layout_is_refused(tmp_path: Path) -> None:
    storage = await flat_sales("yaml", tmp_path)
    before = texts("yaml", tmp_path)
    with pytest.raises(ValueError, match="layout"):
        await edit_layout(storage, "sales", "nested")
    assert texts("yaml", tmp_path) == before


# --------------------------------------------------------------------------- #
# An interrupted switch recovers; concurrent writers
# --------------------------------------------------------------------------- #
async def _count_switch_ops(base: Path) -> int:
    storage = await flat_sales("yaml", base)
    with file_ops(folder(base)) as seen:
        await edit_layout(storage, "sales", "split")
    return len(seen)


async def test_a_switch_interrupted_mid_write_recovers(tmp_path: Path) -> None:
    """Spec scenario: A switch interrupted mid-write recovers."""
    total = await _count_switch_ops(tmp_path / "count")
    assert total >= 3
    for n in range(1, total):
        base = tmp_path / str(n)
        storage = await flat_sales("yaml", base)
        original = await resolved(storage, "sales")
        with file_ops(folder(base), stop_after=n), pytest.raises(Interrupted):
            await edit_layout(storage, "sales", "split")
        files = snapshot(base)
        reader = reopen("yaml", base)
        assert await resolved(reader, "sales") == original, f"after {n} of {total} file writes"
        assert refs(parse(await reader.get_semantic_model_text("sales", data_source=DS) or "")) == [
            "orders.dataset.yaml", "customers.dataset.yaml"]
        assert snapshot(base) == files, "a load wrote"
        await reopen("yaml", base).save_dataset(table_dataset("extra"), _validate=False)
        doc = model_documents("yaml", base)["sales"]
        assert (inline(doc), refs(doc)) == ([], ["orders.dataset.yaml", "customers.dataset.yaml"])
        assert await resolved(reopen("yaml", base), "sales") == original


async def test_a_dry_run_upgrade_leaves_a_pending_write_pending(tmp_path: Path) -> None:
    storage = await flat_sales("yaml", tmp_path)
    with file_ops(folder(tmp_path), stop_after=1), pytest.raises(Interrupted):
        await edit_layout(storage, "sales", "split")
    files = snapshot(tmp_path)
    await upgrade_store(reopen("yaml", tmp_path), dry_run=True)
    assert snapshot(tmp_path) == files


def race(*writes: Callable[[], Awaitable[None]]) -> list[BaseException]:
    """Run ``writes`` at once, each in its own thread and event loop; the errors they raised."""
    barrier = threading.Barrier(len(writes))
    errors: list[BaseException] = []

    def run(write: Callable[[], Awaitable[None]]) -> None:
        barrier.wait()
        try:
            asyncio.run(write())  # type: ignore[arg-type]
        except BaseException as exc:  # noqa: BLE001 — reported by the test
            errors.append(exc)

    threads = [threading.Thread(target=run, args=(w,)) for w in writes]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return errors


def switcher(kind: str, base: Path, layout: str) -> Callable[[], Awaitable[None]]:
    async def switch() -> None:
        await edit_layout(reopen(kind, base), "sales", layout)
    return switch


def adder(kind: str, base: Path, name: str) -> Callable[[], Awaitable[None]]:
    async def add() -> None:
        await reopen(kind, base).save_dataset(table_dataset(name).model_copy(update={"semantic_model": "sales"}),
                                              _validate=False)
    return add


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_switch_and_a_concurrent_save_lose_nothing(tmp_path: Path, kind: str) -> None:
    for i in range(RACE_ROUNDS):
        base = tmp_path / str(i)
        base.mkdir()
        await flat_sales(kind, base)
        assert race(switcher(kind, base, "split"), adder(kind, base, "returns")) == []
        doc = model_documents(kind, base)["sales"]
        assert inline(doc) == []
        assert sorted(entry_names(doc)) == ["customers", "orders", "returns"]
        assert sorted(d["dataset"]["name"] for d in dataset_documents(kind, base).values()) == [
            "customers", "orders", "returns"]


@pytest.mark.parametrize("kind", STORAGES)
async def test_two_concurrent_switches_leave_one_whole_layout(tmp_path: Path, kind: str) -> None:
    for i in range(RACE_ROUNDS):
        base = tmp_path / str(i)
        base.mkdir()
        original = await resolved(await flat_sales(kind, base), "sales")
        assert race(switcher(kind, base, "split"), switcher(kind, base, "flat")) == []
        doc = model_documents(kind, base)["sales"]
        assert (inline(doc), refs(doc)) in ((["orders", "customers"], []),
                                            ([], ["orders.dataset.yaml", "customers.dataset.yaml"]))
        assert bool(dataset_documents(kind, base)) == bool(refs(doc))
        assert await resolved(reopen(kind, base), "sales") == original


# --------------------------------------------------------------------------- #
# Every surface accepts layout
# --------------------------------------------------------------------------- #
async def _two_standalone(kind: str, base: Path) -> StorageBackend:
    storage = await store_with_datasource(kind, base)
    for name in ("orders", "customers"):
        await storage.save_dataset(table_dataset(name), _validate=False)
    return storage


def _is_flat(kind: str, base: Path, name: str = "sales") -> bool:
    doc = model_documents(kind, base)[name]
    return refs(doc) == [] and inline(doc) == ["orders", "customers"]


def _is_split(kind: str, base: Path, name: str = "sales") -> bool:
    doc = model_documents(kind, base)[name]
    return inline(doc) == [] and entry_names(doc) == ["orders", "customers"]


async def test_python_create_takes_a_layout(tmp_path: Path) -> None:
    storage = await _two_standalone("yaml", tmp_path / "a")
    await storage.create_semantic_model(data_source=DS, name="sales", datasets=["orders", "customers"],
                                        layout="flat")  # type: ignore[call-arg]
    assert _is_flat("yaml", tmp_path / "a")
    storage = await store_with_datasource("yaml", tmp_path / "b")
    await storage.create_semantic_model(data_source=DS, content=SALES, layout="split")  # type: ignore[call-arg]
    assert _is_split("yaml", tmp_path / "b")


async def test_mcp_create_and_edit_take_a_layout(tmp_path: Path) -> None:
    storage = await _two_standalone("yaml", tmp_path)
    reply = await mcp_text(storage, "create_semantic_model", name="sales", data_source=DS,
                           datasets=["orders", "customers"], layout="flat")
    assert "created" in reply, reply
    assert _is_flat("yaml", tmp_path)
    reply = await mcp_text(storage, "edit_semantic_model", name="sales", data_source=DS, layout="split")
    assert "edited" in reply, reply
    assert _is_split("yaml", tmp_path)


async def test_rest_create_and_edit_take_a_layout(tmp_path: Path) -> None:
    storage = await _two_standalone("yaml", tmp_path)
    async with AsyncClient(transport=ASGITransport(app=create_app(storage=storage)), base_url="http://t") as client:
        created = await client.post("/semantic-models", json={"data_source": DS, "name": "sales",
                                                              "datasets": ["orders", "customers"], "layout": "flat"})
        assert created.status_code == 200, created.text
        assert _is_flat("yaml", tmp_path)
        edited = await client.patch(f"/semantic-models/{DS}/sales", json={"layout": "split"})
        assert edited.status_code == 200, edited.text
        assert _is_split("yaml", tmp_path)


async def test_rest_replace_takes_a_layout(tmp_path: Path) -> None:
    storage = await store_with_datasource("yaml", tmp_path)
    async with AsyncClient(transport=ASGITransport(app=create_app(storage=storage)), base_url="http://t") as client:
        replaced = await client.put(f"/semantic-models/{DS}/sales", json={"content": SALES, "layout": "split"})
        assert replaced.status_code == 200, replaced.text
    assert _is_split("yaml", tmp_path)


async def test_rest_edit_of_an_unknown_model_is_not_found(tmp_path: Path) -> None:
    storage = await store_with_datasource("yaml", tmp_path)
    async with AsyncClient(transport=ASGITransport(app=create_app(storage=storage)), base_url="http://t") as client:
        edited = await client.patch(f"/semantic-models/{DS}/nowhere", json={"layout": "split"})
    assert edited.status_code == 404, edited.text


async def test_the_cli_edit_takes_a_layout(tmp_path: Path) -> None:
    storage = await _two_standalone("yaml", tmp_path)
    await storage.create_semantic_model(data_source=DS, name="sales", datasets=["orders", "customers"])
    done = run_cli_in_process(["semantic-models", "edit", "sales", "--datasource", DS, "--layout", "flat",
                               "--storage", str(tmp_path / "store")])
    assert done.returncode == 0, done.stderr
    assert _is_flat("yaml", tmp_path)


def _http_client(storage: StorageBackend, monkeypatch: pytest.MonkeyPatch) -> SlayerClient:
    """A remote ``SlayerClient`` whose transports post to an in-process app over ``storage``."""
    server = TestClient(create_app(storage=storage))

    async def via_app(*, method: str, path: str, json: dict | None = None, params: dict | None = None) -> Any:  # NOSONAR(S7503) — matches the awaited transport
        resp = server.request(method, path, json=json, params=params)
        resp.raise_for_status()
        return resp.json()

    client = SlayerClient(url="http://testserver")
    monkeypatch.setattr(client, "_request", via_app)
    return client


@pytest.mark.parametrize("mode", ["local", "http"])
async def test_the_client_create_and_edit_take_a_layout(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                        mode: str) -> None:
    storage = await _two_standalone("yaml", tmp_path)
    client = SlayerClient(storage=storage) if mode == "local" else _http_client(storage, monkeypatch)
    await client.create_semantic_model(data_source=DS, name="sales", datasets=["orders", "customers"],
                                       layout="flat")  # type: ignore[call-arg]
    assert _is_flat("yaml", tmp_path)
    await client.edit_semantic_model("sales", data_source=DS, layout="split")  # type: ignore[attr-defined]
    assert _is_split("yaml", tmp_path)
