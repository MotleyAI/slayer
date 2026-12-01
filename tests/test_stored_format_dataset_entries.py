"""Spec: models/stored-format — a dataset reference is an entry of ``datasets``, resolved in place; a document stored
with ``dataset_refs`` still reads. models/semantic-model-documents — a text holding ``dataset_refs`` is refused."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from pathlib import Path
from typing import Any

import jsonschema
import pytest
import yaml

from slayer.core.errors import SlayerError
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.osi.exporter import export_osi
from slayer.osi.importer import import_osi
from slayer.storage.access_filtered import AccessFilteredStorage
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_conn import transaction
from slayer.storage.stored_layout import JOURNAL, FolderWrite, journal_text
from tests._cli_inprocess import run_cli_in_process
from tests._dev2243_fixtures import SALES, document_engine, store_document
from tests._dev2277_fixtures import returns_dataset
from tests._storage_upgrade_cli import store_path, upgrade
from tests._stored_format_fixtures import (
    DS, STORAGES, dataset_documents, dataset_file, entry_names, folder, inline, messages, model_documents, model_file,
    recorded, reference, refs, reopen, snapshot, sqlite_path, store_with_datasource, table_dataset, texts,
    upgrade_warning_names, validate_split_model, writes_no_dataset_refs,
)
from tests.test_stored_format_recovery import dataset_doc, failed, flat_model, place
from tests.test_stored_format_upgrade import _returns, legacy_gone, legacy_store

VERSION = "0.3.0.dev0"
MODEL_FILE = "sales.semantic_model.yaml"


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def entry(name: str, **extra: Any) -> dict[str, Any]:
    """An inline dataset."""
    return {**yaml.safe_load(dataset_doc(name))["dataset"], **extra}


def model_text(name: str, *, datasets: Sequence[dict[str, Any]], **extra: Any) -> str:
    return yaml.safe_dump({"version": VERSION, "name": name, **extra, "datasets": list(datasets)}, sort_keys=False)


def old_shape_text(name: str, *, datasets: Sequence[dict[str, Any]] = (), refs: Sequence[str]) -> str:
    """A model document as stored before references became ``datasets`` entries."""
    doc: dict[str, Any] = {"version": VERSION, "name": name}
    if datasets:
        doc["datasets"] = list(datasets)
    doc["dataset_refs"] = [reference(n) for n in refs]
    return yaml.safe_dump(doc, sort_keys=False)


def put(kind: str, base: Path, files: dict[str, str], *, data_source: str = DS) -> None:
    """Write ``files`` over the stored documents of ``data_source``, bypassing the store."""
    if kind == "yaml":
        root = folder(base, data_source=data_source)
        root.mkdir(parents=True, exist_ok=True)
        for name, text in files.items():
            (root / name).write_text(text, encoding="utf-8")
        return
    with transaction(sqlite_path(base)) as con:
        for name, text in files.items():
            con.execute("DELETE FROM documents WHERE data_source = ? AND file_name = ?", (data_source, name))
            con.execute("INSERT INTO documents (data_source, file_name, text) VALUES (?, ?, ?)",
                        (data_source, name, text))


def to_old_shape(kind: str, base: Path, model: str, *, data_source: str = DS) -> None:
    """Rewrite stored model document ``model`` with its references under ``dataset_refs``."""
    doc = model_documents(kind, base, data_source=data_source)[model]
    entries = doc.get("datasets") or []
    listed = [*(doc.get("dataset_refs") or []), *(e for e in entries if "iri" in e)]
    out = {k: v for k, v in doc.items() if k not in ("datasets", "dataset_refs")}
    if kept := [e for e in entries if "iri" not in e]:
        out["datasets"] = kept
    out["dataset_refs"] = listed
    put(kind, base, {model_file(kind, base, model, data_source=data_source): yaml.safe_dump(out, sort_keys=False)},
        data_source=data_source)


async def interleaved(kind: str, base: Path) -> StorageBackend:
    """Model ``sales``: inline ``a``, a reference to ``b``, inline ``c``, a reference to ``d``."""
    storage = await store_with_datasource(kind, base)
    place(kind, base, {
        MODEL_FILE: model_text("sales", datasets=[entry("a"), reference("b"), entry("c"), reference("d")]),
        "b.dataset.yaml": dataset_doc("b"), "d.dataset.yaml": dataset_doc("d")})
    return storage


async def old_shape(kind: str, base: Path) -> StorageBackend:
    """Model ``sales`` stored in the old shape: inline ``stores``, then ``dataset_refs`` to ``orders``, ``customers``."""
    storage = await store_with_datasource(kind, base)
    place(kind, base, {
        MODEL_FILE: old_shape_text("sales", datasets=[entry("stores")], refs=["orders", "customers"]),
        "orders.dataset.yaml": dataset_doc("orders"), "customers.dataset.yaml": dataset_doc("customers")})
    return storage


async def read_order(storage: StorageBackend, model: str = "sales", *, data_source: str = DS) -> list[str]:
    """The dataset names of ``model`` as resolved."""
    found = await storage.semantic_model_document(model, data_source=data_source)
    assert found is not None, model
    return [d["name"] for d in found[1]["datasets"]]


async def describe(storage: StorageBackend, name: str) -> None:
    dataset = await storage.get_dataset(name, data_source=DS)
    assert dataset is not None, name
    await storage.save_dataset(dataset.model_copy(update={"description": f"Edited {name}."}), _validate=False)


def stored(kind: str, base: Path, model: str = "sales") -> dict[str, Any]:
    return model_documents(kind, base)[model]


# --------------------------------------------------------------------------- #
# A dataset keeps its position in a model's datasets
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_references_resolve_in_place(tmp_path: Path, kind: str) -> None:
    storage = await interleaved(kind, tmp_path)
    loaded, errs = await storage.load_datasets(data_source=DS)
    assert errs == []
    assert {d.name for d in loaded} == {"a", "b", "c", "d"}
    assert await read_order(storage) == ["a", "b", "c", "d"]


@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize("edited", ["c", "b"])
async def test_interleaved_datasets_round_trip(tmp_path: Path, kind: str, edited: str) -> None:
    """Spec scenario: Interleaved datasets round-trip."""
    storage = await interleaved(kind, tmp_path)
    await describe(storage, edited)
    assert await read_order(reopen(kind, tmp_path)) == ["a", "b", "c", "d"]
    doc = stored(kind, tmp_path)
    assert entry_names(doc) == ["a", "b", "c", "d"]
    assert inline(doc) == ["a", "c"]
    assert refs(doc) == ["b.dataset.yaml", "d.dataset.yaml"]
    assert "dataset_refs" not in doc
    described = await reopen(kind, tmp_path).get_dataset(edited, data_source=DS)
    assert described is not None
    assert described.description == f"Edited {edited}."


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_model_edit_keeps_the_order(tmp_path: Path, kind: str) -> None:
    storage = await interleaved(kind, tmp_path)
    await storage.edit_semantic_model("sales", data_source=DS, description="Edited.")
    doc = stored(kind, tmp_path)
    assert doc["description"] == "Edited."
    assert entry_names(doc) == ["a", "b", "c", "d"]
    assert inline(doc) == ["a", "c"]
    assert await read_order(reopen(kind, tmp_path)) == ["a", "b", "c", "d"]


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_dataset_leaving_keeps_the_others_in_place(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A dataset leaving keeps the others in place."""
    storage = await interleaved(kind, tmp_path)
    before = texts(kind, tmp_path)["b.dataset.yaml"]
    await storage.create_semantic_model(name="other", data_source=DS, datasets=["b"])
    assert entry_names(stored(kind, tmp_path)) == ["a", "c", "d"]
    assert await read_order(storage) == ["a", "c", "d"]
    assert stored(kind, tmp_path, "other")["datasets"] == [reference("b")]
    await storage.edit_semantic_model("sales", data_source=DS, add_datasets=["b"])
    doc = stored(kind, tmp_path)
    assert entry_names(doc) == ["a", "c", "d", "b"]
    assert inline(doc) == ["a", "c"]
    assert await read_order(reopen(kind, tmp_path)) == ["a", "c", "d", "b"]
    assert texts(kind, tmp_path)["b.dataset.yaml"] == before


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_dataset_added_to_a_split_model_is_appended(tmp_path: Path, kind: str) -> None:
    storage = await interleaved(kind, tmp_path)
    await storage.save_dataset(table_dataset("e", semantic_model="sales"), _validate=False)
    doc = stored(kind, tmp_path)
    assert entry_names(doc) == ["a", "b", "c", "d", "e"]
    assert doc["datasets"][-1] == reference("e", iri=dataset_file(kind, tmp_path, "e"))


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_replacement_takes_the_submitted_order(tmp_path: Path, kind: str) -> None:
    storage = await interleaved(kind, tmp_path)
    text = model_text("sales", datasets=[reference("d"), entry("c"), reference("b"), entry("a")])
    await storage.save_semantic_model_text(data_source=DS, name="sales", text=text)
    assert await storage.get_semantic_model_text("sales", data_source=DS) == text
    assert await read_order(reopen(kind, tmp_path)) == ["d", "c", "b", "a"]
    assert set(dataset_documents(kind, tmp_path)) == {"b.dataset.yaml", "d.dataset.yaml"}


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_replacement_dropping_a_reference_deletes_its_dataset_document(tmp_path: Path, kind: str) -> None:
    storage = await interleaved(kind, tmp_path)
    await storage.save_semantic_model_text(data_source=DS, name="sales", text=model_text(
        "sales", datasets=[entry("a"), reference("b"), entry("c")]))
    assert set(dataset_documents(kind, tmp_path)) == {"b.dataset.yaml"}
    assert await read_order(storage) == ["a", "b", "c"]


# --------------------------------------------------------------------------- #
# A model that does not resolve is isolated
# --------------------------------------------------------------------------- #
OTHER = flat_model("other", datasets=["customers"])
BROKEN_ENTRIES: dict[str, list[dict[str, Any]]] = {
    "no-name": [entry("stores"), {"iri": "orders.dataset.yaml"}],
    "empty-name": [entry("stores"), {"name": "", "iri": "orders.dataset.yaml"}],
    "extra-key": [entry("stores"), {**reference("orders"), "description": "Orders."}],
    "held-twice": [entry("orders"), reference("orders")],
}


@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize("case", list(BROKEN_ENTRIES))
async def test_a_broken_reference_entry_isolates_its_model(tmp_path: Path, kind: str, case: str) -> None:
    """Spec scenario: A reference without a name."""
    storage = await store_with_datasource(kind, tmp_path)
    place(kind, tmp_path, {MODEL_FILE: model_text("sales", datasets=BROKEN_ENTRIES[case]),
                           "orders.dataset.yaml": dataset_doc("orders"), "other.semantic_model.yaml": OTHER})
    loaded, errs = await storage.load_datasets(data_source=DS)
    assert {d.name for d in loaded} == {"customers"}
    cause = failed(errs, "semantic_model")["sales"]
    assert "does not resolve" in cause, cause
    assert "sales" in cause
    assert "dataset_refs" not in cause
    assert MODEL_FILE in cause, cause
    assert "orders.dataset.yaml" in cause, cause
    assert "other" not in failed(errs, "semantic_model")


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_stray_dataset_documents_warning_names_datasets(tmp_path: Path, kind: str) -> None:
    storage = await store_with_datasource(kind, tmp_path)
    place(kind, tmp_path, {f"{DS}.semantic_model.yaml": model_text(DS, datasets=[reference("orders")]),
                           "orders.dataset.yaml": dataset_doc("orders"), "draft.dataset.yaml": dataset_doc("draft")})
    with recorded() as record:
        loaded, errs = await storage.load_datasets(data_source=DS)
    assert errs == []
    assert {d.name for d in loaded} == {"orders"}
    [warning] = [m for m in messages(record) if "draft.dataset.yaml" in m]
    assert "datasets" in warning
    assert "dataset_refs" not in warning


# --------------------------------------------------------------------------- #
# A model document stored with dataset_refs still reads
# --------------------------------------------------------------------------- #
def stored_state(kind: str, base: Path) -> Any:
    return snapshot(base / "store") if kind == "yaml" else texts(kind, base)


@pytest.mark.parametrize("kind", STORAGES)
async def test_an_old_shape_document_loads(tmp_path: Path, kind: str) -> None:
    """Spec scenario: An old-shape document loads."""
    storage = await old_shape(kind, tmp_path)
    before = stored_state(kind, tmp_path)
    with recorded() as record:
        loaded, errs = await storage.load_datasets(data_source=DS)
        order = await read_order(storage)
        owners = [await storage.semantic_model_owner(n, data_source=DS) for n in ("stores", "orders", "customers")]
    assert errs == []
    assert {d.name for d in loaded} == {"stores", "orders", "customers"}
    assert order == ["stores", "orders", "customers"]
    assert owners == ["sales"] * 3
    assert upgrade_warning_names(record) == []
    assert not [m for m in messages(record) if "dataset_refs" in m]
    assert stored_state(kind, tmp_path) == before


@pytest.mark.parametrize("kind", STORAGES)
async def test_an_old_shape_document_resolves_but_fails_the_split_schema_until_saved(tmp_path: Path,
                                                                                     kind: str) -> None:
    storage = await old_shape(kind, tmp_path)
    assert await read_order(storage) == ["stores", "orders", "customers"]
    old = stored(kind, tmp_path)
    with pytest.raises(jsonschema.ValidationError):
        validate_split_model(old)
    await describe(storage, "orders")
    validate_split_model(stored(kind, tmp_path))


async def _edit_dataset(storage: StorageBackend) -> None:
    await describe(storage, "orders")


async def _edit_inline_dataset(storage: StorageBackend) -> None:
    await describe(storage, "stores")


async def _edit_model(storage: StorageBackend) -> None:
    await storage.edit_semantic_model("sales", data_source=DS, description="Edited.")


async def _move_out(storage: StorageBackend) -> None:
    await storage.create_semantic_model(name="other", data_source=DS, datasets=["customers"])


async def _add(storage: StorageBackend) -> None:
    await storage.save_dataset(table_dataset("returns", semantic_model="sales"), _validate=False)


REWRITES: dict[str, tuple[Callable[[StorageBackend], Awaitable[None]], list[str]]] = {
    "dataset-save": (_edit_dataset, ["stores", "orders", "customers"]),
    "inline-dataset-save": (_edit_inline_dataset, ["stores", "orders", "customers"]),
    "model-edit": (_edit_model, ["stores", "orders", "customers"]),
    "move": (_move_out, ["stores", "orders"]),
    "add": (_add, ["stores", "orders", "customers", "returns"]),
}


@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize("save", list(REWRITES))
async def test_the_next_save_rewrites_an_old_shape_document(tmp_path: Path, kind: str, save: str) -> None:
    """Spec scenario: The next save rewrites it."""
    act, order = REWRITES[save]
    storage = await old_shape(kind, tmp_path)
    await act(storage)
    doc = stored(kind, tmp_path)
    assert "dataset_refs" not in doc
    assert entry_names(doc) == order
    assert inline(doc) == ["stores"]
    assert refs(doc) == [dataset_file(kind, tmp_path, n) for n in order[1:]]
    validate_split_model(doc)
    assert await read_order(reopen(kind, tmp_path)) == order
    assert writes_no_dataset_refs(kind, tmp_path)


@pytest.mark.parametrize("kind", STORAGES)
async def test_the_upgrade_leaves_an_old_shape_store_as_it_is(tmp_path: Path, kind: str) -> None:
    storage = await old_shape(kind, tmp_path)
    before = stored_state(kind, tmp_path)
    for args in ((), ("--dry-run",)):
        result = await asyncio.to_thread(upgrade, store_path(storage), *args)
        assert result.code == 0, result
        assert "semantic model shop.sales: current" in result.out, result
        assert all(line.endswith(": current") for line in result.out.splitlines() if line.strip()), result
    assert stored_state(kind, tmp_path) == before
    assert "dataset_refs" in stored(kind, tmp_path)


@pytest.mark.parametrize("kind", STORAGES)
async def test_an_upgrade_adopting_into_an_old_shape_datasource_model_writes_the_new_shape(tmp_path: Path,
                                                                                           kind: str) -> None:
    storage = await legacy_store(kind, tmp_path, _returns())
    await storage.save_dataset(table_dataset("orders"), _validate=False)
    to_old_shape(kind, tmp_path, DS)
    assert "dataset_refs" in stored(kind, tmp_path, DS)
    result = await asyncio.to_thread(upgrade, store_path(reopen(kind, tmp_path)))
    assert result.code == 0, result
    doc = stored(kind, tmp_path, DS)
    assert "dataset_refs" not in doc
    assert doc["datasets"] == [reference("orders"), reference("returns")]
    validate_split_model(doc)
    assert legacy_gone(kind, tmp_path)


async def test_a_pending_journal_holding_an_old_shape_document_completes(tmp_path: Path) -> None:
    storage = await store_with_datasource("yaml", tmp_path)
    place("yaml", tmp_path, {MODEL_FILE: flat_model("sales", datasets=["stores"])})
    pending = FolderWrite(writes={"orders.dataset.yaml": dataset_doc("orders")}, model_writes={
        MODEL_FILE: old_shape_text("sales", datasets=[entry("stores")], refs=["orders"])})
    (folder(tmp_path) / JOURNAL).write_text(journal_text(pending), encoding="utf-8")
    before = snapshot(tmp_path / "store")
    with recorded() as record:
        assert await read_order(storage) == ["stores", "orders"]
    assert upgrade_warning_names(record) == []
    assert snapshot(tmp_path / "store") == before
    await describe(reopen("yaml", tmp_path), "orders")
    assert not (folder(tmp_path) / JOURNAL).exists()
    doc = stored("yaml", tmp_path)
    assert "dataset_refs" not in doc
    assert doc["datasets"][1:] == [reference("orders")]
    assert inline(doc) == ["stores"]
    assert await read_order(reopen("yaml", tmp_path)) == ["stores", "orders"]


# --------------------------------------------------------------------------- #
# A text holding dataset_refs is refused
# --------------------------------------------------------------------------- #
REFUSED = old_shape_text("sales", datasets=[entry("stores")], refs=["orders"])


async def _save_text(storage: StorageBackend, text: str) -> None:
    await storage.save_semantic_model_text(data_source=DS, name="sales", text=text)


async def _create(storage: StorageBackend, text: str) -> None:
    await storage.create_semantic_model(data_source=DS, content=text)


async def _create_mapping(storage: StorageBackend, text: str) -> None:
    await storage.create_semantic_model(data_source=DS, content=yaml.safe_load(text))


async def _adopt(storage: StorageBackend, text: str) -> None:
    await storage.adopt_semantic_model(data_source=DS, name="sales", text=text, replacing=[])


SURFACES = {"save-text": _save_text, "create": _create, "create-mapping": _create_mapping, "adopt": _adopt}


@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize("surface", list(SURFACES))
async def test_a_text_with_dataset_refs_is_refused(tmp_path: Path, kind: str, surface: str) -> None:
    """Spec scenario: A saved text with dataset_refs is refused."""
    storage = await store_with_datasource(kind, tmp_path)
    place(kind, tmp_path, {"orders.dataset.yaml": dataset_doc("orders")})
    before = texts(kind, tmp_path)
    with pytest.raises(SlayerError) as info:
        await SURFACES[surface](storage, REFUSED)
    assert "dataset_refs" in str(info.value)
    assert "datasets" in str(info.value).replace("dataset_refs", "")
    assert texts(kind, tmp_path) == before


@pytest.mark.parametrize("kind", STORAGES)
async def test_saving_back_the_text_of_an_old_shape_document_is_refused(tmp_path: Path, kind: str) -> None:
    storage = await old_shape(kind, tmp_path)
    text = await storage.get_semantic_model_text("sales", data_source=DS)
    assert text is not None
    assert "dataset_refs" in text
    before = texts(kind, tmp_path)
    with pytest.raises(SlayerError) as info:
        await storage.save_semantic_model_text(data_source=DS, name="sales", text=text)
    assert "dataset_refs" in str(info.value)
    assert texts(kind, tmp_path) == before
    assert await read_order(storage) == ["stores", "orders", "customers"]


def _no_database(*_: Any, **_kwargs: Any) -> Any:
    raise RuntimeError("no database access in this test")


@pytest.mark.parametrize("kind", STORAGES)
async def test_importing_a_text_with_dataset_refs_is_refused(tmp_path: Path, kind: str,
                                                             monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(SlayerQueryEngine, "client_for", _no_database)
    await store_with_datasource(kind, tmp_path)
    place(kind, tmp_path, {"orders.dataset.yaml": dataset_doc("orders")})
    before = texts(kind, tmp_path)
    path = tmp_path / "in" / "sales.yaml"
    path.parent.mkdir()
    path.write_text(REFUSED, encoding="utf-8")
    where = ["--storage", str(tmp_path / "store") if kind == "yaml" else str(sqlite_path(tmp_path))]
    imported = await import_osi(storage=reopen(kind, tmp_path), path=path, data_source=DS)
    assert imported.stored == []
    [refusal] = imported.refused
    reasons = " ".join(refusal.reasons)
    assert "dataset_refs" in reasons, reasons
    assert "datasets" in reasons.replace("dataset_refs", ""), reasons
    assert texts(kind, tmp_path) == before
    result = run_cli_in_process(["import-osi", str(path), "--datasource", DS, *where])
    assert result.returncode != 0, result.stdout + result.stderr
    said = result.stdout + result.stderr
    assert "dataset_refs" in said
    assert "datasets" in said.replace("dataset_refs", "")
    assert "Traceback" not in said
    assert texts(kind, tmp_path) == before


# --------------------------------------------------------------------------- #
# The access-filtered view
# --------------------------------------------------------------------------- #
SHOP = "shop"


async def _shop(kind: str, base: Path, *, old: bool) -> tuple[StorageBackend, AccessFilteredStorage]:
    """Datasource model ``shop``: ``orders``, ``salaries`` (hidden from a caller with no tags), ``items``."""
    inner = await store_with_datasource(kind, base, data_source=SHOP)
    await inner.save_dataset(table_dataset("orders", data_source=SHOP), _validate=False)
    await inner.save_dataset(table_dataset("salaries", data_source=SHOP, access_tags=["hr"]), _validate=False)
    await inner.save_dataset(table_dataset("items", data_source=SHOP), _validate=False)
    if old:
        to_old_shape(kind, base, SHOP, data_source=SHOP)
        inner = reopen(kind, base)
    return inner, AccessFilteredStorage(inner, tags=frozenset(), bypass=False)


def shop_document(kind: str, base: Path) -> dict[str, Any]:
    return model_documents(kind, base, data_source=SHOP)[SHOP]


@pytest.mark.parametrize("kind", STORAGES)
class TestHiddenReferenceEntries:
    async def test_a_hidden_reference_entry_is_left_out_of_the_text(self, tmp_path: Path, kind: str) -> None:
        _, restricted = await _shop(kind, tmp_path, old=False)
        assert entry_names(shop_document(kind, tmp_path)) == ["orders", "salaries", "items"]
        text = await restricted.get_semantic_model_text(SHOP, data_source=SHOP)
        assert text is not None
        assert "salaries" not in text
        assert yaml.safe_load(text)["datasets"] == [reference("orders"), reference("items")]

    async def test_a_replacement_puts_the_hidden_entry_back_in_its_place(self, tmp_path: Path, kind: str) -> None:
        inner, restricted = await _shop(kind, tmp_path, old=False)
        text = await restricted.get_semantic_model_text(SHOP, data_source=SHOP)
        assert text is not None
        await restricted.save_semantic_model_text(data_source=SHOP, name=SHOP, text=text + "description: Seen.\n")
        doc = shop_document(kind, tmp_path)
        assert doc["description"] == "Seen."
        assert doc["datasets"] == [reference("orders"), reference("salaries"), reference("items")]
        assert sorted(await inner.list_datasets(data_source=SHOP)) == ["items", "orders", "salaries"]

    async def test_a_reordering_replacement_keeps_the_hidden_entrys_position(self, tmp_path: Path,
                                                                             kind: str) -> None:
        _, restricted = await _shop(kind, tmp_path, old=False)
        text = model_text(SHOP, datasets=[reference("items"), reference("orders")])
        await restricted.save_semantic_model_text(data_source=SHOP, name=SHOP, text=text)
        assert entry_names(shop_document(kind, tmp_path)) == ["items", "salaries", "orders"]

    async def test_the_text_of_an_old_shape_document_names_no_hidden_dataset(self, tmp_path: Path,
                                                                             kind: str) -> None:
        _, restricted = await _shop(kind, tmp_path, old=True)
        assert "dataset_refs" in shop_document(kind, tmp_path)
        text = await restricted.get_semantic_model_text(SHOP, data_source=SHOP)
        assert text is not None
        assert "salaries" not in text
        assert yaml.safe_load(text)["dataset_refs"] == [reference("orders"), reference("items")]
        found = await restricted.semantic_model_document(SHOP, data_source=SHOP)
        assert found is not None
        assert [d["name"] for d in found[1]["datasets"]] == ["orders", "items"]

    async def test_replacing_an_old_shape_document_merges_onto_the_current_shape(self, tmp_path: Path,
                                                                                 kind: str) -> None:
        inner, restricted = await _shop(kind, tmp_path, old=True)
        text = model_text(SHOP, datasets=[reference("orders"), reference("items")], description="Seen.")
        await restricted.save_semantic_model_text(data_source=SHOP, name=SHOP, text=text)
        doc = shop_document(kind, tmp_path)
        assert "dataset_refs" not in doc
        assert doc["description"] == "Seen."
        assert doc["datasets"] == [reference("orders"), reference("salaries"), reference("items")]
        assert sorted(await inner.list_datasets(data_source=SHOP)) == ["items", "orders", "salaries"]

    async def test_a_flat_replacement_of_an_old_shape_document_keeps_the_hidden_dataset(self, tmp_path: Path,
                                                                                        kind: str) -> None:
        inner, restricted = await _shop(kind, tmp_path, old=True)
        await restricted.store_split_model(data_source=SHOP, document={
            "version": VERSION, "name": SHOP, "datasets": [entry("orders", description="replaced")]})
        doc = shop_document(kind, tmp_path)
        assert "dataset_refs" not in doc
        assert entry_names(doc) == ["orders", "salaries"]
        assert sorted(await inner.list_datasets(data_source=SHOP)) == ["orders", "salaries"]

    async def test_saving_back_the_old_shape_text_read_is_refused(self, tmp_path: Path, kind: str) -> None:
        inner, restricted = await _shop(kind, tmp_path, old=True)
        text = await restricted.get_semantic_model_text(SHOP, data_source=SHOP)
        assert text is not None
        before = texts(kind, tmp_path, data_source=SHOP)
        with pytest.raises(SlayerError) as info:
            await restricted.save_semantic_model_text(data_source=SHOP, name=SHOP, text=text)
        assert "dataset_refs" in str(info.value)
        assert "salaries" not in str(info.value)
        assert texts(kind, tmp_path, data_source=SHOP) == before
        assert sorted(await inner.list_datasets(data_source=SHOP)) == ["items", "orders", "salaries"]


# --------------------------------------------------------------------------- #
# Export
# --------------------------------------------------------------------------- #
async def test_a_model_holding_a_reference_entry_does_not_export_verbatim(tmp_path: Path) -> None:
    async with document_engine(documents=(), base=tmp_path) as engine:
        storage = engine.storage
        await store_document(storage, SALES)
        flat = await export_osi(engine=engine, datasource=DS)
        assert flat.text == SALES
        await storage.save_dataset(returns_dataset().model_copy(update={"data_source": DS, "relationships": []}),
                                   _validate=False)
        await storage.edit_semantic_model("sales", data_source=DS, add_datasets=["returns"])
        doc = model_documents("yaml", tmp_path)["sales"]
        assert doc["datasets"][-1] == reference("returns")
        split = await export_osi(engine=engine, datasource=DS)
    assert split.text != texts("yaml", tmp_path)[model_file("yaml", tmp_path, "sales")]
    assert [d["name"] for d in split.document["datasets"]] == ["customers", "orders", "returns"]
    assert not [d for d in split.document["datasets"] if "iri" in d]
    assert "dataset_refs" not in split.document
