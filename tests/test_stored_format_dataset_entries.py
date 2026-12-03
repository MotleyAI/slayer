"""Spec: models/stored-format — a dataset reference is an entry of ``datasets``, resolved in place.
models/semantic-model-documents — ``dataset_refs`` is an unknown key, in a saved text and in a stored document."""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core.errors import SlayerError
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.osi.exporter import export_osi
from slayer.osi.importer import import_osi
from slayer.storage.access_filtered import AccessFilteredStorage
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_conn import transaction
from tests._cli_inprocess import run_cli_in_process
from tests._dev2243_fixtures import SALES, document_engine, store_document
from tests._dev2277_fixtures import returns_dataset
from tests._stored_format_fixtures import (
    DS, STORAGES, dataset_documents, dataset_file, entry_names, folder, inline, messages, model_documents, model_file,
    recorded, reference, refs, reopen, sqlite_path, store_with_datasource, table_dataset, texts,
)
from tests.test_stored_format_recovery import dataset_doc, failed, flat_model, place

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


def refs_text(name: str, *, datasets: Sequence[dict[str, Any]] = (), refs: Sequence[str]) -> str:
    """A model document listing its references under the unknown key ``dataset_refs``."""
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


async def interleaved(kind: str, base: Path) -> StorageBackend:
    """Model ``sales``: inline ``a``, a reference to ``b``, inline ``c``, a reference to ``d``."""
    storage = await store_with_datasource(kind, base)
    place(kind, base, {
        MODEL_FILE: model_text("sales", datasets=[entry("a"), reference("b"), entry("c"), reference("d")]),
        "b.dataset.yaml": dataset_doc("b"), "d.dataset.yaml": dataset_doc("d")})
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
# A stored document holding dataset_refs is refused
# --------------------------------------------------------------------------- #
def unknown_key_refusal(cause: str) -> str:
    """``cause`` with the key ``dataset_refs`` replaced, so it compares to another unknown key's refusal."""
    return cause.replace("dataset_refs", "zzz_refs")


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_stored_document_with_dataset_refs_is_unloadable(tmp_path: Path, kind: str) -> None:
    storage = await store_with_datasource(kind, tmp_path)
    place(kind, tmp_path, {
        MODEL_FILE: refs_text("sales", datasets=[entry("stores")], refs=["orders"]),
        "orders.dataset.yaml": dataset_doc("orders"), "other.semantic_model.yaml": OTHER})
    loaded, errs = await storage.load_datasets(data_source=DS)
    assert {d.name for d in loaded} == {"customers"}
    cause = failed(errs, "semantic_model")["sales"]
    assert "unknown key 'dataset_refs'" in cause, cause
    put(kind, tmp_path, {MODEL_FILE: refs_text("sales", datasets=[entry("stores")], refs=["orders"]).replace(
        "dataset_refs", "zzz_refs")})
    _, other = await reopen(kind, tmp_path).load_datasets(data_source=DS)
    assert unknown_key_refusal(cause) == failed(other, "semantic_model")["sales"]


# --------------------------------------------------------------------------- #
# A text holding dataset_refs is refused
# --------------------------------------------------------------------------- #
REFUSED = refs_text("sales", datasets=[entry("stores")], refs=["orders"])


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
    assert "unknown key 'dataset_refs'" in str(info.value)
    unknown = REFUSED.replace("dataset_refs", "zzz_refs")
    with pytest.raises(SlayerError) as other:
        await SURFACES[surface](storage, unknown)
    assert unknown_key_refusal(str(info.value)) == str(other.value)
    assert texts(kind, tmp_path) == before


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
    assert "unknown key 'dataset_refs'" in reasons, reasons
    assert texts(kind, tmp_path) == before
    result = run_cli_in_process(["import-osi", str(path), "--datasource", DS, *where])
    assert result.returncode != 0, result.stdout + result.stderr
    said = result.stdout + result.stderr
    assert "unknown key 'dataset_refs'" in said
    assert "Traceback" not in said
    assert texts(kind, tmp_path) == before


# --------------------------------------------------------------------------- #
# The access-filtered view
# --------------------------------------------------------------------------- #
SHOP = "shop"


async def _shop(kind: str, base: Path) -> tuple[StorageBackend, AccessFilteredStorage]:
    """Datasource model ``shop``: ``orders``, ``salaries`` (hidden from a caller with no tags), ``items``."""
    inner = await store_with_datasource(kind, base, data_source=SHOP)
    await inner.save_dataset(table_dataset("orders", data_source=SHOP), _validate=False)
    await inner.save_dataset(table_dataset("salaries", data_source=SHOP, access_tags=["hr"]), _validate=False)
    await inner.save_dataset(table_dataset("items", data_source=SHOP), _validate=False)
    return inner, AccessFilteredStorage(inner, tags=frozenset(), bypass=False)


def shop_document(kind: str, base: Path) -> dict[str, Any]:
    return model_documents(kind, base, data_source=SHOP)[SHOP]


@pytest.mark.parametrize("kind", STORAGES)
class TestHiddenReferenceEntries:
    async def test_a_hidden_reference_entry_is_left_out_of_the_text(self, tmp_path: Path, kind: str) -> None:
        _, restricted = await _shop(kind, tmp_path)
        assert entry_names(shop_document(kind, tmp_path)) == ["orders", "salaries", "items"]
        text = await restricted.get_semantic_model_text(SHOP, data_source=SHOP)
        assert text is not None
        assert "salaries" not in text
        assert yaml.safe_load(text)["datasets"] == [reference("orders"), reference("items")]

    async def test_a_replacement_puts_the_hidden_entry_back_in_its_place(self, tmp_path: Path, kind: str) -> None:
        inner, restricted = await _shop(kind, tmp_path)
        text = await restricted.get_semantic_model_text(SHOP, data_source=SHOP)
        assert text is not None
        await restricted.save_semantic_model_text(data_source=SHOP, name=SHOP, text=text + "description: Seen.\n")
        doc = shop_document(kind, tmp_path)
        assert doc["description"] == "Seen."
        assert doc["datasets"] == [reference("orders"), reference("salaries"), reference("items")]
        assert sorted(await inner.list_datasets(data_source=SHOP)) == ["items", "orders", "salaries"]

    async def test_a_reordering_replacement_keeps_the_hidden_entrys_position(self, tmp_path: Path,
                                                                             kind: str) -> None:
        _, restricted = await _shop(kind, tmp_path)
        text = model_text(SHOP, datasets=[reference("items"), reference("orders")])
        await restricted.save_semantic_model_text(data_source=SHOP, name=SHOP, text=text)
        assert entry_names(shop_document(kind, tmp_path)) == ["items", "salaries", "orders"]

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
