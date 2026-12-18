"""A dataset save shares cached decompositions instead of copying them, and the folder index is built once per folder
state, found again without serialising the folder."""

from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core import slayer_extension as ext
from slayer.core.ossie_validity import Memo
from slayer.core.granularity import CustomGranularity
from slayer.core.models import DatasetField, DatasetMetric, DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery, query_stages
from slayer.sql.ossie_dialects import source_digest
from slayer.storage import base as storage_base
from slayer.storage import document_mapping, folder_documents, semantic_models
from slayer.storage.base import StorageBackend
from slayer.storage.semantic_models import Decomposition
from slayer.storage.stored_layout import Folder
from tests._stored_format_fixtures import (
    DS, STORAGES, legacy_folder, link, make_storage, save_in_own_model, store_with_datasource, table_dataset,
)
from tests._stored_upgrade_fixtures import regions_v10


def _customers() -> SlayerDataset:
    return table_dataset("customers", fields=["id", "name"], primary_key=["id"])


def _orders(**extra: Any) -> SlayerDataset:
    return table_dataset("orders", fields=["id", "customer_id", "amount"], primary_key=["id"],
                         relationships=[link("customers", from_columns=["customer_id"], to_columns=["id"])],
                         metrics=[DatasetMetric(name="revenue", expression="SUM(amount)")], **extra)


async def _shop(kind: str, base: Path) -> StorageBackend:
    storage = await store_with_datasource(kind, base)
    await storage.save_dataset(_customers())
    await storage.save_dataset(_orders())
    return storage


async def _orders_saved(storage: StorageBackend, description: str) -> None:
    current = await storage.get_dataset("orders", data_source=DS)
    assert current is not None
    await storage.save_dataset(current.model_copy(update={"description": description}))


@pytest.fixture
def builds(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """One entry per folder-index build."""
    calls: list[int] = []
    real = storage_base.build_index
    monkeypatch.setattr(storage_base, "build_index", lambda **kw: calls.append(1) or real(**kw))
    return calls


# ---- shared decompositions ----------------------------------------------------


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_dataset_save_deep_copies_no_decomposition(kind: str, tmp_path: Path,
                                                          monkeypatch: pytest.MonkeyPatch) -> None:
    storage = await _shop(kind, tmp_path)
    await _orders_saved(storage, "first")
    copies: list[int] = []
    real = Decomposition.model_copy

    def counted(self: Decomposition, *, update: Any = None, deep: bool = False) -> Decomposition:
        if deep:
            copies.append(1)
        return real(self, update=update, deep=deep)

    monkeypatch.setattr(Decomposition, "model_copy", counted)
    await _orders_saved(storage, "second")
    assert copies == []


def _record_decompositions(monkeypatch: pytest.MonkeyPatch) -> tuple[Any, list[tuple[Any, ...]]]:
    """The decomposer and every call (arguments and keywords) it is called with from now on."""
    real = semantic_models._decomposed_data
    seen: list[tuple[Any, ...]] = []

    def recorded(*args: Any, **kwargs: Any) -> Decomposition:
        seen.append(copy.deepcopy((args, kwargs)))  # as called: a working document changes afterwards
        return real(*args, **kwargs)

    monkeypatch.setattr(semantic_models, "_decomposed_data", recorded)
    return real, seen


def _mutate(dataset: SlayerDataset) -> None:
    dataset.fields.append(DatasetField(name="mutated"))
    dataset.relationships.clear()
    dataset.description = "mutated"
    for metric in dataset.metrics:
        metric.description = "mutated"


@pytest.mark.parametrize("kind", STORAGES)
async def test_shared_decompositions_stay_as_decomposed(kind: str, tmp_path: Path,
                                                        monkeypatch: pytest.MonkeyPatch) -> None:
    real, seen = _record_decompositions(monkeypatch)
    storage = await _shop(kind, tmp_path)
    for got in [await storage.get_dataset("orders", data_source=DS),
                *(await storage.load_datasets(data_source=DS))[0]]:
        assert got is not None
        _mutate(got)
    await _orders_saved(storage, "saved")
    await storage.create_semantic_model(data_source=DS, name="sales", datasets=["orders"])
    await _orders_saved(storage, "saved in its own model")
    await storage.edit_semantic_model("sales", data_source=DS, add_datasets=["customers"])
    await _orders_saved(storage, "saved beside its target")
    for got in (await storage.load_datasets(data_source=DS))[0]:
        _mutate(got)
    _assert_as_decomposed(real, seen)


def _assert_as_decomposed(real: Any, seen: list[tuple[Any, ...]]) -> None:
    """Each recorded decomposition, served from the per-dataset memo, equals one built afresh."""
    assert seen
    for args, kwargs in seen:
        served = real(*args, **kwargs)
        held = semantic_models._BUILT
        semantic_models._BUILT = Memo(held.size)
        try:
            fresh = real(*args, **kwargs)
        finally:
            semantic_models._BUILT = held
        assert served == fresh


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_settled_crossing_leaves_shared_decompositions_as_decomposed(kind: str, tmp_path: Path,
                                                                            monkeypatch: pytest.MonkeyPatch) -> None:
    real, seen = _record_decompositions(monkeypatch)
    storage = await store_with_datasource(kind, tmp_path)
    await save_in_own_model(storage, _orders(), model="sales")
    await storage.save_dataset(_customers().model_copy(update={"semantic_model": "sales"}), _validate=False)
    orders = await storage.get_dataset("orders", data_source=DS)
    assert orders is not None
    assert [r.to for r in orders.relationships] == ["customers"]
    _assert_as_decomposed(real, seen)


# ---- the folder index ---------------------------------------------------------


@pytest.mark.parametrize("kind", STORAGES)
async def test_an_unchanged_folder_is_found_without_serialising_it(kind: str, tmp_path: Path, builds: list[int],
                                                                   monkeypatch: pytest.MonkeyPatch) -> None:
    storage = await _shop(kind, tmp_path)
    await storage._folder_index(DS)
    dumps: list[int] = []
    real = Folder.model_dump_json
    monkeypatch.setattr(Folder, "model_dump_json", lambda self, **kw: dumps.append(1) or real(self, **kw))
    builds.clear()
    await storage._folder_index(DS)
    assert (builds, dumps) == ([], [])


@pytest.mark.parametrize("kind", STORAGES)
async def test_the_index_rebuilds_after_a_text_change(kind: str, tmp_path: Path, builds: list[int]) -> None:
    storage = await _shop(kind, tmp_path)
    await storage._folder_index(DS)
    await _orders_saved(storage, "changed")
    builds.clear()
    index = await storage._folder_index(DS)
    assert builds == [1]
    assert index.datasets["orders"].description == "changed"


@pytest.mark.parametrize("kind", STORAGES)
async def test_the_index_rebuilds_after_a_deletion(kind: str, tmp_path: Path, builds: list[int]) -> None:
    storage = await _shop(kind, tmp_path)
    await storage.save_dataset(table_dataset("returns"))
    await storage._folder_index(DS)
    builds.clear()
    assert await storage.delete_dataset("returns", data_source=DS)
    index = await storage._folder_index(DS)
    assert builds
    assert "returns" not in index.datasets


async def test_the_index_rebuilds_after_a_standalone_row_appears(tmp_path: Path, builds: list[int]) -> None:
    storage = await _shop("yaml", tmp_path)
    await storage._folder_index(DS)
    legacy_folder(tmp_path).mkdir(parents=True, exist_ok=True)
    (legacy_folder(tmp_path) / "regions.yaml").write_text(yaml.safe_dump(regions_v10()), encoding="utf-8")
    builds.clear()
    index = await storage._folder_index(DS)
    assert builds == [1]
    assert "regions" in index.legacy


def _regions_file(base: Path, **extra: Any) -> Path:
    path = legacy_folder(base) / "regions.yaml"
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = regions_v10()
    path.write_text(yaml.safe_dump({**raw, "columns": [*raw["columns"], *extra.get("columns", [])]}), encoding="utf-8")
    return path


def _written_before_qualified(path: Path) -> None:
    """The dataset file's stage re-stamped as written before qualified references, its fingerprint kept valid."""
    doc = yaml.safe_load(path.read_text(encoding="utf-8"))
    data = doc["dataset"]["nonportable_extensions"][0]["data"]
    ossie = source_digest(doc["dataset"]["source"], reader="duckdb")
    data["source"]["source_queries"][0]["version"] = 16
    content = {k: v for k, v in data.items() if k != "fingerprint"}
    blob = json.dumps({"v": ext._FINGERPRINT_VERSION, "ossie": ossie, "content": content}, sort_keys=True,
                      separators=(",", ":"))
    data["fingerprint"] = hashlib.sha256(blob.encode("utf-8")).hexdigest()
    path.write_text(yaml.safe_dump(doc, sort_keys=False), encoding="utf-8")


async def _rewriting_store(base: Path) -> StorageBackend:
    """A reopened store whose ``by_region`` stage, over 2.0 standalone ``regions``, predates qualified references."""
    storage = await store_with_datasource("yaml", base)
    _regions_file(base)
    await storage.save_dataset(SlayerDataset(name="by_region", data_source=DS, source_queries=[
        SlayerQuery.model_validate({"population": "regions", "dimensions": ["name"],
                                    "metrics": [{"metric": "count(*)", "alias": "title"}], "filters": ["title > 1"]})]))
    _written_before_qualified(next(base.rglob("by_region.dataset.yaml")))
    return make_storage("yaml", base)


async def test_the_index_rebuilds_after_a_peer_its_stage_rewrite_read_changes(tmp_path: Path) -> None:
    reopened = await _rewriting_store(tmp_path)
    stage = query_stages((await reopened._folder_index(DS)).datasets["by_region"].source_queries)
    assert stage is not None
    assert stage[0].filters == ["title > 1"]  # the stage's alias: regions has no field title
    _regions_file(tmp_path, columns=[{"name": "title", "type": "TEXT"}])
    stage = query_stages((await reopened._folder_index(DS)).datasets["by_region"].source_queries)
    assert stage is not None
    assert stage[0].filters == ["regions.title > 1"]


async def test_an_index_whose_peers_changed_while_read_is_not_cached(tmp_path: Path,
                                                                    monkeypatch: pytest.MonkeyPatch) -> None:
    reopened = await _rewriting_store(tmp_path)
    real = type(reopened)._legacy_peers

    async def edited_meanwhile(self: StorageBackend, index: Any) -> dict[str, SlayerDataset]:
        _regions_file(tmp_path, columns=[{"name": "title", "type": "TEXT"}])
        return await real(self, index)

    with monkeypatch.context() as m:
        m.setattr(type(reopened), "_legacy_peers", edited_meanwhile)
        await reopened._folder_index(DS)
    _regions_file(tmp_path)  # back as it was before the build
    stage = query_stages((await reopened._folder_index(DS)).datasets["by_region"].source_queries)
    assert stage is not None
    assert stage[0].filters == ["title > 1"]


async def test_a_peer_with_mixed_key_types_does_not_break_the_index(tmp_path: Path) -> None:
    reopened = await _rewriting_store(tmp_path)
    path = legacy_folder(tmp_path) / "regions.yaml"
    path.write_text(path.read_text(encoding="utf-8") + "1: invalid\n", encoding="utf-8")
    index = await reopened._folder_index(DS)
    assert "by_region" in index.datasets


async def test_a_save_upgrades_each_legacy_peer_once(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    storage = await _shop("yaml", tmp_path)
    _regions_file(tmp_path)
    upgrades: list[str] = []
    real = StorageBackend._upgraded_dataset

    async def counted(self: StorageBackend, *, name: str, data: Any, data_source: str) -> Any:
        upgrades.append(name)
        return await real(self, name=name, data=data, data_source=data_source)

    monkeypatch.setattr(StorageBackend, "_upgraded_dataset", counted)
    await _orders_saved(storage, "saved beside a legacy peer")
    assert upgrades.count("regions") == 1


async def test_a_hit_reads_no_standalone_dataset_when_no_stage_was_rewritten(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    storage = await _shop("yaml", tmp_path)
    _regions_file(tmp_path)
    await storage._folder_index(DS)
    reads: list[str] = []
    real = type(storage)._load_raw_dataset_dict

    async def counted(self: StorageBackend, *, name: str, data_source: str) -> dict | None:
        reads.append(name)
        return await real(self, name=name, data_source=data_source)

    monkeypatch.setattr(type(storage), "_load_raw_dataset_dict", counted)
    await storage._folder_index(DS)
    assert reads == []


@pytest.mark.parametrize("kind", STORAGES)
async def test_the_index_rebuilds_after_a_granularity_change(kind: str, tmp_path: Path, builds: list[int]) -> None:
    storage = await _shop(kind, tmp_path)
    await storage._folder_index(DS)
    config = await storage.get_datasource(DS)
    assert config is not None
    await storage.save_datasource(DatasourceConfig.model_validate({
        **config.model_dump(), "granularities": [CustomGranularity(name="fiscal_year", base="year").model_dump()]}))
    builds.clear()
    await storage._folder_index(DS)
    assert builds == [1]


@pytest.mark.parametrize("kind", STORAGES)
async def test_one_index_build_per_folder_state(kind: str, tmp_path: Path, builds: list[int]) -> None:
    storage = await _shop(kind, tmp_path)
    await _orders_saved(storage, "first")
    builds.clear()
    await _orders_saved(storage, "second")
    assert builds == [1]  # the state the first save left; the write itself builds none
    await storage.get_dataset("orders", data_source=DS)
    assert builds == [1, 1]
    await storage.get_dataset("orders", data_source=DS)
    await storage.load_datasets(data_source=DS)
    await storage._folder_index(DS)
    assert builds == [1, 1]


# ---- one copy per hand-out, one validity computation per save --------------------------


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_handed_out_dataset_is_copied_once(kind: str, tmp_path: Path,
                                                   monkeypatch: pytest.MonkeyPatch) -> None:
    storage = await _shop(kind, tmp_path)
    await _orders_saved(storage, str(tmp_path))
    await storage.get_dataset("orders", data_source=DS)
    copies: list[int] = []
    real = SlayerDataset.model_copy

    def counted(self: SlayerDataset, *, update: Any = None, deep: bool = False) -> SlayerDataset:
        if deep:
            copies.append(1)
        return real(self, update=update, deep=deep)

    monkeypatch.setattr(SlayerDataset, "model_copy", counted)
    found = await storage.get_dataset("orders", data_source=DS)
    assert found is not None
    assert copies == [1]


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_save_and_the_load_after_it_compute_validity_at_most_twice(kind: str, tmp_path: Path,
                                                                          monkeypatch: pytest.MonkeyPatch) -> None:
    storage = await _shop(kind, tmp_path)
    await _orders_saved(storage, f"first {tmp_path}")
    calls: list[int] = []
    real = semantic_models.ossie_validity_errors
    for module in (semantic_models, document_mapping, folder_documents, storage_base):
        monkeypatch.setattr(module, "ossie_validity_errors", lambda doc: calls.append(1) or real(doc))
    await _orders_saved(storage, f"second {tmp_path}")
    await storage.get_dataset("orders", data_source=DS)
    assert len(calls) <= 2  # the document the save was given (a hit after the first save) and the one it writes
