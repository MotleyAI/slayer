"""A dataset save shares cached decompositions instead of copying them, and the folder index is built once per folder
state, found again without serialising the folder."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core.granularity import CustomGranularity
from slayer.core.models import DatasetField, DatasetMetric, DatasourceConfig, SlayerDataset
from slayer.storage import base as storage_base
from slayer.storage import semantic_models
from slayer.storage.base import StorageBackend
from slayer.storage.semantic_models import Decomposition
from slayer.storage.stored_layout import Folder
from tests._stored_format_fixtures import (
    DS, STORAGES, legacy_folder, link, save_in_own_model, store_with_datasource, table_dataset,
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
    """The cached decomposer and every argument tuple it is called with from now on."""
    real = semantic_models._decomposed
    seen: list[tuple[Any, ...]] = []

    def recorded(*args: Any) -> Decomposition:
        seen.append(args)
        return real(*args)

    monkeypatch.setattr(semantic_models, "_decomposed", recorded)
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
    assert seen
    for args in seen:
        assert real(*args) == real.__wrapped__(*args)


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
