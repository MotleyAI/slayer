"""What per-file caching serves equals what a load with no cache reads: recorded stored texts and loads, seeded edit
sequences against a fresh process, and qualified stages redone when the 2.0 peer they read changes."""

from __future__ import annotations

import hashlib
import json
import random
import shutil
import warnings
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core import slayer_extension as ext
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import SlayerQuery, query_stages
from slayer.sql.ossie_dialects import source_digest
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_conn import transaction
from tests._per_file_fixtures import edit_yaml, fresh_state, loaded_state, put, stored_text
from tests._per_file_goldens import GOLDEN, SCENARIOS, outcome
from tests._stored_format_fixtures import (
    DS, STORAGES, dataset_file, legacy_folder, link, make_storage, sqlite_path, store_with_datasource, table_dataset,
)
from tests._stored_upgrade_fixtures import regions_v10

FREEZE = Path(__file__).parent / "fixtures" / "format_freeze"


# ---- recorded texts and loads ------------------------------------------------------


@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize("scenario", sorted(SCENARIOS))
async def test_a_scenario_stores_and_loads_what_was_recorded(scenario: str, kind: str, tmp_path: Path) -> None:
    golden = json.loads(GOLDEN.read_text(encoding="utf-8"))[f"{scenario}/{kind}"]
    assert await outcome(scenario, kind, tmp_path) == golden


# ---- seeded edit sequences against a fresh process ------------------------------------------------


def _freeze_store(kind: str, base: Path) -> StorageBackend:
    base.mkdir(parents=True, exist_ok=True)
    if kind == "yaml":
        shutil.copytree(FREEZE / "yaml", base / "store")
    else:
        shutil.copy(FREEZE / "store.db", sqlite_path(base))
    return make_storage(kind, base)


def _mutate(dataset: SlayerDataset) -> None:
    """Change a handed-out dataset in place, as a careless caller would."""
    dataset.fields.append(DatasetField(name="mutated"))
    dataset.relationships.clear()
    dataset.description = "mutated"
    for metric in dataset.metrics:
        metric.description = "mutated"


async def _step(kind: str, base: Path, storage: StorageBackend, rng: random.Random, added: list[str]) -> None:
    """One seeded edit: a save, an add, a delete, a move between models, an outside edit or a mutated hand-out."""
    names = await storage.list_datasets(DS)
    op = rng.choice(["save", "add", "delete", "move", "outside", "mutate"])
    name = rng.choice(names)
    if op == "save":
        found = await storage.get_dataset(name, data_source=DS)
        if found is not None:
            await storage.save_dataset(found.model_copy(update={"description": f"saved {rng.random()}"}))
    elif op == "add":
        fresh = f"added_{len(added)}"
        target = rng.choice(names)
        await storage.save_dataset(table_dataset(fresh, fields=["id", "ref"], primary_key=["id"], relationships=[
            link(target, from_columns=["ref"], to_columns=["id"])] if rng.random() < 0.5 else []), _validate=False)
        added.append(fresh)
    elif op == "delete" and added:
        await storage.delete_dataset(added.pop(rng.randrange(len(added))), data_source=DS)
    elif op == "move":
        models = [m for _, m in await storage.list_semantic_models(DS) if m != DS]
        if models and rng.random() < 0.5:
            await storage.edit_semantic_model(rng.choice(models), data_source=DS, add_datasets=[name])
        else:
            await storage.create_semantic_model(data_source=DS, name=f"m{rng.randrange(1000)}", datasets=[name])
    elif op == "outside":
        file = dataset_file(kind, base, name) if name in added else None
        if file is not None:
            edit_yaml(kind, base, file, lambda d: {**d, "dataset": {**d["dataset"], "description": "outside"}})
    else:
        for got in [await storage.get_dataset(name, data_source=DS), *(await storage.load_datasets(data_source=DS))[0]]:
            if got is not None:
                _mutate(got)


@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize("seed", range(2))
async def test_seeded_edits_load_as_a_fresh_process_loads(kind: str, seed: int, tmp_path: Path) -> None:
    storage = _freeze_store(kind, tmp_path)
    rng = random.Random(f"{kind}-{seed}")
    added: list[str] = []
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        for checkpoint in range(2):
            for _ in range(12):
                try:
                    await _step(kind, tmp_path, storage, rng, added)
                except Exception:  # noqa: BLE001, S112 — a refused edit is part of the sequence
                    continue
            assert await loaded_state(storage) == fresh_state(kind, tmp_path), f"checkpoint {checkpoint}"


# ---- a qualified stage and the 2.0 peer it read ------------------------------------------------------


def _regions(kind: str, base: Path, *, data: dict[str, Any] | None = None, raw: str | None = None,
             name: str = "regions") -> None:
    """Write 2.0 standalone dataset ``name`` (``raw`` text as stored, else ``data``)."""
    text = raw if raw is not None else (yaml.safe_dump(data) if kind == "yaml" else json.dumps(data))
    if kind == "yaml":
        legacy_folder(base).mkdir(parents=True, exist_ok=True)
        (legacy_folder(base) / f"{name}.yaml").write_text(text, encoding="utf-8")
        return
    with transaction(sqlite_path(base)) as con:
        con.execute("INSERT OR REPLACE INTO models (data_source, name, data) VALUES (?, ?, ?)", (DS, name, text))


def _regions_gone(kind: str, base: Path, *, name: str = "regions") -> None:
    if kind == "yaml":
        (legacy_folder(base) / f"{name}.yaml").unlink()
        return
    with transaction(sqlite_path(base)) as con:
        con.execute("DELETE FROM models WHERE data_source = ? AND name = ?", (DS, name))


def _with_title() -> dict[str, Any]:
    raw = regions_v10()
    return {**raw, "columns": [*raw["columns"], {"name": "title", "type": "TEXT"}]}


def _written_before_qualified(kind: str, base: Path, file: str) -> None:
    """The dataset document's stage re-stamped as written before qualified references, its fingerprint kept valid."""
    text = stored_text(kind, base, file)
    assert text is not None
    doc = yaml.safe_load(text)
    data = doc["dataset"]["nonportable_extensions"][0]["data"]
    data["source"]["source_queries"][0]["version"] = 16
    content = {k: v for k, v in data.items() if k != "fingerprint"}
    blob = json.dumps({"v": ext._FINGERPRINT_VERSION, "ossie": source_digest(doc["dataset"]["source"], reader="duckdb"),
                       "content": content}, sort_keys=True, separators=(",", ":"))
    data["fingerprint"] = hashlib.sha256(blob.encode("utf-8")).hexdigest()
    put(kind, base, file, yaml.safe_dump(doc, sort_keys=False))


async def _rewriting_store(kind: str, base: Path) -> StorageBackend:
    """A reopened store whose ``by_region`` stage, over 2.0 standalone ``regions``, predates qualified references."""
    storage = await store_with_datasource(kind, base)
    _regions(kind, base, data=regions_v10())
    await storage.save_dataset(SlayerDataset(name="by_region", data_source=DS, source_queries=[
        SlayerQuery.model_validate({"population": "regions", "dimensions": ["name"],
                                    "metrics": [{"metric": "count(*)", "alias": "title"}], "filters": ["title > 1"]})]))
    _written_before_qualified(kind, base, dataset_file(kind, base, "by_region"))
    return make_storage(kind, base)


async def _stage_filter(storage: StorageBackend) -> Any:
    found = await storage.get_dataset("by_region", data_source=DS)
    return query_stages(found.source_queries)[0].filters if found is not None and found.source_queries else None


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_qualified_stage_follows_every_change_of_its_2_0_peer(kind: str, tmp_path: Path) -> None:
    storage = await _rewriting_store(kind, tmp_path)
    assert await _stage_filter(storage) == ["title > 1"]  # the stage's alias: regions has no field title
    changes = [
        ("edited", lambda: _regions(kind, tmp_path, data=_with_title())),
        ("deleted", lambda: _regions_gone(kind, tmp_path)),
        ("added", lambda: _regions(kind, tmp_path, data=_with_title())),
        ("renamed", lambda: (_regions_gone(kind, tmp_path),
                             _regions(kind, tmp_path, data={**_with_title(), "name": "zones"}, name="zones"))),
        ("renamed back", lambda: (_regions_gone(kind, tmp_path, name="zones"), _regions(kind, tmp_path,
                                                                                        data=regions_v10()))),
        ("unreadable", lambda: _regions(kind, tmp_path, raw="{not: [valid")),
        ("readable again", lambda: _regions(kind, tmp_path, data=_with_title())),
    ]
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        for label, change in changes:
            change()
            assert await loaded_state(storage) == fresh_state(kind, tmp_path), label
    assert await _stage_filter(storage) == ["regions.title > 1"]


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_settled_crossing_and_mutated_hand_outs_load_as_a_fresh_process_loads(kind: str,
                                                                                     tmp_path: Path) -> None:
    storage = await store_with_datasource(kind, tmp_path)
    await storage.save_dataset(table_dataset("customers", fields=["id"], primary_key=["id"]))
    await storage.save_dataset(table_dataset("orders", fields=["id", "customer_id"], primary_key=["id"], relationships=[
        link("customers", from_columns=["customer_id"], to_columns=["id"])]))
    await storage.create_semantic_model(data_source=DS, name="sales", datasets=["orders"])  # the relationship crosses
    for got in (await storage.load_datasets(data_source=DS))[0]:
        _mutate(got)
    await storage.edit_semantic_model("sales", data_source=DS, add_datasets=["customers"])  # settled into core
    for got in [await storage.get_dataset("orders", data_source=DS), *(await storage.load_datasets(data_source=DS))[0]]:
        assert got is not None
        _mutate(got)
    orders = await storage.get_dataset("orders", data_source=DS)
    assert orders is not None
    assert [r.to for r in orders.relationships] == ["customers"]
    assert await loaded_state(storage) == fresh_state(kind, tmp_path)
