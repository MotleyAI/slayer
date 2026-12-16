"""A stored query's ``filter`` upgrades silently to ``filters``; a current stored query saves back byte for byte.

Corpus: ``tests/fixtures/stored_query_filter_v22/`` holds a YAML and a SQLite store written at ``SlayerQuery`` v22.

Spec: models/stored-upgrade › A stored query's filter upgrades to filters.
"""

from __future__ import annotations

import shutil
from pathlib import Path

import pytest
import yaml

from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery, query_stages
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_conn import transaction
from slayer.storage.migrations import CURRENT_VERSIONS, migrate
from slayer.storage.sqlite_storage import SQLiteStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests._deprecated_input_helpers import deprecations, recorded
from tests._engine_helpers import owned_query_engine
from tests._stored_upgrade_fixtures import BACKENDS, DS, parsed, storage_texts

CORPUS = Path(__file__).parent / "fixtures" / "stored_query_filter_v22"
SEED = """
CREATE TABLE orders (id INTEGER PRIMARY KEY, status TEXT, amount INTEGER);
INSERT INTO orders VALUES (1, 'paid', 100), (2, 'paid', 50), (3, 'open', -5), (4, 'open', 20);
"""


async def _corpus_store(backend: str, tmp_path: Path) -> StorageBackend:
    """A copy of the v22 ``backend`` store, its datasource pointed at a seeded SQLite file."""
    database = tmp_path / "shop.sqlite"
    with transaction(database) as connection:
        connection.executescript(SEED)
    if backend == "yaml":
        shutil.copytree(CORPUS / "yaml", tmp_path / "store")
        storage: StorageBackend = YAMLStorage(base_dir=str(tmp_path / "store"))
    else:
        shutil.copyfile(CORPUS / "store.db", tmp_path / "store.db")
        storage = SQLiteStorage(db_path=str(tmp_path / "store.db"))
    await storage.save_datasource(DatasourceConfig(name=DS, type="sqlite", database=str(database)))
    return storage


def test_the_corpus_is_written_at_v22() -> None:
    for path in (CORPUS / "yaml" / "semantic_models" / DS).glob("*.dataset.yaml"):
        for stage in _stored_stages(yaml.safe_load(path.read_text(encoding="utf-8"))):
            assert stage["version"] == 22
            assert "filter" in stage
            assert "filters" not in stage


def test_slayer_query_is_at_v24() -> None:
    assert CURRENT_VERSIONS["SlayerQuery"] == 24


def test_a_migration_below_v23_reads_the_stored_filter() -> None:
    """The v21 step rewrites a stored query's ``filter`` texts before v23 renames the key."""
    migrated = migrate("SlayerQuery", {"version": 21, "population": "orders", "metrics": ["count(orders.*)"],
                                       "filter": ["metric(orders.amount) > 1"]})
    assert migrated["filters"] == ["metric_aggregation(orders.amount) > 1"]
    assert "filter" not in migrated


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_saved_query_written_with_filter_loads(tmp_path: Path, backend: str) -> None:
    """A saved query written with filter loads as ``filters``, its shape kept, with no FutureWarning."""
    storage = await _corpus_store(backend, tmp_path)
    with recorded() as caught:
        paid = await storage.get_dataset("paid_by_status", data_source=DS)
        positive = await storage.get_dataset("positive", data_source=DS)
        memory = await storage.get_memory("paid")
    assert deprecations(caught) == []
    assert paid is not None
    assert positive is not None
    assert memory.query is not None
    [paid_stage] = query_stages(paid.source_queries)
    [positive_stage] = query_stages(positive.source_queries)
    assert paid_stage.filters == ["orders.status = 'paid'"]
    assert positive_stage.filters == "orders.amount > 0"
    assert memory.query.filters == ["orders.status = 'paid'"]
    assert "filter" not in paid_stage.model_dump(mode="json")


@pytest.mark.parametrize("backend", BACKENDS)
async def test_upgraded_queries_return_their_rows(tmp_path: Path, backend: str) -> None:
    storage = await _corpus_store(backend, tmp_path)
    async with owned_query_engine(storage=storage) as engine:
        with recorded() as caught:
            paid = await engine.execute("paid_by_status")
            positive = await engine.execute("positive")
    assert deprecations(caught) == []
    assert [list(row.values()) for row in paid.data] == [["paid", 150]]
    assert [list(row.values()) for row in positive.data] == [[3]]


@pytest.mark.parametrize("backend", BACKENDS)
async def test_an_upgraded_saved_query_is_persisted_with_filters(tmp_path: Path, backend: str) -> None:
    storage = await _corpus_store(backend, tmp_path)
    dataset = await storage.get_dataset("paid_by_status", data_source=DS)
    assert dataset is not None
    await storage.save_dataset(dataset, _validate=False)
    (stage,) = _stored_stages(yaml.safe_load(_text(storage, "paid_by_status")))
    assert stage["version"] == 24
    assert stage["filters"] == ["orders.status = 'paid'"]
    assert "filter" not in stage


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_current_stored_query_round_trips(tmp_path: Path, backend: str) -> None:
    """A current stored query round-trips: loaded and saved unchanged, its stored text is unchanged."""
    storage = await _corpus_store(backend, tmp_path)
    await storage.save_dataset(SlayerDataset(name="paid_now", data_source=DS, source_queries=[
        SlayerQuery.model_validate({"population": "orders", "metrics": ["count(orders.*)"],
                                    "filters": ["orders.status = 'paid'"]})]), _validate=False)
    before = _text(storage, "paid_now")
    (stage,) = _stored_stages(yaml.safe_load(before))
    assert (stage["version"], stage["filters"]) == (24, ["orders.status = 'paid'"])
    loaded = await storage.get_dataset("paid_now", data_source=DS)
    assert loaded is not None
    await storage.save_dataset(loaded, _validate=False)
    assert _text(storage, "paid_now") == before


def _text(storage: StorageBackend, name: str) -> str:
    """The stored text of dataset ``name``'s document."""
    (text,) = [t for t in storage_texts(storage, data_source=DS).values()
               if isinstance(d := parsed(t), dict) and isinstance(d.get("dataset"), dict)
               and d["dataset"].get("name") == name]
    return text


def _stored_stages(document: dict) -> list[dict]:
    """A stored dataset document's saved query stages, from its ``SLAYER`` entry."""
    for entry in document["dataset"].get("nonportable_extensions") or []:
        if entry.get("vendor_name") == "SLAYER":
            return ((entry["data"].get("source") or {}).get("source_queries")) or []
    return []
