"""The committed 2.1.0 store (``tests/fixtures/upgrade/v2_1_0``) and readers of its stored text.

Datasources, all over one DuckDB file: ``o2o`` / ``o2m`` / ``m2m`` / ``unset`` (one document each, its relationship entry as 2.1
wrote it), ``shop`` (a dataset and a document with the ``dialects`` key), ``payload`` (the key inside a ``SLAYER``
payload), ``casts`` (a document with ``sql: amount::int`` beside a valid document and a dataset), ``agg`` / ``agg_taken``
(a custom aggregation named ``metric``), ``gran`` (a custom granularity named ``metric``).
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import warnings
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import yaml

import slayer.core.warnings as slayer_warnings
from slayer.core.models import SlayerDataset
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_conn import transaction
from slayer.storage.sqlite_storage import SQLiteStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests import _upgrade_corpus as corpus
from tests._storage_upgrade_cli import UpgradeRun, store_path, upgrade

BACKENDS = ["yaml", "sqlite"]
CORPUS = corpus.Corpus.load(
    release="v2_1_0", data_files=("data.duckdb",),
    datasources=("o2o", "o2m", "m2m", "unset", "shop", "payload", "casts", "agg", "agg_taken", "gran"),
)


@contextlib.asynccontextmanager
async def store(tmp: Path, *, backend: str) -> AsyncGenerator[StorageBackend]:
    """A temp copy of the 2.1.0 store over a copy of its data."""
    async with corpus.online(CORPUS, backend=backend, tmp=tmp) as storage:
        yield storage


def reopen(tmp: Path, *, backend: str) -> StorageBackend:
    """A fresh backend over the copy ``store`` made (a process restart)."""
    if backend == "yaml":
        return YAMLStorage(base_dir=str(tmp / "yaml_store"))
    return SQLiteStorage(db_path=str(tmp / "sqlite_store.db"))


def _yaml_path(tmp: Path, *, kind: str, data_source: str, name: str) -> Path:
    return tmp / "yaml_store" / kind / data_source / f"{name}.yaml"


def document_text(tmp: Path, *, backend: str, data_source: str, name: str) -> str:
    """A semantic-model document exactly as stored."""
    if backend == "yaml":
        return _yaml_path(tmp, kind="semantic_models", data_source=data_source, name=name).read_text(encoding="utf-8")
    with transaction(str(tmp / "sqlite_store.db")) as cur:
        [(text,)] = cur.execute("SELECT text FROM semantic_models WHERE data_source = ? AND name = ?",
                                (data_source, name)).fetchall()
    return text


def write_document_text(tmp: Path, *, backend: str, data_source: str, name: str, text: str) -> None:
    """A hand edit of a stored semantic-model document."""
    if backend == "yaml":
        _yaml_path(tmp, kind="semantic_models", data_source=data_source, name=name).write_text(text, encoding="utf-8")
        return
    with transaction(str(tmp / "sqlite_store.db")) as cur:
        cur.execute("UPDATE semantic_models SET text = ? WHERE data_source = ? AND name = ?", (text, data_source, name))


def dataset_text(tmp: Path, *, backend: str, data_source: str, name: str) -> str:
    """A standalone dataset exactly as stored."""
    if backend == "yaml":
        return _yaml_path(tmp, kind="models", data_source=data_source, name=name).read_text(encoding="utf-8")
    with transaction(str(tmp / "sqlite_store.db")) as cur:
        [(data,)] = cur.execute("SELECT data FROM models WHERE data_source = ? AND name = ?",
                                (data_source, name)).fetchall()
    return data


def stored_dataset(tmp: Path, *, backend: str, data_source: str, name: str) -> dict[str, Any]:
    text = dataset_text(tmp, backend=backend, data_source=data_source, name=name)
    return yaml.safe_load(text) if backend == "yaml" else json.loads(text)


def write_stored_dataset(tmp: Path, *, backend: str, data_source: str, doc: dict[str, Any]) -> None:
    """A hand edit of a stored standalone dataset."""
    if backend == "yaml":
        _yaml_path(tmp, kind="models", data_source=data_source, name=doc["name"]).write_text(
            yaml.safe_dump(doc, sort_keys=False), encoding="utf-8")
        return
    with transaction(str(tmp / "sqlite_store.db")) as cur:
        cur.execute("UPDATE models SET data = ? WHERE data_source = ? AND name = ?",
                    (json.dumps(doc), data_source, doc["name"]))


def upgrade_warnings(record: list[warnings.WarningMessage], *, data_source: str) -> list[Any]:
    """The upgrade-needed payloads recorded for documents of ``data_source``."""
    carrier = slayer_warnings.SlayerStoredUpgradeNeededWarning
    payloads = [getattr(w.message, "payload") for w in record if isinstance(w.message, carrier)]
    return [p for p in payloads if p.data_source == data_source]


def future_warnings(record: list[warnings.WarningMessage]) -> list[warnings.WarningMessage]:
    return [w for w in record if issubclass(w.category, FutureWarning)]


async def run_upgrade(storage: StorageBackend, *, data_source: str) -> UpgradeRun:
    """``slayer storage upgrade --data-source <data_source>`` on ``storage``'s store."""
    return await asyncio.to_thread(upgrade, store_path(storage), "--data-source", data_source)


async def load(storage: StorageBackend, *, data_source: str) -> dict[str, SlayerDataset]:
    """Every dataset of ``data_source`` by name; no document may fail to load."""
    loaded, failures = await storage.load_datasets(data_source=data_source)
    assert failures == [], failures
    return {d.name: d for d in loaded}


async def recorded_rows(storage: StorageBackend, key: str) -> list[dict]:
    """The rows the recorded query ``key`` returns now; ``released_rows`` is what 2.1.0 returned."""
    return await corpus.run(CORPUS, storage, key)


def released_rows(key: str) -> list[dict]:
    return CORPUS.expected[key]["rows"]


def slayer_text(entity: dict[str, Any]) -> str:
    """The ``SLAYER`` payloads of a document entity as one JSON text."""
    return json.dumps([e.get("data") for e in entity.get("nonportable_extensions") or []
                       if e.get("vendor_name") == "SLAYER"])
