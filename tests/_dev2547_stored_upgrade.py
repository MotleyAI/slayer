"""The committed 2.1.0 store (``tests/fixtures/upgrade/v2_1_0``) and readers of its stored text.

Datasources, all over one DuckDB file: ``o2o`` / ``o2m`` / ``m2m`` / ``unset`` (one document each, its relationship entry as 2.1
wrote it), ``shop`` (a dataset and a document with the ``dialects`` key), ``payload`` (the key inside a ``SLAYER``
payload), ``casts`` (a document with ``sql: amount::int`` beside a valid document and a dataset), ``agg`` / ``agg_taken``
(a custom aggregation named ``metric``), ``gran`` (a custom granularity named ``metric``), ``resave`` (a document with
``sum(amount)`` and a metric over a custom aggregation), ``flights`` (an old-shape ontology and its mapping).

Readers find a document where 2.1 left it and, once a write or ``slayer storage upgrade`` moved it, in the stored format.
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
    datasources=("o2o", "o2m", "m2m", "unset", "shop", "payload", "casts", "agg", "agg_taken", "gran", "resave", "flights"),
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


def _sqlite(tmp: Path) -> str:
    return str(tmp / "sqlite_store.db")


def _legacy_row(tmp: Path, *, table: str, column: str, data_source: str, name: str) -> str | None:
    """A 2.1 SQLite row's stored text; ``None`` once a write moved it into ``documents``."""
    with transaction(_sqlite(tmp)) as cur:
        hits = cur.execute(f"SELECT {column} FROM {table} WHERE data_source = ? AND name = ?",  # NOSONAR(S2077) — test
                           (data_source, name)).fetchall()
    return hits[0][0] if hits else None


def _stored_files(tmp: Path, *, backend: str, data_source: str) -> dict[str, str]:
    """``{file name: text}`` of ``data_source``'s stored-format documents."""
    if backend == "yaml":
        root = tmp / "yaml_store" / "semantic_models" / data_source
        return {p.name: p.read_text(encoding="utf-8") for p in sorted(root.glob("*.yaml"))} if root.is_dir() else {}
    with transaction(_sqlite(tmp)) as cur:
        return dict(cur.execute("SELECT file_name, text FROM documents WHERE data_source = ?",
                                (data_source,)).fetchall())


def _declared_name(doc: Any, *, dataset: bool) -> str | None:
    """The dataset a dataset document declares (``dataset``), else the model a model document names."""
    if not isinstance(doc, dict) or ("dataset" in doc) != dataset:
        return None
    return doc["dataset"]["name"] if dataset else doc.get("name")


def _stored_file(tmp: Path, *, backend: str, data_source: str, name: str, dataset: bool) -> str:
    """The file name of the stored-format model document (or, with ``dataset``, dataset document) named ``name``."""
    hits = [f for f, t in _stored_files(tmp, backend=backend, data_source=data_source).items()
            if _declared_name(yaml.safe_load(t), dataset=dataset) == name]
    assert len(hits) == 1, f"{name!r} in {data_source!r}: {hits}"
    return hits[0]


def _write_stored_file(tmp: Path, *, backend: str, data_source: str, file: str, text: str) -> None:
    if backend == "yaml":
        (tmp / "yaml_store" / "semantic_models" / data_source / file).write_text(text, encoding="utf-8")
        return
    with transaction(_sqlite(tmp)) as cur:
        cur.execute("UPDATE documents SET text = ? WHERE data_source = ? AND file_name = ?", (text, data_source, file))


def document_text(tmp: Path, *, backend: str, data_source: str, name: str) -> str:
    """A semantic-model document exactly as stored, where 2.1 left it or where a write moved it."""
    if backend == "sqlite" and (text := _legacy_row(tmp, table="semantic_models", column="text",
                                                     data_source=data_source, name=name)) is not None:
        return text
    file = _stored_file(tmp, backend=backend, data_source=data_source, name=name, dataset=False)
    return _stored_files(tmp, backend=backend, data_source=data_source)[file]


def write_document_text(tmp: Path, *, backend: str, data_source: str, name: str, text: str) -> None:
    """A hand edit of a stored semantic-model document."""
    if backend == "sqlite" and _legacy_row(tmp, table="semantic_models", column="text", data_source=data_source,
                                           name=name) is not None:
        with transaction(_sqlite(tmp)) as cur:
            cur.execute("UPDATE semantic_models SET text = ? WHERE data_source = ? AND name = ?",
                        (text, data_source, name))
        return
    file = _stored_file(tmp, backend=backend, data_source=data_source, name=name, dataset=False)
    _write_stored_file(tmp, backend=backend, data_source=data_source, file=file, text=text)


def dataset_text(tmp: Path, *, backend: str, data_source: str, name: str) -> str:
    """A standalone dataset exactly as 2.1 stored it."""
    if backend == "yaml":
        return _yaml_path(tmp, kind="models", data_source=data_source, name=name).read_text(encoding="utf-8")
    text = _legacy_row(tmp, table="models", column="data", data_source=data_source, name=name)
    assert text is not None, f"{name!r} is no longer a 2.1 row of {data_source!r}"
    return text


def stored_dataset(tmp: Path, *, backend: str, data_source: str, name: str) -> dict[str, Any]:
    """A standalone dataset as 2.1 stored it, parsed."""
    text = dataset_text(tmp, backend=backend, data_source=data_source, name=name)
    return yaml.safe_load(text) if backend == "yaml" else json.loads(text)


def dataset_document(tmp: Path, *, backend: str, data_source: str, name: str) -> dict[str, Any]:
    """The dataset document ``slayer storage upgrade`` stored for dataset ``name``, parsed."""
    file = _stored_file(tmp, backend=backend, data_source=data_source, name=name, dataset=True)
    return yaml.safe_load(_stored_files(tmp, backend=backend, data_source=data_source)[file])


def write_stored_dataset(tmp: Path, *, backend: str, data_source: str, doc: dict[str, Any]) -> None:
    """A hand edit of a standalone dataset as 2.1 stored it."""
    if backend == "yaml":
        _yaml_path(tmp, kind="models", data_source=data_source, name=doc["name"]).write_text(
            yaml.safe_dump(doc, sort_keys=False), encoding="utf-8")
        return
    with transaction(_sqlite(tmp)) as cur:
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


def slayer_data(entity: dict[str, Any]) -> dict[str, Any]:
    """The ``data`` of a document entity's one ``SLAYER`` entry."""
    [data] = [e["data"] for e in entity.get("nonportable_extensions") or [] if e.get("vendor_name") == "SLAYER"]
    return data
