"""Stores holding forms no SLayer 2.x release wrote: each pre-2.0 store-opening move, version-1 embeddings and the
integrator's 1.x documents, written verbatim without opening the store.

The pre-2.0 spellings below are deliberate: keep this file out of the vocabulary respelling pass.
"""

from __future__ import annotations

import json
import warnings
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, ConfigDict

from slayer.core.warnings import SlayerStoredUpgradeNeededWarning, StoredUpgradeNeededWarning
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_conn import transaction
from slayer.storage.sqlite_storage import SQLiteStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests._integrator_1x import DATA_SOURCE as DATA_SOURCE  # re-exported for the tests
from tests._integrator_1x import raw_documents
from tests._storage_upgrade_cli import OLD_MEMORY as OLD_MEMORY  # re-exported for the tests
from tests._storage_upgrade_cli import warehouse_datasource, warehouse_db

SQLITE_FILE = "store.db"
EMBEDDER = "test/embedder"
#: Version-1 embedding rows: (canonical_id, the pre-2.0 kind stored); each reads as ``CURRENT_KIND`` of it.
V1_EMBEDDINGS = (
    ("warehouse.orders", "model"), ("warehouse.orders.amount", "column"), ("warehouse.orders.revenue", "measure"),
)
CURRENT_KIND = {"model": "dataset", "column": "field", "measure": "metric"}
#: A memory as the 1.x line stored it, bundling no query.
QUERYLESS_MEMORY = {"version": 4, "id": "m_plain", "learning": "orders ship within a day", "entities": []}

_EMBEDDINGS_DDL = (
    "CREATE TABLE IF NOT EXISTS embeddings (canonical_id TEXT NOT NULL, embedding_model_name TEXT NOT NULL, "
    "entity_kind TEXT NOT NULL, content_hash TEXT NOT NULL, embedding TEXT NOT NULL, created_at TEXT NOT NULL, "
    "PRIMARY KEY (canonical_id, embedding_model_name))"
)


# --------------------------------------------------------------------------- #
# Recorded warnings
# --------------------------------------------------------------------------- #
def future_warnings(record: list[warnings.WarningMessage]) -> list[warnings.WarningMessage]:
    return [w for w in record if issubclass(w.category, FutureWarning)]


def upgrade_warnings(record: list[warnings.WarningMessage]) -> list[warnings.WarningMessage]:
    """The stored-upgrade warnings, whichever their carrier."""
    return [w for w in record if isinstance(w.message, SlayerStoredUpgradeNeededWarning)]


def payload(warning: warnings.WarningMessage) -> StoredUpgradeNeededWarning:
    message = warning.message
    assert isinstance(message, SlayerStoredUpgradeNeededWarning)
    return message.payload


def upgrade_warnings_of(record: list[warnings.WarningMessage], *, kind: str, name: str) -> list[warnings.WarningMessage]:
    return [w for w in upgrade_warnings(record) if (payload(w).document_kind, payload(w).name) == (kind, name)]


def deprecated_lines(stderr: str) -> list[str]:
    return [line for line in stderr.splitlines() if line.startswith("Deprecated: ")]


# --------------------------------------------------------------------------- #
# Raw writers
# --------------------------------------------------------------------------- #
def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def integrator_dataset(name: str) -> dict[str, Any]:
    """The integrator's 1.x (version 15) dataset ``name`` of datasource ``warehouse``."""
    return raw_documents()[name]


def datasource_doc(base: Path, *, version: int) -> dict[str, Any]:
    """Datasource ``warehouse`` at ``version`` over a DuckDB file of the integrator's data under ``base``."""
    return {**warehouse_datasource(warehouse_db(str(base))), "version": version}


def write_yaml_documents(
    base: Path, *, datasources: Sequence[dict[str, Any]] = (), datasets: Sequence[dict[str, Any]] = (),
    memories: Sequence[dict[str, Any]] = (), flat: bool = False,
) -> None:
    """YAML store files written verbatim; ``flat`` puts datasets at ``models/<name>.yaml`` (the pre-v4 layout)."""
    for doc in datasources:
        _write(base / "datasources" / f"{doc['name']}.yaml", yaml.safe_dump(doc, sort_keys=False))
    for doc in datasets:
        folder = base / "models" if flat else base / "models" / doc["data_source"]
        _write(folder / f"{doc['name']}.yaml", yaml.safe_dump(doc, sort_keys=False))
    for mem in memories:
        front = {k: v for k, v in mem.items() if k not in ("id", "learning")}
        _write(base / "memories" / f"{mem['id']}.md", f"---\n{yaml.safe_dump(front)}---\n{mem['learning']}")


def add_v1_embeddings(db_path: Path) -> None:
    """The ``V1_EMBEDDINGS`` rows, as the 1.x refresh wrote them, in the sidecar table at ``db_path``."""
    with transaction(str(db_path)) as conn:
        conn.execute(_EMBEDDINGS_DDL)
        conn.executemany(
            "INSERT INTO embeddings (canonical_id, embedding_model_name, entity_kind, content_hash, embedding, "
            "created_at) VALUES (?, ?, ?, ?, ?, ?)",
            [(cid, EMBEDDER, kind, f"h-{cid}", json.dumps([1.0, 0.5]), "2026-01-01T00:00:00+00:00")
             for cid, kind in V1_EMBEDDINGS],
        )


def embeddings_file(base: Path, *, backend: str) -> Path:
    return base / "embeddings.db" if backend == "yaml" else base / SQLITE_FILE


def pre_v4_sqlite(path: Path, *, datasets: Sequence[dict[str, Any]] = (),
                  datasources: Sequence[dict[str, Any]] = ()) -> None:
    """A SQLite store whose ``models`` table has the pre-v4 schema (keyed by name alone)."""
    with transaction(str(path)) as conn:
        conn.execute("CREATE TABLE models (name TEXT PRIMARY KEY, data TEXT NOT NULL)")
        conn.execute("CREATE TABLE datasources (name TEXT PRIMARY KEY, data TEXT NOT NULL)")
        conn.executemany("INSERT INTO models (name, data) VALUES (?, ?)", [(d["name"], json.dumps(d)) for d in datasets])
        conn.executemany("INSERT INTO datasources (name, data) VALUES (?, ?)",
                         [(d["name"], json.dumps(d)) for d in datasources])


def integer_memory_ids_sqlite(path: Path) -> None:
    """A SQLite store whose memories tables key memories by integer ids, holding one version-1 memory."""
    with transaction(str(path)) as conn:
        conn.executescript("""
            CREATE TABLE memories (id INTEGER PRIMARY KEY, data TEXT NOT NULL);
            CREATE TABLE memory_entities (
                memory_id INTEGER NOT NULL REFERENCES memories(id) ON DELETE CASCADE,
                entity TEXT NOT NULL,
                PRIMARY KEY (memory_id, entity)
            );
        """)
        conn.execute("INSERT INTO memories (id, data) VALUES (?, ?)",
                     (1, json.dumps({"version": 1, "id": 1, "learning": "legacy", "entities": ["warehouse.orders"],
                                     "query": None})))
        conn.execute("INSERT INTO memory_entities (memory_id, entity) VALUES (?, ?)", (1, "warehouse.orders"))


# --------------------------------------------------------------------------- #
# The pre-2.0 store-opening moves
# --------------------------------------------------------------------------- #
def flat_layout(base: Path) -> None:
    write_yaml_documents(base, datasources=[datasource_doc(base, version=2)],
                         datasets=[integrator_dataset("customers")], flat=True)


def memories_yaml(base: Path) -> None:
    write_yaml_documents(base, datasources=[datasource_doc(base, version=3)])
    _write(base / "memories.yaml", yaml.safe_dump([{"id": 1, "learning": "legacy", "entities": [], "version": 2}]))


def legacy_file(filename: str) -> Callable[[Path], None]:
    def build(base: Path) -> None:
        write_yaml_documents(base, datasources=[datasource_doc(base, version=3)])
        _write(base / filename, "{}\n")

    return build


def pre_v4_schema(base: Path) -> None:
    pre_v4_sqlite(base / SQLITE_FILE, datasets=[integrator_dataset("customers")],
                  datasources=[datasource_doc(base, version=2)])


def integer_memory_ids(base: Path) -> None:
    integer_memory_ids_sqlite(base / SQLITE_FILE)


class OpeningMove(BaseModel):
    """A store needing one pre-2.0 store-opening move, built under a directory."""

    model_config = ConfigDict(frozen=True)
    id: str
    backend: str
    build: Callable[[Path], None]
    #: Whether the move left the store as a writable open finds it after the move.
    done: Callable[[Path], bool]


def _gone(*parts: str) -> Callable[[Path], bool]:
    return lambda base: not (base.joinpath(*parts)).exists()


def _sqlite_has(column: str, table: str) -> Callable[[Path], bool]:
    def check(base: Path) -> bool:
        with transaction(str(base / SQLITE_FILE)) as conn:
            return any(row[1] == column for row in conn.execute(f"PRAGMA table_info({table})"))  # NOSONAR(S2077) — test

    return check


def _memory_ids_are_text(base: Path) -> bool:
    with transaction(str(base / SQLITE_FILE)) as conn:
        return [r[2].upper() for r in conn.execute("PRAGMA table_info(memories)") if r[1] == "id"] == ["TEXT"]


OPENING_MOVES = (
    OpeningMove(id="yaml flat layout", backend="yaml", build=flat_layout, done=_gone("models", "customers.yaml")),
    OpeningMove(id="yaml memories.yaml", backend="yaml", build=memories_yaml, done=_gone("memories.yaml")),
    OpeningMove(id="yaml embeddings.yaml", backend="yaml", build=legacy_file("embeddings.yaml"),
                done=_gone("embeddings.yaml")),
    OpeningMove(id="yaml counters.yaml", backend="yaml", build=legacy_file("counters.yaml"),
                done=_gone("counters.yaml")),
    OpeningMove(id="sqlite pre-v4 schema", backend="sqlite", build=pre_v4_schema,
                done=_sqlite_has("data_source", "models")),
    OpeningMove(id="sqlite integer memory ids", backend="sqlite", build=integer_memory_ids, done=_memory_ids_are_text),
)
OPENING_MOVE_IDS = {move.id: move for move in OPENING_MOVES}


def open_store(base: Path, *, backend: str, read_only: bool = False) -> StorageBackend:
    if backend == "yaml":
        return YAMLStorage(base_dir=str(base), read_only=read_only)
    return SQLiteStorage(db_path=str(base / SQLITE_FILE), read_only=read_only)


# --------------------------------------------------------------------------- #
# Pre-2.0 documents
# --------------------------------------------------------------------------- #
def warehouse_documents(base: Path, *, backend: str, datasets: tuple[str, ...] = ("customers",),
                        datasource_version: int = 2, memories: tuple[dict[str, Any], ...] = (OLD_MEMORY,)) -> None:
    """The integrator's 1.x ``datasets``, ``memories`` and datasource ``warehouse`` at ``datasource_version``, in a store
    of the current layout."""
    docs = [integrator_dataset(name) for name in datasets]
    datasource = datasource_doc(base, version=datasource_version)
    if backend == "yaml":
        write_yaml_documents(base, datasources=[datasource], datasets=docs, memories=memories)
        return
    SQLiteStorage(db_path=str(base / SQLITE_FILE))
    with transaction(str(base / SQLITE_FILE)) as conn:
        conn.execute("INSERT INTO datasources (name, data) VALUES (?, ?)", (datasource["name"], json.dumps(datasource)))
        conn.executemany("INSERT INTO models (data_source, name, data) VALUES (?, ?, ?)",
                         [(d["data_source"], d["name"], json.dumps(d)) for d in docs])
        conn.executemany("INSERT INTO memories (id, data) VALUES (?, ?)", [(m["id"], json.dumps(m)) for m in memories])


def pre_2_0_store(base: Path, *, backend: str) -> None:
    """Every pre-2.0 form at once: the integrator's version-15 datasets in the pre-v4 layout, a version-4 memory (an
    integer-keyed version-1 memory in SQLite), a version-2 datasource and version-1 embeddings."""
    datasets = [integrator_dataset(name) for name in ("orders", "customers")]
    datasource = datasource_doc(base, version=2)
    if backend == "yaml":
        write_yaml_documents(base, datasources=[datasource], datasets=datasets, memories=[OLD_MEMORY], flat=True)
    else:
        pre_v4_sqlite(base / SQLITE_FILE, datasets=datasets, datasources=[datasource])
        integer_memory_ids_sqlite(base / SQLITE_FILE)
    add_v1_embeddings(embeddings_file(base, backend=backend))

