"""Shared helpers for the per-file stored-format tests: stores of linked datasets, counters of the work a save or load
does, outside edits of the stored documents, and a load in a fresh process."""

from __future__ import annotations

import builtins
import io
import json
import os
import re
import sqlite3
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
import yaml
from pydantic import BaseModel

from slayer.core import document_text, ossie_validity
from slayer.core.models import SlayerDataset
from slayer.core.semantic_model import OSSIE_VERSION
from slayer.storage import content_fingerprint, semantic_models, stored_layout
from slayer.storage.base import StorageBackend
from slayer.storage.ossie_render import OssieRenderer
from slayer.storage.sqlite_conn import open_connection
from tests._stored_format_fixtures import DS, folder, sqlite_path, store_with_datasource

REPO = Path(__file__).resolve().parent.parent
FIELDS = ["id", "parent_id", *(f"c{i}" for i in range(1, 8))]


# --------------------------------------------------------------------------- #
# Stores of linked datasets
# --------------------------------------------------------------------------- #
def ossie_dataset(i: int, *, token: str = "") -> dict[str, Any]:
    """Dataset ``t<i>``: nine fields reading same-named columns of table ``t<i>``, described as ``token``."""
    return {"name": f"t{i}", "source": f"t{i}", "description": token or f"t{i}", "primary_key": ["id"],
            "fields": [{"name": f, "expression": {"sql": f}} for f in FIELDS]}


def ossie_relationship(i: int) -> dict[str, Any]:
    """``t<i>.parent_id`` → ``t<i-1>.id``."""
    return {"name": f"t{i}_parent", "from": f"t{i}", "to": f"t{i - 1}", "from_columns": ["parent_id"],
            "to_columns": ["id"]}


async def linked_store(kind: str, base: Path, *, n: int) -> StorageBackend:
    """A store whose datasource model holds ``t0`` … ``t<n-1>``, each in its own dataset document and each but the
    first relating to the one before it. Each dataset is described by ``base``: no other store holds its texts, so
    no content cache of another test serves them."""
    base.mkdir(parents=True, exist_ok=True)
    storage = await store_with_datasource(kind, base)
    await storage.store_split_model(data_source=DS, document={
        "version": OSSIE_VERSION, "name": DS, "datasets": [ossie_dataset(i, token=str(base)) for i in range(n)],
        "relationships": [ossie_relationship(i) for i in range(1, n)]})
    return storage


# --------------------------------------------------------------------------- #
# Work counters
# --------------------------------------------------------------------------- #
class Work(BaseModel):
    """The work counted since the last :meth:`reset`."""

    #: Stored documents read: YAML files opened for reading, SQLite document rows fetched.
    reads: list[str] = []
    #: Stored documents written: YAML files replaced, SQLite document rows inserted or updated (by file name).
    writes: list[str] = []
    #: Texts parsed (a parse cache hit is no parse).
    parses: list[str] = []
    #: Datasets built from their Ossie entries.
    builds: list[str] = []
    #: Datasets and relationships whose Ossie validity is evaluated.
    pieces: list[str] = []
    #: Peers rendered by admission.
    renders: list[str] = []
    #: Datasets deep-copied.
    copies: list[str] = []

    def reset(self) -> None:
        for name in type(self).model_fields:
            getattr(self, name).clear()

    def counts(self) -> dict[str, int]:
        return {name: len(getattr(self, name)) for name in type(self).model_fields}


_DOCUMENT_SELECT = re.compile(r"^\s*SELECT\b(?P<columns>.*?)\bFROM\s+(documents|semantic_models)\b", re.I | re.S)
_DOCUMENT_WRITE = re.compile(r"^\s*(INSERT|REPLACE|UPDATE)\b.*?\b(INTO\s+)?documents\b", re.I | re.S)


def _sqlite_classes(work: Work) -> type[sqlite3.Connection]:
    class Cursor(sqlite3.Cursor):
        reading = False

        def execute(self, sql: str, parameters: Any = (), /) -> Cursor:  # type: ignore[override]
            match = _DOCUMENT_SELECT.match(sql)
            self.reading = match is not None and re.search(r"\btext\b", match["columns"], re.I) is not None
            if _DOCUMENT_WRITE.match(sql):
                work.writes.append(next((p for p in parameters if isinstance(p, str) and p.endswith(".yaml")), sql))
            return super().execute(sql, parameters)

        def _seen(self, rows: list[Any]) -> list[Any]:
            if self.reading:
                work.reads.extend(next((v for v in r if isinstance(v, str) and v.endswith(".yaml")), "?") for r in rows)
            return rows

        def fetchone(self) -> Any:
            row = super().fetchone()
            return self._seen([row])[0] if row is not None else None

        def fetchall(self) -> list[Any]:
            return self._seen(super().fetchall())

        def fetchmany(self, size: int | None = None) -> list[Any]:
            return self._seen(super().fetchmany(size) if size is not None else super().fetchmany())

        def __next__(self) -> Any:
            return self._seen([super().__next__()])[0]

    class Connection(sqlite3.Connection):
        def cursor(self, factory: Any = Cursor) -> Any:  # type: ignore[override]
            return super().cursor(factory)

        def execute(self, sql: str, parameters: Any = (), /) -> Any:  # type: ignore[override]
            return self.cursor().execute(sql, parameters)

    return Connection


def counting(monkeypatch: pytest.MonkeyPatch, *, kind: str, base: Path) -> Work:
    """Count the work every storage over ``base`` does from now on. Files are settled at once: the racy window
    (``content_fingerprint.RACY_NS``, read when used) is zero, so a stat sweep trusts a file written a moment ago."""
    work = Work()
    monkeypatch.setattr(content_fingerprint, "RACY_NS", 0)
    if kind == "yaml":
        root = str(folder(base).resolve())
        real_open = builtins.open

        def opened(file: Any, mode: str = "r", *args: Any, **kwargs: Any) -> Any:
            if isinstance(file, (str, os.PathLike)) and not set(mode) & set("wax+"):
                path = os.path.realpath(file)
                name = os.path.basename(path)
                if os.path.dirname(path) == root and not name.startswith(".") and not name.endswith(".lock"):
                    work.reads.append(name)
            return real_open(file, mode, *args, **kwargs)

        monkeypatch.setattr(builtins, "open", opened)
        monkeypatch.setattr(io, "open", opened)
        real_replace = os.replace

        def replaced(src: Any, dst: Any, *args: Any, **kwargs: Any) -> Any:
            path = os.path.realpath(dst)
            if os.path.dirname(path) == root and not os.path.basename(path).startswith("."):
                work.writes.append(os.path.basename(path))
            return real_replace(src, dst, *args, **kwargs)

        monkeypatch.setattr(os, "replace", replaced)
    else:
        real_connect = sqlite3.connect
        factory = _sqlite_classes(work)
        monkeypatch.setattr(sqlite3, "connect", lambda *a, **kw: real_connect(*a, factory=factory, **kw))
    real_parse = document_text._parsed
    monkeypatch.setattr(document_text, "_parsed", lambda text: work.parses.append(text) or real_parse(text))
    real_build = semantic_models._dataset

    def built(dataset: Any, **kwargs: Any) -> Any:
        work.builds.append(dataset.name)
        return real_build(dataset, **kwargs)

    monkeypatch.setattr(semantic_models, "_dataset", built)
    real_keys, real_refs = ossie_validity._dataset_keys, ossie_validity._relationship_references
    monkeypatch.setattr(ossie_validity, "_dataset_keys",
                        lambda dataset, model: work.pieces.append(dataset["name"]) or real_keys(dataset, model))
    monkeypatch.setattr(ossie_validity, "_relationship_references",
                        lambda rel, **kw: work.pieces.append(rel["name"]) or real_refs(rel, **kw))
    real_fixed, real_rendered = OssieRenderer._fixed_dataset, OssieRenderer._dataset
    monkeypatch.setattr(OssieRenderer, "_fixed_dataset",
                        lambda self, name, entity: work.renders.append(name) or real_fixed(self, name, entity))
    monkeypatch.setattr(OssieRenderer, "_dataset",
                        lambda self, name, *a, **kw: work.renders.append(name) or real_rendered(self, name, *a, **kw))
    real_copy = SlayerDataset.model_copy

    def copied(self: SlayerDataset, *, update: Any = None, deep: bool = False) -> SlayerDataset:
        if deep:
            work.copies.append(self.name)
        return real_copy(self, update=update, deep=deep)

    monkeypatch.setattr(SlayerDataset, "model_copy", copied)
    return work


# --------------------------------------------------------------------------- #
# Outside edits
# --------------------------------------------------------------------------- #
def stored_text(kind: str, base: Path, file: str, *, data_source: str = DS) -> str | None:
    """Stored document ``file``'s text, read outside SLayer; ``None`` when absent."""
    if kind == "yaml":
        path = folder(base, data_source=data_source) / file
        return path.read_text(encoding="utf-8") if path.exists() else None
    with open_connection(sqlite_path(base)) as con:
        row = con.execute("SELECT text FROM documents WHERE data_source = ? AND file_name = ?",
                          (data_source, file)).fetchone()
    return row[0] if row else None


def put(kind: str, base: Path, file: str, text: str, *, data_source: str = DS) -> None:
    """Write stored document ``file`` outside SLayer."""
    if kind == "yaml":
        (folder(base, data_source=data_source) / file).write_text(text, encoding="utf-8")
        return
    with open_connection(sqlite_path(base)) as con:
        con.execute("INSERT OR REPLACE INTO documents (data_source, file_name, text) VALUES (?, ?, ?)",
                    (data_source, file, text))
        con.commit()


def drop(kind: str, base: Path, file: str, *, data_source: str = DS) -> None:
    """Delete stored document ``file`` outside SLayer."""
    if kind == "yaml":
        (folder(base, data_source=data_source) / file).unlink()
        return
    with open_connection(sqlite_path(base)) as con:
        con.execute("DELETE FROM documents WHERE data_source = ? AND file_name = ?", (data_source, file))
        con.commit()


def edit_yaml(kind: str, base: Path, file: str, change: Callable[[Any], Any], *, data_source: str = DS) -> None:
    """Rewrite stored document ``file`` outside SLayer as ``change(its data)`` dumped by PyYAML."""
    text = stored_text(kind, base, file, data_source=data_source)
    assert text is not None, file
    put(kind, base, file, yaml.safe_dump(change(yaml.safe_load(text)), sort_keys=False),
        data_source=data_source)


# --------------------------------------------------------------------------- #
# What a store loads
# --------------------------------------------------------------------------- #
async def loaded_state(storage: StorageBackend, *, data_source: str = DS) -> dict[str, Any]:
    """Everything a load of ``data_source`` reports, as JSON-ready data; the error, when the load raises."""
    try:
        return await _loaded_state(storage, data_source=data_source)
    except Exception as exc:  # noqa: BLE001 — a load that raises is a state too
        return {"error": [type(exc).__name__, str(exc)]}


async def _loaded_state(storage: StorageBackend, *, data_source: str) -> dict[str, Any]:
    datasets, failures = await storage.load_datasets(data_source=data_source)
    return {
        "datasets": sorted((d.model_dump(mode="json") for d in datasets), key=lambda d: (d["name"], json.dumps(d))),
        "failures": sorted([f.kind, f.name, str(f)] for f in failures),
        "metrics": sorted([m.name, m.semantic_model, str(m.expression)]
                          for m in await storage.list_model_scoped_metrics(data_source)),
        "models": sorted(list(i) for i in await storage.list_semantic_models(data_source)),
        "ignored": sorted(await storage.ignored_entities(data_source)),
    }


def fresh_state(kind: str, base: Path, *, data_source: str = DS) -> dict[str, Any]:
    """:func:`loaded_state` of the store at ``base``, loaded by a new process: no cache of this one takes part."""
    out = subprocess.run([sys.executable, "-m", "tests._fresh_load", kind, str(base), data_source], cwd=REPO,
                         capture_output=True, text=True, check=False)
    assert out.returncode == 0, out.stderr
    return json.loads(out.stdout)


def stored_yaml(path: Path) -> stored_layout.Folder:
    """The YAML folder at ``path`` as a :class:`Folder`."""
    return stored_layout.Folder(data_source=path.name, texts={
        p.name: p.read_text(encoding="utf-8") for p in sorted(path.iterdir())
        if p.is_file() and not p.name.startswith(".") and p.suffix != ".lock"})
