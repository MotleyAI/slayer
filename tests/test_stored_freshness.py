"""Reads see every change to the stored documents, made outside SLayer or by another storage instance, and read again
only the documents that changed."""

from __future__ import annotations

import asyncio
import builtins
import io
import json
import os
import shutil
import threading
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core import document_text
from slayer.core.models import DatasourceConfig
from slayer.storage import content_fingerprint, sqlite_conn, yaml_storage
from slayer.storage.content_fingerprint import StatKey
from slayer.storage.sqlite_conn import open_connection
from slayer.storage.sqlite_storage import BUSY_TIMEOUT_SECONDS
from tests._per_file_fixtures import (
    FIELDS, counting, drop, edit_yaml, fresh_state, linked_store, loaded_state, ossie_dataset, put, stored_text,
)
from tests._stored_format_fixtures import (
    DS, STORAGES, dataset_documents, folder, link, make_storage, model_file, sqlite_path, table_dataset, texts,
)
from tests._stored_upgrade_fixtures import regions_v10

FREEZE = Path(__file__).parent / "fixtures" / "format_freeze"


def _with_field(doc: dict[str, Any]) -> dict[str, Any]:
    doc["dataset"]["fields"].append({"name": "added", "expression": {"sql": "added"}})
    return doc


def _fields(dataset: Any) -> list[str]:
    return [f.name for f in dataset.fields]


# ---- outside edits ------------------------------------------------------------


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_dataset_document_edited_outside_is_read_alone(kind: str, tmp_path: Path,
                                                               monkeypatch: pytest.MonkeyPatch) -> None:
    storage = await linked_store(kind, tmp_path, n=80)
    assert await storage.get_dataset("t5", data_source=DS) is not None
    work = counting(monkeypatch, kind=kind, base=tmp_path)
    edit_yaml(kind, tmp_path, "t5.dataset.yaml", _with_field)
    work.reset()
    found = await storage.get_dataset("t5", data_source=DS)
    assert found is not None
    assert _fields(found) == [*FIELDS, "added"]
    assert work.reads == ["t5.dataset.yaml"]


async def test_an_edit_within_the_timestamp_granularity_is_seen(tmp_path: Path) -> None:
    storage = await linked_store("yaml", tmp_path, n=2)
    path = folder(tmp_path) / "t1.dataset.yaml"
    assert (await storage.get_dataset("t1", data_source=DS)) is not None
    held = os.stat(path)
    text = path.read_text(encoding="utf-8")
    rewritten = text.replace(f"description: {tmp_path}", "description: " + "x" * len(str(tmp_path)))
    assert rewritten != text
    assert len(rewritten) == len(text)
    with open(path, "r+", encoding="utf-8") as f:  # in place: same inode
        f.write(rewritten)
    os.utime(path, ns=(held.st_atime_ns, held.st_mtime_ns))
    found = await storage.get_dataset("t1", data_source=DS)
    assert found is not None
    assert found.description == "x" * len(str(tmp_path))


def _model_doc(kind: str, base: Path) -> tuple[str, dict[str, Any]]:
    file = model_file(kind, base, DS)
    text = stored_text(kind, base, file)
    assert text is not None
    return file, yaml.safe_load(text)


def _put_model(kind: str, base: Path, file: str, doc: dict[str, Any]) -> None:
    put(kind, base, file, yaml.safe_dump(doc, sort_keys=False))


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_dataset_document_added_and_one_deleted_outside_are_seen(kind: str, tmp_path: Path) -> None:
    storage = await linked_store(kind, tmp_path, n=5)
    assert len((await storage.load_datasets(data_source=DS))[0]) == 5
    file, doc = _model_doc(kind, tmp_path)
    doc["datasets"] = [r for r in doc["datasets"] if r["name"] != "t4"] + [
        {"name": "t5", "iri": "t5.dataset.yaml"}]
    doc["relationships"] = [r for r in doc["relationships"] if "t4" not in (r["from"], r["to"])]
    drop(kind, tmp_path, "t4.dataset.yaml")
    put(kind, tmp_path, "t5.dataset.yaml", yaml.safe_dump({"version": doc["version"], "dataset": ossie_dataset(5)},
                                                           sort_keys=False))
    _put_model(kind, tmp_path, file, doc)
    names = sorted(d.name for d in (await storage.load_datasets(data_source=DS))[0])
    assert names == ["t0", "t1", "t2", "t3", "t5"]
    assert await storage.ignored_entities(DS) == []


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_dataset_document_deleted_and_recreated_at_once_is_read_again(kind: str, tmp_path: Path) -> None:
    storage = await linked_store(kind, tmp_path, n=5)
    held = stored_text(kind, tmp_path, "t4.dataset.yaml")
    assert held is not None
    assert await storage.delete_dataset("t4", data_source=DS)
    assert await storage.get_dataset("t4", data_source=DS) is None
    file, doc = _model_doc(kind, tmp_path)
    doc["datasets"].append({"name": "t4", "iri": "t4.dataset.yaml"})
    put(kind, tmp_path, "t4.dataset.yaml", held.replace(str(tmp_path), "y" * len(str(tmp_path))))
    _put_model(kind, tmp_path, file, doc)
    found = await storage.get_dataset("t4", data_source=DS)
    assert found is not None
    assert found.description == "y" * len(str(tmp_path))


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_dataset_document_renamed_outside_is_read_under_its_new_name(kind: str, tmp_path: Path) -> None:
    storage = await linked_store(kind, tmp_path, n=5)
    before = await loaded_state(storage)
    file, doc = _model_doc(kind, tmp_path)
    text = stored_text(kind, tmp_path, "t4.dataset.yaml")
    assert text is not None
    drop(kind, tmp_path, "t4.dataset.yaml")
    put(kind, tmp_path, "moved.dataset.yaml", text)
    doc["datasets"] = [r if r["name"] != "t4" else {"name": "t4", "iri": "moved.dataset.yaml"}
                       for r in doc["datasets"]]
    _put_model(kind, tmp_path, file, doc)
    assert await loaded_state(storage) == before
    assert "moved.dataset.yaml" in texts(kind, tmp_path)


async def test_a_file_changed_while_read_is_read_again(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    storage = await linked_store("yaml", tmp_path, n=3)
    assert await storage.get_dataset("t1", data_source=DS) is not None
    target = str((folder(tmp_path) / "t1.dataset.yaml").resolve())
    newest = (folder(tmp_path) / "t1.dataset.yaml").read_text(encoding="utf-8").replace(str(tmp_path), "newest")
    edit_yaml("yaml", tmp_path, "t1.dataset.yaml", lambda d: {**d, "dataset": {**d["dataset"], "description": "older"}})
    real_open = builtins.open
    pending = [True]

    class EditedAfterRead:
        """A handle whose file is rewritten as soon as it has been read."""

        def __init__(self, handle: Any) -> None:
            self.handle = handle

        def __enter__(self) -> EditedAfterRead:
            return self

        def __exit__(self, *exc: object) -> None:
            self.handle.close()

        def __getattr__(self, name: str) -> Any:
            return getattr(self.handle, name)

        def read(self, *args: Any) -> Any:
            out = self.handle.read(*args)
            Path(target).write_text(newest, encoding="utf-8")
            return out

    def opened(file: Any, mode: str = "r", *args: Any, **kwargs: Any) -> Any:
        handle = real_open(file, mode, *args, **kwargs)
        if pending and isinstance(file, (str, os.PathLike)) and os.path.realpath(file) == target and "w" not in mode:
            pending.clear()
            return EditedAfterRead(handle)
        return handle

    monkeypatch.setattr(builtins, "open", opened)
    monkeypatch.setattr(io, "open", opened)
    during = await storage.get_dataset("t1", data_source=DS)
    assert not pending, "the file was never read"
    monkeypatch.undo()
    after = await storage.get_dataset("t1", data_source=DS)
    assert during is not None
    assert after is not None
    assert (during.description, after.description) == ("newest", "newest")


async def test_the_files_a_save_wrote_are_read_again_under_a_lagging_file_clock(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def lagging(path: str) -> StatKey:
        ino, size, mtime, ctime = content_fingerprint.stat_key(path)
        return ino, size, mtime - 1_000_000_000, ctime - 1_000_000_000

    monkeypatch.setattr(yaml_storage, "stat_key", lagging)
    storage = await linked_store("yaml", tmp_path, n=2)
    await storage.get_dataset("t0", data_source=DS)
    work = counting(monkeypatch, kind="yaml", base=tmp_path)
    await storage.get_dataset("t0", data_source=DS)
    work.reset()
    await storage.save_dataset(table_dataset("t2", fields=FIELDS, primary_key=["id"], relationships=[
        link("t1", from_columns=["parent_id"], to_columns=["id"])]))
    assert await storage.get_dataset("t2", data_source=DS) is not None
    assert sorted(work.reads) == sorted([model_file("yaml", tmp_path, DS), "t2.dataset.yaml"])


# ---- SQLite rows changed by another client ------------------------------------------


def _raw(base: Path, sql: str, params: tuple[Any, ...] = ()) -> None:
    with open_connection(sqlite_path(base)) as con:
        con.execute(sql, params)
        con.commit()


async def test_rows_inserted_and_deleted_by_another_client_are_seen(tmp_path: Path) -> None:
    storage = await linked_store("sqlite", tmp_path, n=5)
    assert len((await storage.load_datasets(data_source=DS))[0]) == 5
    file, doc = _model_doc("sqlite", tmp_path)
    doc["datasets"] = [r for r in doc["datasets"] if r["name"] != "t4"] + [
        {"name": "t5", "iri": "t5.dataset.yaml"}]
    doc["relationships"] = [r for r in doc["relationships"] if "t4" not in (r["from"], r["to"])]
    _raw(tmp_path, "DELETE FROM documents WHERE file_name = ?", ("t4.dataset.yaml",))
    _raw(tmp_path, "INSERT INTO documents (data_source, file_name, text) VALUES (?, ?, ?)",
         (DS, "t5.dataset.yaml", yaml.safe_dump({"version": doc["version"], "dataset": ossie_dataset(5)})))
    _raw(tmp_path, "UPDATE documents SET text = ? WHERE file_name = ?", (yaml.safe_dump(doc, sort_keys=False), file))
    assert sorted(d.name for d in (await storage.load_datasets(data_source=DS))[0]) == ["t0", "t1", "t2", "t3", "t5"]


async def test_rows_moved_to_another_datasource_by_another_client_are_seen(tmp_path: Path) -> None:
    storage = await linked_store("sqlite", tmp_path, n=3)
    await storage.save_datasource(DatasourceConfig(name="other", type="duckdb", database=str(tmp_path / "o.duckdb")))
    assert await storage.list_datasets(DS) == ["t0", "t1", "t2"]
    assert await storage.list_datasets("other") == []
    _raw(tmp_path, "UPDATE documents SET data_source = 'other' WHERE data_source = ?", (DS,))
    assert await storage.list_datasets(DS) == []
    assert sorted(await storage.list_datasets("other")) == ["t0", "t1", "t2"]


async def test_2_0_rows_written_by_another_client_are_seen(tmp_path: Path) -> None:
    storage = await linked_store("sqlite", tmp_path, n=2)
    assert await storage.get_dataset("regions", data_source=DS) is None
    _raw(tmp_path, "INSERT INTO models (data_source, name, data) VALUES (?, ?, ?)",
         (DS, "regions", json.dumps(regions_v10())))
    found = await storage.get_dataset("regions", data_source=DS)
    assert found is not None
    _raw(tmp_path, "INSERT INTO semantic_models (data_source, name, text) VALUES (?, ?, ?)",
         (DS, "legacy", yaml.safe_dump({"version": "0.3.0.dev0", "name": "legacy",
                                        "datasets": [ossie_dataset(9)]})))
    assert ("legacy" in [n for _, n in await storage.list_semantic_models(DS)])
    assert await storage.get_dataset("t9", data_source=DS) is not None
    _raw(tmp_path, "DELETE FROM models WHERE name = 'regions'")
    assert await storage.get_dataset("regions", data_source=DS) is None


# ---- another storage instance ---------------------------------------------------------


@pytest.mark.parametrize("kind", STORAGES)
async def test_another_instances_save_is_kept_by_the_next_save(kind: str, tmp_path: Path) -> None:
    first = await linked_store(kind, tmp_path, n=3)
    second = make_storage(kind, tmp_path)
    await first.load_datasets(data_source=DS)
    await second.load_datasets(data_source=DS)
    await second.save_dataset(table_dataset("from_second"))
    await first.save_dataset(table_dataset("from_first"))
    declared = sorted(d["dataset"]["name"] for d in dataset_documents(kind, tmp_path).values())
    assert declared == ["from_first", "from_second", "t0", "t1", "t2"]
    assert await first.get_dataset("from_second", data_source=DS) is not None
    assert await loaded_state(first) == await loaded_state(make_storage(kind, tmp_path))


@pytest.mark.parametrize("kind", STORAGES)
async def test_another_instances_edit_of_the_saved_dataset_is_not_lost(kind: str, tmp_path: Path) -> None:
    first = await linked_store(kind, tmp_path, n=3)
    second = make_storage(kind, tmp_path)
    t2 = await first.get_dataset("t2", data_source=DS)
    other = await second.get_dataset("t1", data_source=DS)
    assert t2 is not None
    assert other is not None
    await second.save_dataset(other.model_copy(update={"description": "by second"}))
    await first.save_dataset(t2.model_copy(update={"description": "by first"}))
    state = {d.name: d.description for d in (await make_storage(kind, tmp_path).load_datasets(data_source=DS))[0]}
    assert (state["t1"], state["t2"]) == ("by second", "by first")


# ---- the SQLite schema of this change ---------------------------------------------------


def _schema(path: Path) -> tuple[list[str], list[tuple[str, str]]]:
    with open_connection(path) as con:
        columns = [r[1] for r in con.execute("PRAGMA table_info(documents)")]
        triggers = sorted(con.execute("SELECT name, tbl_name FROM sqlite_master WHERE type = 'trigger'").fetchall())
    return columns, triggers


async def test_a_store_written_before_revisions_gains_them_once(tmp_path: Path) -> None:
    db = sqlite_path(tmp_path)
    shutil.copy(FREEZE / "store.db", db)
    storage = make_storage("sqlite", tmp_path)
    before = await loaded_state(storage)
    columns, triggers = _schema(db)
    assert "revision" in columns
    assert {table for _, table in triggers} >= {"documents", "semantic_models", "models"}
    with open_connection(db) as con:
        assert con.execute("SELECT COUNT(*) FROM documents WHERE revision IS NULL").fetchone() == (0,)
    reopened = make_storage("sqlite", tmp_path)
    assert _schema(db) == (columns, triggers)
    assert await loaded_state(reopened) == before
    edit_yaml("sqlite", tmp_path, "returns.dataset.yaml", lambda d: {**d, "dataset": {**d["dataset"],
                                                                                     "description": "edited"}})
    found = await reopened.get_dataset("returns", data_source=DS)
    assert found is not None
    assert found.description == "edited"
    _raw(tmp_path, "INSERT INTO models (data_source, name, data) VALUES (?, ?, ?)",
         (DS, "regions", json.dumps(regions_v10())))
    assert await reopened.get_dataset("regions", data_source=DS) is not None
    _raw(tmp_path, "INSERT INTO semantic_models (data_source, name, text) VALUES (?, ?, ?)",
         (DS, "legacy", yaml.safe_dump({"version": "0.3.0.dev0", "name": "legacy", "datasets": [ossie_dataset(9)]})))
    assert await reopened.get_dataset("t9", data_source=DS) is not None


# ---- concurrency --------------------------------------------------------------------------


async def test_concurrent_reads_and_writes_agree_with_a_fresh_load(tmp_path: Path) -> None:
    storage = await linked_store("sqlite", tmp_path, n=6)

    async def edit(name: str, round_: int) -> None:
        found = await storage.get_dataset(name, data_source=DS)
        assert found is not None
        await storage.save_dataset(found.model_copy(update={"description": f"{name} {round_}"}), _validate=False)

    for round_ in range(3):
        await asyncio.gather(*(edit(f"t{i}", round_) for i in range(6)),
                             *(storage.load_datasets(data_source=DS) for _ in range(6)))
    held = {d.name: d.description for d in (await storage.load_datasets(data_source=DS))[0]}
    assert held == {f"t{i}": f"t{i} 2" for i in range(6)}
    assert await loaded_state(storage) == fresh_state("sqlite", tmp_path)


async def test_every_store_connection_waits_out_a_busy_writer(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    storage = await linked_store("sqlite", tmp_path, n=2)
    timeouts: list[Any] = []
    real = sqlite_conn._connect

    def recording(db_path: Any, *, read_only: bool, **kwargs: Any) -> Any:
        timeouts.append(kwargs.get("timeout"))
        return real(db_path, read_only=read_only, **kwargs)

    monkeypatch.setattr(sqlite_conn, "_connect", recording)
    found = await storage.get_dataset("t0", data_source=DS)
    assert found is not None
    await storage.save_dataset(found.model_copy(update={"description": "edited"}), _validate=False)
    await storage.load_datasets(data_source=DS)
    assert timeouts
    assert set(timeouts) == {BUSY_TIMEOUT_SECONDS}


@pytest.mark.parametrize("kind", STORAGES)
async def test_an_older_read_never_replaces_a_newer_writes_record(kind: str, tmp_path: Path,
                                                                 monkeypatch: pytest.MonkeyPatch) -> None:
    storage = await linked_store(kind, tmp_path, n=3)
    t1 = await storage.get_dataset("t1", data_source=DS)
    assert t1 is not None
    edit_yaml(kind, tmp_path, "t2.dataset.yaml", _with_field)  # the next read parses t2 again
    real = document_text._parsed
    pending = [True]

    def parsed(text: str) -> Any:
        if pending and "added" in text:  # the read has t2's new text: a write lands before it goes on
            pending.clear()
            writer = threading.Thread(target=asyncio.run, args=(storage.save_dataset(
                t1.model_copy(update={"description": "newer"}), _validate=False),))
            writer.start()
            writer.join(timeout=30)
        return real(text)

    monkeypatch.setattr(document_text, "_parsed", parsed)
    await storage.get_dataset("t2", data_source=DS)
    assert not pending, "t2 was never parsed"
    found = await storage.get_dataset("t1", data_source=DS)
    assert found is not None
    assert found.description == "newer"
    assert await loaded_state(storage) == fresh_state(kind, tmp_path)
