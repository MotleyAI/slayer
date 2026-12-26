"""``save_datasets`` leaves the stored texts, warnings and failures of saving each dataset in turn; ingestion and the
dbt and Cube imports save through it."""

from __future__ import annotations

import asyncio
import functools
import json
import os
import subprocess
import sys
import warnings
from collections.abc import Awaitable, Callable, Sequence
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.cli import _save_imported_dbt_datasets
from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.database.client import SlayerSQLClient
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.live_schema.ingestion import ingest_datasource_idempotent
from slayer.storage.access_filtered import AccessFilteredStorage
from slayer.storage.base import StorageBackend, _mark_shown
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage
from tests._dataset_access_fixtures import DS as ACCESS_DS
from tests._dataset_access_fixtures import PRUNED_EDGE, access_store, must_get
from tests._per_file_fixtures import counting
from tests._stored_format_fixtures import (
    DS, STORAGES, folder, legacy_folder, link, make_storage, messages, recorded, save_in_own_model, sqlite_path,
    store_with_datasource, table_dataset, texts,
)
from tests._stored_upgrade_fixtures import regions_v10
from tests.test_cube_cli import FIXTURE as CUBE_PROJECT
from tests.test_cube_cli import _run as run_cli

Outcome = tuple[dict[str, str], list[str], list[tuple[str, str, str]]]


class TooMuchWork(BaseException):
    """Raised as soon as a counter passes its bound: the work no longer fits the bound, whatever follows."""


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def _customers() -> SlayerDataset:
    return table_dataset("customers", fields=["id", "name"], primary_key=["id"])


def _related(name: str, to: str, **extra: Any) -> SlayerDataset:
    return table_dataset(name, fields=["id", f"{to}_id"], primary_key=["id"],
                         relationships=[link(to, from_columns=[f"{to}_id"], to_columns=["id"])], **extra)


def _refused(name: str) -> SlayerDataset:
    """Relating to ``customers`` spelled by another case: ``save_dataset`` refuses it."""
    return _related(name, "CUSTOMERS")


def _parallel(name: str) -> SlayerDataset:
    """Two unnamed relationships to ``customers``: a save warns about them."""
    return table_dataset(name, fields=["id", "buyer", "seller"], primary_key=["id"], relationships=[
        link("customers", from_columns=["buyer"], to_columns=["id"]),
        link("customers", from_columns=["seller"], to_columns=["id"])])


def _legacy_regions(kind: str, base: Path) -> None:
    """A 2.0 standalone dataset ``regions`` beside the datasource model."""
    if kind == "yaml":
        legacy_folder(base).mkdir(parents=True, exist_ok=True)
        (legacy_folder(base) / "regions.yaml").write_text(yaml.safe_dump(regions_v10()), encoding="utf-8")
        return
    with transaction(sqlite_path(base)) as con:
        con.execute("INSERT INTO models (data_source, name, data) VALUES (?, ?, ?)",
                    (DS, "regions", json.dumps(regions_v10())))


async def _store(kind: str, base: Path, *, legacy: bool = False) -> StorageBackend:
    base.mkdir(parents=True, exist_ok=True)
    storage = await store_with_datasource(kind, base)
    await storage.save_dataset(_customers())
    if legacy:
        _legacy_regions(kind, base)
    return storage


def _failure(name: str, error: BaseException) -> tuple[str, str, str]:
    return name, type(error).__name__, str(error)


async def _in_turn(storage: StorageBackend, datasets: Sequence[SlayerDataset], *,
                   stop: bool = False) -> tuple[list[str], list[tuple[str, str, str]]]:
    """Warnings and failures of ``save_dataset`` called for each dataset in order (stopping at the first failure)."""
    failures = []
    with recorded() as record:
        for dataset in datasets:
            try:
                await storage.save_dataset(dataset)
            except Exception as exc:  # noqa: BLE001 — the reference loop isolates each save
                failures.append(_failure(dataset.name, exc))
                if stop:
                    break
    return messages(record), failures


async def _bulk(storage: StorageBackend, datasets: Sequence[SlayerDataset],
                **options: Any) -> tuple[list[str], list[tuple[str, str, str]]]:
    with recorded() as record:
        failures = await storage.save_datasets(list(datasets), **options)
    assert all(type(f).__name__ == "DatasetSaveFailure" and f.data_source == DS for f in failures), failures
    return messages(record), [_failure(f.name, f.error) for f in failures]


async def _compare(kind: str, base: Path, datasets: Sequence[SlayerDataset], *, legacy: bool = False,
                   stop: bool = False, before_bulk: Callable[[StorageBackend], Awaitable[None]] | None = None,
                   ) -> tuple[Outcome, Outcome]:
    """``(bulk, in turn)``: each store's stored texts, warnings and failures."""
    reference = await _store(kind, base / "in_turn", legacy=legacy)
    warned, failed = await _in_turn(reference, datasets, stop=stop)
    expected = (texts(kind, base / "in_turn"), warned, failed)
    storage = await _store(kind, base / "bulk", legacy=legacy)
    if before_bulk is not None:
        await before_bulk(storage)
    warned, failed = await _bulk(storage, datasets, stop_at_first_failure=stop)
    return (texts(kind, base / "bulk"), warned, failed), expected


# --------------------------------------------------------------------------- #
# Saving many datasets equals saving them in turn
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_a_failure_in_the_middle_of_a_batch(kind: str, tmp_path: Path) -> None:
    got, expected = await _compare(kind, tmp_path, [
        _related("orders", "customers"), _refused("returns"), _related("items", "orders")])
    assert expected[2] == [("returns", *expected[2][0][1:])]
    assert got == expected


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_dataset_relating_to_a_failed_one(kind: str, tmp_path: Path) -> None:
    got, expected = await _compare(kind, tmp_path, [_refused("orders"), _related("items", "orders")])
    assert [f[0] for f in expected[2]] == ["orders"]
    assert got == expected


@pytest.mark.parametrize("kind", STORAGES)
async def test_warnings_come_in_the_same_sequence(kind: str, tmp_path: Path) -> None:
    got, expected = await _compare(kind, tmp_path, [_parallel("trades"), _parallel("swaps"),
                                                    _related("orders", "customers")], legacy=True)
    assert expected[1], "the reference saves warn"
    assert got == expected


@pytest.mark.parametrize("kind", STORAGES)
async def test_edits_of_stored_datasets_and_adds_in_one_batch(kind: str, tmp_path: Path) -> None:
    renamed = _customers().model_copy(update={"description": "edited", "fields": [
        DatasetField(name="id"), DatasetField(name="name"), DatasetField(name="email")]})
    got, expected = await _compare(kind, tmp_path, [
        _related("orders", "customers"), renamed, _related("items", "orders"),
        _related("orders", "customers", description="saved twice")], legacy=True)
    assert got == expected


@pytest.mark.parametrize("kind", STORAGES)
async def test_stopping_at_the_first_failure_neither_saves_nor_validates_the_rest(
        kind: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    validated: list[str] = []
    real = StorageBackend.validate_for_save

    async def counted(self: StorageBackend, dataset: SlayerDataset, **kwargs: Any) -> None:
        validated.append(dataset.name)
        await real(self, dataset, **kwargs)

    monkeypatch.setattr(StorageBackend, "validate_for_save", counted)
    batch = [_related("d1", "customers"), _related("d2", "d1"), _refused("d3"),
             _related("d4", "d1"), _related("d5", "d4")]
    got, expected = await _compare(kind, tmp_path, batch, stop=True)
    assert [f[0] for f in got[2]] == ["d3"]
    assert got == expected
    assert "d4" not in validated
    assert "d5" not in validated


@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize("failing", ["write", "plan"])
async def test_a_batch_that_fails_before_anything_is_written_falls_back(kind: str, failing: str, tmp_path: Path) -> None:
    async def failing_once(storage: StorageBackend) -> None:
        real = type(storage)._write_folder
        calls: list[int] = []

        def refused(_folder: Any) -> Any:
            raise RuntimeError("the batch's plan raised")

        async def write(data_source: str, plan: Any, **kwargs: Any) -> Any:
            calls.append(1)
            if len(calls) == 1 and failing == "write":
                raise OSError("the folder is not writable just now")
            return await real(storage, data_source, refused if len(calls) == 1 else plan, **kwargs)

        storage._write_folder = write  # type: ignore[method-assign]

    got, expected = await _compare(kind, tmp_path, [_parallel("trades"), _related("orders", "customers"),
                                                    _related("items", "orders")], before_bulk=failing_once)
    assert got == expected


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_warning_the_caller_makes_an_error_fails_its_dataset_as_in_turn(kind: str, tmp_path: Path) -> None:
    batch = [_related("orders", "customers"), _parallel("trades"), _related("items", "orders")]
    reference = await _store(kind, tmp_path / "in_turn")
    storage = await _store(kind, tmp_path / "bulk")
    expected: list[tuple[str, str, str]] = []
    with warnings.catch_warnings():
        warnings.filterwarnings("error", message="Dataset 'trades'", category=UserWarning)
        for dataset in batch:
            try:
                await reference.save_dataset(dataset)
            except UserWarning as exc:
                expected.append(_failure(dataset.name, exc))
                break
        failed = await storage.save_datasets(batch, stop_at_first_failure=True)
    assert [f[0] for f in expected] == ["trades"]
    outcome = (texts(kind, tmp_path / "bulk"), [_failure(f.name, f.error) for f in failed])
    assert outcome == (texts(kind, tmp_path / "in_turn"), expected)


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_discarded_batch_attempt_keeps_its_one_shot_warnings(kind: str, tmp_path: Path) -> None:
    async def failing_once(storage: StorageBackend) -> None:
        real = type(storage)._write_folder
        calls: list[int] = []

        async def write(data_source: str, plan: Any, **kwargs: Any) -> Any:
            calls.append(1)
            if len(calls) == 1:
                raise OSError("the folder is not writable just now")
            return await real(storage, data_source, plan, **kwargs)

        storage._write_folder = write  # type: ignore[method-assign]

    got, expected = await _compare(kind, tmp_path, [_related("orders", "customers"), _related("items", "orders")],
                                   legacy=True, before_bulk=failing_once)
    assert expected[1], "the reference saves warn once"
    assert got == expected


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_discarded_attempt_forgets_only_the_marks_it_made(kind: str, tmp_path: Path) -> None:
    storage = await _store(kind, tmp_path)
    shown_elsewhere = ("dataset", "other", "shown")
    real = type(storage)._write_folder

    async def write(data_source: str, plan: Any, **kwargs: Any) -> Any:
        if not _mark_shown(storage, "_upgrade_warned", shown_elsewhere):  # another task's warning, shown meanwhile
            return await real(storage, data_source, plan, **kwargs)
        raise OSError("the folder is not writable just now")

    storage._write_folder = write  # type: ignore[method-assign]
    assert await storage.save_datasets([_related("orders", "customers"), _related("items", "orders")]) == []
    assert shown_elsewhere in storage._upgrade_warned  # type: ignore[attr-defined]


def test_held_back_warnings_keep_the_callers_errors_under_context_aware_warnings() -> None:
    if sys.version_info < (3, 14):
        pytest.skip("context-aware warnings arrived in Python 3.14")
    code = ("import warnings\nfrom slayer.storage.base import _hold_back_warnings\n"
            "with warnings.catch_warnings():\n    warnings.filterwarnings('error', message='boom')\n"
            "    with warnings.catch_warnings(record=True):\n        _hold_back_warnings()\n"
            "        try:\n            warnings.warn('boom')\n        except UserWarning:\n            print('raised')\n")
    done = subprocess.run([sys.executable, "-X", "context_aware_warnings=1", "-c", code],
                          capture_output=True, text=True, check=True)
    assert done.stdout.strip() == "raised", done


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_batch_whose_folder_read_fails_falls_back(kind: str, tmp_path: Path) -> None:
    async def failing_once(storage: StorageBackend) -> None:
        real = storage._read_folder
        calls: list[int] = []

        async def read(data_source: str) -> Any:
            calls.append(1)
            if len(calls) == 1:
                raise OSError("the folder is not readable just now")
            return await real(data_source)

        storage._read_folder = read  # type: ignore[method-assign]

    got, expected = await _compare(kind, tmp_path, [_related("orders", "customers"), _related("items", "orders")],
                                   before_bulk=failing_once)
    assert got == expected


_PHASES = {
    "journal": lambda op, name, applied: op == "replace" and name == ".journal.json",
    "first-apply": lambda op, name, applied: op == "replace" and not name.startswith(".") and applied == 0,
    "mid-apply": lambda op, name, applied: op == "replace" and not name.startswith(".") and applied == 1,
    "model": lambda op, name, applied: op == "replace" and name.endswith(".semantic_model.yaml"),
    "journal-unlink": lambda op, name, applied: op == "unlink" and name == ".journal.json",
}


def _injected(monkeypatch: pytest.MonkeyPatch, root: Path, *, phase: str) -> list[str]:
    """Fail the first file operation inside ``root`` of ``phase`` once with ``OSError``; every such operation, recorded."""
    seen: list[str] = []
    resolved = str(root.resolve())
    hit = _PHASES[phase]
    for op in ("replace", "unlink"):
        real = getattr(os, op)

        def run(*args: Any, _real: Any = real, _op: str = op, **kwargs: Any) -> Any:
            target = os.path.realpath(args[-1] if _op == "replace" else args[0])
            if os.path.dirname(target) == resolved:
                name = os.path.basename(target)
                applied = len([s for s in seen if s.startswith("replace ") and not s.startswith("replace .")])
                fire = not any(s.startswith("!") for s in seen) and hit(_op, name, applied)
                seen.append(f"{'!' if fire else ''}{_op} {name}")
                if fire:
                    raise OSError(f"injected at {_op} {name}")
            return _real(*args, **kwargs)

        monkeypatch.setattr(os, op, run)
    return seen


@pytest.mark.parametrize("phase", list(_PHASES))
async def test_a_combined_write_failing_after_its_journal_completes_without_a_replay(
        phase: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    batch = [_parallel("trades"), _related("orders", "customers"), _related("items", "orders")]
    reference = await _store("yaml", tmp_path / "in_turn")
    expected = (*await _in_turn(reference, batch),)
    storage = await _store("yaml", tmp_path / "bulk")
    saved_one_by_one: list[str] = []
    real_save = type(storage).save_dataset

    async def one_by_one(self: StorageBackend, dataset: SlayerDataset, **kwargs: Any) -> None:
        saved_one_by_one.append(dataset.name)
        await real_save(self, dataset, **kwargs)

    monkeypatch.setattr(type(storage), "save_dataset", one_by_one)
    with monkeypatch.context() as m:
        ops = _injected(m, folder(tmp_path / "bulk"), phase=phase)
        outcome = await _bulk(storage, batch)
    assert any(s.startswith("!") for s in ops), f"no {phase} operation: {ops}"
    assert outcome == expected
    assert texts("yaml", tmp_path / "bulk") == texts("yaml", tmp_path / "in_turn")
    if phase == "journal":
        assert saved_one_by_one == [d.name for d in batch], "nothing written: the batch falls back to single saves"
    else:
        assert saved_one_by_one == [], "a written journal is completed, never replayed"


# --------------------------------------------------------------------------- #
# Optimistic validation against another writer
# --------------------------------------------------------------------------- #
async def _name_claimed(storage: StorageBackend) -> None:
    await storage.save_dataset(table_dataset("ORDERS"), _validate=False)


async def _name_claimed_by_a_model(storage: StorageBackend) -> None:
    await save_in_own_model(storage, table_dataset("ORDERS"), model="crm")


async def _customers_list_field(storage: StorageBackend) -> None:
    customers = _customers()
    await storage.save_dataset(customers.model_copy(update={"fields": [
        *customers.fields, DatasetField(name="orders", datatype=DataType.ARRAY, element_type=DataType.INTEGER)]}),
        _validate=False)


async def _customers_related(storage: StorageBackend) -> None:
    await storage.save_dataset(_customers().model_copy(update={"relationships": [
        link("orders", from_columns=["id"], to_columns=["customers_id"])]}), _validate=False)  # orders would be its exact inverse


@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize("change", [_name_claimed, _name_claimed_by_a_model, _customers_list_field, _customers_related],
                         ids=["name-claimed", "owner-claims-name", "peer-field", "peer-relationship"])
async def test_a_change_by_another_writer_before_the_lock_is_validated_against(
        kind: str, change: Callable[[StorageBackend], Awaitable[None]], tmp_path: Path) -> None:
    batch = [_related("orders", "customers"), _related("items", "orders")]
    reference = await _store(kind, tmp_path / "in_turn")
    await change(reference)
    warned, failed = await _in_turn(reference, batch)
    expected = (texts(kind, tmp_path / "in_turn"), warned, failed)

    async def changed_before_the_lock(storage: StorageBackend) -> None:
        real = type(storage)._write_folder
        pending = [True]

        async def write(*args: Any, **kwargs: Any) -> Any:
            if pending:
                pending.clear()
                await change(make_storage(kind, tmp_path / "bulk"))
            return await real(storage, *args, **kwargs)

        storage._write_folder = write  # type: ignore[method-assign]

    assert failed, "the change makes a save of the batch fail"
    storage = await _store(kind, tmp_path / "bulk")
    await changed_before_the_lock(storage)
    warned, failed = await _bulk(storage, batch)
    outcome = (texts(kind, tmp_path / "bulk"), warned, failed)
    assert outcome == expected


# --------------------------------------------------------------------------- #
# Access filtering and the engine's view
# --------------------------------------------------------------------------- #
def _access_batch(fin_dataset: SlayerDataset, pub_link: SlayerDataset) -> list[SlayerDataset]:
    return [
        fin_dataset.model_copy(update={"description": "edited through the view"}),  # its target is hidden
        pub_link.model_copy(update={"description": "edited"}),  # its hidden edge is restored
        table_dataset("tagged", data_source=ACCESS_DS, sql_table="pub_items", access_tags=["hr"]),
        _related("reaches_hidden", "hr").model_copy(update={"data_source": ACCESS_DS}),
        fin_dataset.model_copy(update={"access_tags": []}),
    ]


@pytest.mark.parametrize("backend", [("yaml", "sqlite"), ("sqlite", "duckdb")], ids=["yaml", "sqlite"])
async def test_a_view_saves_many_datasets_as_it_saves_them_in_turn(backend: tuple[str, str]) -> None:
    outcomes = []
    for bulk in (False, True):
        async with access_store(backend=backend[0], dialect=backend[1]) as s:
            fin = AccessFilteredStorage(s.storage, tags={"fin"}, bypass=False)
            batch = _access_batch(await must_get(fin, "fin"), await must_get(fin, "pub_link"))
            if bulk:
                with recorded() as record:
                    failures = await fin.save_datasets(batch)
                result = (messages(record), [_failure(f.name, f.error) for f in failures])
            else:
                result = await _in_turn(fin, batch)
            stored = texts(backend[0], Path(s.base), data_source=ACCESS_DS)
            assert PRUNED_EDGE in "".join(stored.values())
            outcomes.append((stored, *result))
    assert outcomes[1] == outcomes[0]
    assert outcomes[0][2], "the reference loop refuses what reads hidden content"


@pytest.mark.parametrize("wrap", ["bypass", "engine"])
async def test_a_bypassing_view_and_the_engine_reach_the_inner_bulk_save(
        wrap: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    inner = await _store("yaml", tmp_path)
    calls: list[list[str]] = []
    real = type(inner).save_datasets

    async def spied(self: StorageBackend, datasets: list[SlayerDataset], **kwargs: Any) -> Any:
        calls.append([d.name for d in datasets])
        return await real(self, datasets, **kwargs)

    monkeypatch.setattr(type(inner), "save_datasets", spied)
    engine = SlayerQueryEngine(storage=inner)
    try:
        outer = AccessFilteredStorage(inner, tags=(), bypass=True) if wrap == "bypass" else engine.storage
        assert await outer.save_datasets([_related("orders", "customers"), _related("items", "orders")]) == []
    finally:
        engine.close()
    assert calls == [["orders", "items"]]
    assert await inner.get_dataset("items", data_source=DS) is not None


# --------------------------------------------------------------------------- #
# Callers
# --------------------------------------------------------------------------- #
TABLES = 20  # a re-read of every file per save (~n²/2 reads) already overruns the n + 20 bound


def _database(path: Path, *, tables: int) -> None:
    """``t0`` … ``t<tables-1>``, each but the first with a foreign key to ``t0``."""
    with transaction(str(path)) as con:
        con.execute("CREATE TABLE t0 (id INTEGER PRIMARY KEY, c1 TEXT)")
        for i in range(1, tables):
            con.execute(f"CREATE TABLE t{i} (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES t0(id), c1 TEXT)")


async def _ingested(storage: StorageBackend, database: Path) -> Any:
    datasource = DatasourceConfig(name=DS, type="sqlite", database=str(database))
    await storage.save_datasource(datasource)
    client = SlayerSQLClient(datasource=datasource)
    try:
        return await ingest_datasource_idempotent(datasource=datasource, storage=storage, client=client)
    finally:
        await client.aclose()
        client.close()


class _Bounded(list):
    """A work list raising :class:`TooMuchWork` once it holds more than ``bound`` items."""

    def __init__(self, bound: int) -> None:
        super().__init__()
        self.bound = bound

    def _check(self) -> None:
        if len(self) > self.bound:
            raise TooMuchWork(f"more than {self.bound}: {self[:5]} …")

    def append(self, item: Any) -> None:
        super().append(item)
        self._check()

    def extend(self, items: Any) -> None:
        super().extend(items)
        self._check()


@pytest.mark.parametrize("kind", STORAGES)
async def test_ingesting_many_tables_reads_each_document_about_once(kind: str, tmp_path: Path,
                                                                   monkeypatch: pytest.MonkeyPatch) -> None:
    database = tmp_path / "live.db"
    _database(database, tables=TABLES)
    storage = make_storage(kind, tmp_path)
    work = counting(monkeypatch, kind=kind, base=tmp_path)
    work.reads = _Bounded(TABLES + 20)
    result = await _ingested(storage, database)
    assert result.errors == []
    assert len(await storage.list_datasets(DS)) == TABLES
    assert len([w for w in work.writes if w.endswith(".semantic_model.yaml")]) == 1, work.writes


@pytest.mark.parametrize("kind", STORAGES)
async def test_ingesting_many_tables_stores_what_saving_each_in_turn_stores(kind: str, tmp_path: Path,
                                                                           monkeypatch: pytest.MonkeyPatch) -> None:
    database = tmp_path / "live.db"
    _database(database, tables=TABLES)
    for where in ("bulk", "in_turn"):
        (tmp_path / where).mkdir()
    with monkeypatch.context() as m:
        work = counting(m, kind=kind, base=tmp_path / "bulk")
        work.reads = _Bounded(TABLES + 20)  # the base branch's quadratic ingestion stops here
        await _ingested(make_storage(kind, tmp_path / "bulk"), database)
    reference = make_storage(kind, tmp_path / "in_turn")
    monkeypatch.setattr(reference, "save_datasets", functools.partial(StorageBackend.save_datasets, reference))
    await _ingested(reference, database)
    assert texts(kind, tmp_path / "bulk") == texts(kind, tmp_path / "in_turn")


async def test_the_dbt_import_stops_at_the_first_failure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                         capsys: pytest.CaptureFixture[str]) -> None:
    storage = await _store("yaml", tmp_path)
    stops: list[bool] = []
    real = YAMLStorage.save_datasets

    async def spied(self: YAMLStorage, datasets: list[SlayerDataset], **kwargs: Any) -> Any:
        stops.append(kwargs.get("stop_at_first_failure", False))
        return await real(self, datasets, **kwargs)

    monkeypatch.setattr(YAMLStorage, "save_datasets", spied)
    batch = [_related("d1", "customers"), _related("d2", "d1"), _refused("d3"), _related("d4", "d1"),
             _related("d5", "d4")]
    reference = await _store("yaml", tmp_path / "in_turn")
    _, expected = await _in_turn(reference, batch, stop=True)
    with pytest.raises(Exception) as raised:
        await _save_imported_dbt_datasets(storage=storage, datasets=batch)
    assert _failure("d3", raised.value) == expected[0]
    assert stops == [True]
    printed = [ln.split(" (")[0] for ln in capsys.readouterr().out.splitlines() if ln.startswith("Imported dataset")]
    assert printed == ["Imported dataset: d1", "Imported dataset: d2"]
    assert sorted(await storage.list_datasets(DS)) == ["customers", "d1", "d2"]


def test_the_cube_import_reports_each_failure_once(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[int] = []
    real_bulk = YAMLStorage.save_datasets
    real_validate = StorageBackend.validate_for_save

    async def spied(self: YAMLStorage, datasets: list[SlayerDataset], **kwargs: Any) -> Any:
        calls.append(len(datasets))
        return await real_bulk(self, datasets, **kwargs)

    async def refusing(self: StorageBackend, dataset: SlayerDataset, **kwargs: Any) -> None:
        if dataset.name in ("customers", "clicks"):
            raise ValueError(f"{dataset.name} refused")
        await real_validate(self, dataset, **kwargs)

    monkeypatch.setattr(YAMLStorage, "save_datasets", spied)
    monkeypatch.setattr(StorageBackend, "validate_for_save", refusing)
    storage_dir = tmp_path / "store"
    assert run_cli("import-cube", CUBE_PROJECT, "--datasource", "cube_ds", "--storage", str(storage_dir)) == 0
    report = json.loads((storage_dir / "cube_import_report.json").read_text())
    failures = [i for i in report["issues"] if i["category"] == "save_failed"]
    assert sorted(i["cube"] for i in failures) == ["clicks", "customers", "orders_overview"]
    failed = {i["cube"]: i["message"] for i in failures}
    assert "clicks refused" in failed["clicks"]
    assert "customers refused" in failed["customers"]
    assert "customers" in failed["orders_overview"]  # a view over a refused member is refused with it
    assert len(calls) == 1
    stored = asyncio.run(YAMLStorage(base_dir=str(storage_dir)).list_datasets("cube_ds"))
    assert "orders" in stored
    assert not {"customers", "clicks", "orders_overview"} & set(stored)
