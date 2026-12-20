"""Every committed release store upgrades whole into a quiet store that unchanged saves and a second upgrade leave
byte-identical.

Spec: models/stored-upgrade › Every released store upgrades into a quiet store that a save leaves unchanged.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncGenerator
from pathlib import Path

import pytest

from slayer.database import engine_factory
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_storage import SQLiteStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests import _release_stores as rs
from tests import _upgrade_corpus as uc
from tests._storage_upgrade_cli import UpgradeRun, store_path, upgrade
from tests._stored_format_fixtures import recorded

BACKENDS = ["yaml", "sqlite"]


@contextlib.asynccontextmanager
async def released(release: rs.Release, *, backend: str, tmp: Path) -> AsyncGenerator[StorageBackend]:
    """A temp copy of ``release``'s ``backend`` store over copies of its data; every datasource's engine is disposed on
    exit."""
    storage = uc.open_store(release.corpus(), backend=backend, tmp=tmp, online=True)
    try:
        yield storage
    finally:
        for name in await reopen(tmp, backend=backend).list_datasources():
            if (ds := await storage.get_datasource(name)) is not None:
                engine_factory.invalidate_engine(ds)


def reopen(tmp: Path, *, backend: str) -> StorageBackend:
    """A fresh backend over the copy ``released`` made (a process restart)."""
    if backend == "yaml":
        return YAMLStorage(base_dir=str(tmp / rs.YAML_STORE))
    return SQLiteStorage(db_path=str(tmp / rs.SQLITE_STORE))


async def run_upgrade(storage: StorageBackend) -> UpgradeRun:
    return await asyncio.to_thread(upgrade, store_path(storage))


def check_report(release: rs.Release, run: UpgradeRun) -> None:
    assert run.code == release.exit_code, run.out + run.err
    assert rs.reported_documents(run.out) == list(release.refused), run.out


def refused_models(release: rs.Release) -> frozenset[tuple[str, str]]:
    return frozenset(tuple(i.split(".", 1)) for k, i in release.refused if k == "semantic model")  # type: ignore[misc]


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("release", rs.RELEASE_PARAMS)
async def test_a_released_store_upgrades_and_stays_put(tmp_path: Path, release: rs.Release, backend: str) -> None:
    """Spec scenario: A released store upgrades and stays put (every release)."""
    async with released(release, backend=backend, tmp=tmp_path) as storage:
        check_report(release, await run_upgrade(storage))
        upgraded_store = rs.snapshot(tmp_path, backend=backend)
        storage = reopen(tmp_path, backend=backend)

        with recorded() as record:
            failures = await rs.load_everything(storage)
        assert rs.upgrade_warnings(record) == []
        assert [(f.data_source, f.name) for f in failures] == sorted(refused_models(release))

        assert await rs.resave_everything(storage, refused=release.refused_saves) > 0
        assert rs.changed(upgraded_store, rs.snapshot(tmp_path, backend=backend)) == []

        check_report(release, await run_upgrade(storage))
        assert rs.changed(upgraded_store, rs.snapshot(tmp_path, backend=backend)) == []

        corpus = release.corpus()
        for key in sorted(corpus.expected):
            assert await uc.run(corpus, storage, key) == corpus.expected[key]["rows"], key


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("release", [p for p in rs.RELEASE_PARAMS if p.values[0].ontologies])
async def test_a_released_stores_ontologies_resolve_after_the_upgrade(tmp_path: Path, release: rs.Release,
                                                                      backend: str) -> None:
    async with released(release, backend=backend, tmp=tmp_path) as storage:
        check_report(release, await run_upgrade(storage))
        assert await storage.list_ontologies() == ["Flights"]
        loaded, errors = await storage.load_ontologies()
        assert errors == []
        assert [o.name for o in loaded] == ["Flights"]
        for ds in await storage.list_datasources():
            assert (await storage.ontology_use(ds)).unresolved == []
        assert [m for _, m in await storage.list_ontology_mappings()] == ["flights_mapping"]
        assert await storage.ontology_mapping_problems("flights_mapping", "flights") == []


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("release", rs.RELEASE_PARAMS)
async def test_an_upgraded_released_store_passes_upstreams_validator(tmp_path: Path, release: rs.Release,
                                                                     backend: str) -> None:
    async with released(release, backend=backend, tmp=tmp_path) as storage:
        check_report(release, await run_upgrade(storage))
        items = await rs.stored_documents(storage, tmp=tmp_path, skip=refused_models(release))
        assert any(i.kind == "model" for i in items)
        if release.ontologies:
            assert {i.kind for i in items} == {"model", "ontology", "mapping"}
        errors = rs.upstream_errors(items, tmp=tmp_path)
        assert {k: v for k, v in errors.items() if v} == {}


async def test_the_2_1_0_store_reports_only_its_tightened_document(tmp_path: Path) -> None:
    """Spec scenario: The 2.1.0 store reports only its tightened document."""
    [release] = [r for r in rs.RELEASES if r.name == "v2_1_0"]
    async with released(release, backend="yaml", tmp=tmp_path) as storage:
        run = await run_upgrade(storage)
        assert run.code == 1
        assert rs.reported_documents(run.out) == [("semantic model", "casts.casting")]
        assert "amount_int" in run.out
        with recorded() as record:
            failures = await rs.load_everything(storage)
        assert rs.upgrade_warnings(record) == []
        assert [(f.kind, f.data_source, f.name) for f in failures] == [("semantic_model", "casts", "casting")]


@pytest.mark.parametrize("release", rs.RELEASE_PARAMS)
def test_each_release_corpus_holds_both_stores(release: rs.Release) -> None:
    corpus = release.corpus()
    assert (corpus.root / rs.YAML_STORE).is_dir()
    assert (corpus.root / rs.SQLITE_STORE).is_file()
    assert corpus.expected
    if release.ontologies:
        assert list((corpus.root / rs.YAML_STORE / "ontologies").glob("*.yaml"))
        assert list((corpus.root / rs.YAML_STORE / "ontology_mappings").rglob("*.yaml"))
