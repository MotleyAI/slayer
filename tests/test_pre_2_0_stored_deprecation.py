"""A pre-2.0 stored form still loads, with one deprecation naming SLayer 3.0 and ``slayer storage upgrade``; a 2.x
form loads as before; the upgrade commands stay quiet.

Spec: models/stored-upgrade › Pre-2.0 stored forms load with a 3.0 deprecation.
"""

from __future__ import annotations

import contextlib
import warnings
from collections.abc import AsyncGenerator
from pathlib import Path

import pytest

from slayer.database import engine_factory
from slayer.storage.base import StorageBackend
from slayer.storage.upgrade import upgrade_datasets
from tests import _dev2547_stored_upgrade as dialects_store
from tests import _pre_2_0_stores as ps
from tests import _release_stores as rs
from tests import _upgrade_corpus as uc
from tests._cli_inprocess import run_cli_in_process
from tests._storage_upgrade_cli import upgrade
from tests._stored_format_fixtures import recorded

BACKENDS = ["yaml", "sqlite"]
PRE_2_0_RELEASES = ("v0_10_2", "v1_8_2", "v1_10_0")
BOUNDARY_RELEASES = [p for p in rs.RELEASE_PARAMS if p.values[0].name in (*PRE_2_0_RELEASES, "v2_0_0")]
MENTIONS = ("SLayer 3.0", "`slayer storage upgrade`")


def _release(name: str) -> rs.Release:
    [release] = [r for r in rs.RELEASES if r.name == name]
    return release


@contextlib.asynccontextmanager
async def released(release: rs.Release, *, backend: str, tmp: Path) -> AsyncGenerator[StorageBackend]:
    """A temp copy of ``release``'s store over copies of its data; its engines are disposed on exit."""
    storage = uc.open_store(release.corpus(), backend=backend, tmp=tmp, online=True)
    try:
        yield storage
    finally:
        for name in await storage.list_datasources():
            if (ds := await storage.get_datasource(name)) is not None:
                engine_factory.invalidate_engine(ds)


async def load_documents(storage: StorageBackend) -> None:
    """Load every datasource, dataset (documents included) and memory; none may fail."""
    for name in await storage.list_datasources():
        assert await storage.get_datasource(name) is not None
        _, failures = await storage.load_datasets(data_source=name)
        assert failures == [], failures
    await storage.list_memories()


def _deprecated(warning: warnings.WarningMessage, *, document: str) -> None:
    """``warning`` is the stored-upgrade warning of ``document`` as a 3.0 deprecation, attributed to this file."""
    assert issubclass(warning.category, FutureWarning)
    assert warning.filename == __file__
    found = ps.payload(warning)
    assert (found.kind, found.removal) == ("stored_upgrade_needed", "3.0")
    text = str(warning.message)
    assert all(part in text for part in (repr(document), *MENTIONS)), text


def _as_before(warning: warnings.WarningMessage) -> None:
    assert not issubclass(warning.category, FutureWarning)
    assert ps.payload(warning).removal is None


# --------------------------------------------------------------------------- #
# Documents
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_pre_2_0_dataset_warns_with_the_deprecation(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A pre-2.0 dataset warns with the deprecation."""
    ps.warehouse_documents(tmp_path, backend=backend, memories=())
    storage = ps.open_store(tmp_path, backend=backend)
    with recorded() as record:
        for _ in range(3):
            assert await storage.get_dataset("customers", data_source=ps.DATA_SOURCE) is not None
    [warning] = ps.upgrade_warnings_of(record, kind="dataset", name="customers")
    _deprecated(warning, document="warehouse.customers")
    assert ps.payload(warning).data_source == ps.DATA_SOURCE


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_pre_2_0_memory_and_datasource_warn_with_the_deprecation(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A pre-2.0 memory and datasource warn with the deprecation."""
    ps.warehouse_documents(tmp_path, backend=backend, datasets=("orders", "customers"))
    storage = ps.open_store(tmp_path, backend=backend)
    with recorded() as record:
        assert await storage.get_memory("m1") is not None
        assert await storage.get_datasource(ps.DATA_SOURCE) is not None
    for kind, name in (("memory", "m1"), ("datasource", ps.DATA_SOURCE)):
        [warning] = ps.upgrade_warnings_of(record, kind=kind, name=name)
        _deprecated(warning, document=name)


@pytest.mark.parametrize("backend", BACKENDS)
async def test_an_embedded_query_follows_its_document(tmp_path: Path, backend: str) -> None:
    """A 2.x memory bundling a 1.x query warns as before; a 1.x memory warns once, as one deprecation."""
    current = {**ps.OLD_MEMORY, "version": 14, "id": "m_2x"}
    ps.warehouse_documents(tmp_path, backend=backend, datasets=("orders", "customers"), datasource_version=3,
                           memories=(current, ps.OLD_MEMORY))
    storage = ps.open_store(tmp_path, backend=backend)
    with recorded() as record:
        assert await storage.get_memory("m_2x") is not None
        assert await storage.get_memory("m1") is not None
    [as_before] = ps.upgrade_warnings_of(record, kind="memory", name="m_2x")
    _as_before(as_before)
    [deprecated] = ps.upgrade_warnings_of(record, kind="memory", name="m1")
    _deprecated(deprecated, document="m1")


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_2x_form_warns_as_before(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A 2.x form warns as before."""
    async with released(_release("v2_0_0"), backend=backend, tmp=tmp_path) as storage:
        with recorded() as record:
            assert await storage.get_dataset("items", data_source="shop") is not None
            assert await storage.get_memory("m_double") is not None
            assert await storage.get_datasource("shop") is not None
    for kind, name in (("dataset", "items"), ("memory", "m_double"), ("datasource", "shop")):
        [warning] = ps.upgrade_warnings_of(record, kind=kind, name=name)
        _as_before(warning)


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("release", BOUNDARY_RELEASES)
async def test_released_stores_fall_on_the_right_side_of_the_boundary(
    tmp_path: Path, release: rs.Release, backend: str,
) -> None:
    """Spec scenario: Released stores fall on the right side of the boundary."""
    async with released(release, backend=backend, tmp=tmp_path) as storage:
        with recorded() as record:
            await load_documents(storage)
    warned = ps.upgrade_warnings(record)
    assert warned
    for warning in warned:
        if release.name in PRE_2_0_RELEASES:
            assert issubclass(warning.category, FutureWarning), str(warning.message)
            assert ps.payload(warning).removal == "3.0"
        else:
            _as_before(warning)


@pytest.mark.parametrize("backend", BACKENDS)
async def test_semantic_model_and_ontology_upgrades_stay_undeprecated(tmp_path: Path, backend: str) -> None:
    """Spec scenario: Semantic-model and ontology upgrades stay undeprecated."""
    async with dialects_store.store(tmp_path, backend=backend) as storage:
        with recorded() as record:
            await dialects_store.load(storage, data_source="shop")
            _, errors = await storage.load_ontologies()
    assert errors == []
    for kind, name in (("semantic_model", "ledger"), ("ontology", "Flights")):
        [warning] = ps.upgrade_warnings_of(record, kind=kind, name=name)
        _as_before(warning)


# --------------------------------------------------------------------------- #
# Store-opening moves and embeddings
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("move", ps.OPENING_MOVES, ids=lambda m: m.id)
def test_a_pre_2_0_store_opening_move_warns_once(tmp_path: Path, move: ps.OpeningMove) -> None:
    """Spec scenario: A pre-v4 flat-layout store warns once when opened (and each other pre-2.0 move)."""
    move.build(tmp_path)
    with recorded() as record:
        ps.open_store(tmp_path, backend=move.backend)
    assert move.done(tmp_path)
    [warning] = ps.future_warnings(record)
    assert "SLayer 3.0" in str(warning.message)
    assert warning.filename == ps.__file__
    with recorded() as again:
        ps.open_store(tmp_path, backend=move.backend)
    assert ps.future_warnings(again) == []


@pytest.mark.parametrize("backend", BACKENDS)
def test_opening_a_2_0_0_store_emits_no_deprecation(tmp_path: Path, backend: str) -> None:
    """A store-opening move of a schema SLayer 2.x wrote (the 2.0.0 SQLite store gains its later tables) is quiet."""
    with recorded() as record:
        uc.open_store(_release("v2_0_0").corpus(), backend=backend, tmp=tmp_path, online=False)
    assert ps.future_warnings(record) == []


@pytest.mark.parametrize("read_only", [False, True], ids=["writable", "read-only"])
@pytest.mark.parametrize("backend", BACKENDS)
async def test_v1_embeddings_warn_once_per_store_open(tmp_path: Path, backend: str, read_only: bool) -> None:
    """Spec scenario: A v1 embedding warns once per store open."""
    ps.warehouse_documents(tmp_path, backend=backend, datasets=(), memories=(), datasource_version=3)
    ps.add_v1_embeddings(ps.embeddings_file(tmp_path, backend=backend))
    ids = [cid for cid, _ in ps.V1_EMBEDDINGS]
    expected = {cid: ps.CURRENT_KIND[kind] for cid, kind in ps.V1_EMBEDDINGS}

    async def read_all() -> None:
        storage = ps.open_store(tmp_path, backend=backend, read_only=read_only)
        one = await storage.get_embedding(canonical_id=ids[0], embedding_model_name=ps.EMBEDDER)
        assert one is not None
        assert one.entity_kind == expected[ids[0]]
        many = await storage.get_embeddings_for_canonical_ids(canonical_ids=ids, embedding_model_name=ps.EMBEDDER)
        assert {cid: e.entity_kind for cid, e in many.items()} == expected
        listed = await storage.list_embeddings(embedding_model_name=ps.EMBEDDER)
        assert {e.canonical_id: e.entity_kind for e in listed} == expected

    with recorded() as record:
        await read_all()
    [warning] = ps.future_warnings(record)
    assert "SLayer 3.0" in str(warning.message)
    with recorded() as again:
        await read_all()
    assert len(ps.future_warnings(again)) == (1 if read_only else 0)


# --------------------------------------------------------------------------- #
# The CLI and the upgrade entry points
# --------------------------------------------------------------------------- #
def test_the_cli_prints_one_line_per_pre_2_0_dataset(tmp_path: Path) -> None:
    """Spec scenario: The CLI prints one line per pre-2.0 document."""
    ps.warehouse_documents(tmp_path, backend="yaml", datasets=("orders", "customers"), memories=(),
                           datasource_version=3)
    result = run_cli_in_process(["inspect", "--type", "dataset", "warehouse.orders", "warehouse.customers",
                                 "--num-rows", "0", "--storage", str(tmp_path)])
    assert result.returncode == 0, result.stderr
    lines = ps.deprecated_lines(result.stderr)
    for name in ("orders", "customers"):
        assert len([line for line in lines if f"'warehouse.{name}'" in line]) == 1, lines
    assert all("SLayer 3.0" in line for line in lines), lines


@pytest.mark.parametrize("backend", BACKENDS)
async def test_the_upgrade_command_is_quiet(tmp_path: Path, backend: str) -> None:
    """Spec scenario: The upgrade command is quiet (every pre-2.0 form at once, the opening moves included)."""
    ps.pre_2_0_store(tmp_path, backend=backend)
    path = tmp_path if backend == "yaml" else tmp_path / ps.SQLITE_FILE
    with recorded() as record:
        run = upgrade(str(path))
    assert run.code == 0, run.out + run.err
    assert ps.deprecated_lines(run.err) == []
    assert ps.future_warnings(record) == []
    assert ps.upgrade_warnings(record) == []

    with recorded() as after:
        storage = ps.open_store(tmp_path, backend=backend)
        loaded, failures = await storage.load_datasets(data_source=ps.DATA_SOURCE)
        await storage.list_memories()
        await storage.list_embeddings(embedding_model_name=ps.EMBEDDER)
    assert failures == []
    assert {d.name for d in loaded} == {"orders", "customers"}
    assert ps.future_warnings(after) == []
    assert ps.upgrade_warnings(after) == []


def test_upgrading_documents_slayer_does_not_own_is_quiet() -> None:
    """``upgrade_datasets`` emits neither the stored-upgrade warning nor the 3.0 deprecation."""
    with recorded() as record:
        upgraded = upgrade_datasets(documents=[ps.integrator_dataset("customers")], datasource_type="duckdb")
    assert upgraded.refused == []
    assert len(upgraded.documents) == 1
    assert ps.future_warnings(record) == []
    assert ps.upgrade_warnings(record) == []
