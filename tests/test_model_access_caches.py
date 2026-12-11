"""Caches are keyed by the store's view: tag sets never share entries, bypass shares the inner one."""

from __future__ import annotations

import asyncio
import gc
import os
import tempfile
import time
from collections.abc import AsyncGenerator
from typing import cast

import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.pg_facade.connection import PgConnection
from slayer.search import graph as search_graph
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_storage import SQLiteStorage
from slayer.storage.access_filtered import AccessFilteredStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests._dataset_access_fixtures import (
    ACCESS_PARAMS,
    ALL_LOADABLE,
    DS,
    HIDDEN_FROM_FIN,
    VISIBLE_TO_FIN,
    AccessStore,
    access_store,
    must_get,
)
from tests._dev2474_fixtures import FLIGHTS_DS, hide, view
from tests._dev2476_fixtures import flights_engine
from tests._wire_fixtures import pg_connect
from tests._stored_upgrade_fixtures import customers_v10, orders_v10, raw_store

DATASETS = "MATCH (m:Dataset) RETURN m.id AS id"
VISIBLE_TO_HR = ALL_LOADABLE - {"fin", "fin_hop", "fin_ordered", "fin_report"}


@pytest.fixture(params=ACCESS_PARAMS)
async def store(request) -> AsyncGenerator[AccessStore]:
    backend, dialect = request.param
    async with access_store(backend=backend, dialect=dialect) as s:
        yield s


@pytest.fixture(autouse=True)
def _fresh_graph_cache():
    search_graph.clear_cache()
    yield
    search_graph.clear_cache()


def canonical(names) -> set[str]:
    return {f"{DS}.{n}" for n in names}


async def graph_datasets(storage: StorageBackend) -> set[str]:
    return set(await search_graph.get_filtered_ids(DATASETS, storage))


class _NoFingerprintYAML(YAMLStorage):
    """A backend reporting no content fingerprint (the base default)."""

    async def graph_fingerprint(self):
        return await StorageBackend.graph_fingerprint(self)

    async def cache_identity(self):
        return await StorageBackend.cache_identity(self)


def _table_dataset(name: str) -> SlayerDataset:
    return SlayerDataset(name=name, sql_table="t", data_source=DS, fields=[DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True)])


class TestGraphCache:
    async def test_alternating_tag_sets_never_share_a_graph(self, store: AccessStore) -> None:
        fin = AccessFilteredStorage(store.storage, tags={"fin"}, bypass=False)
        hr = AccessFilteredStorage(store.storage, tags={"hr"}, bypass=False)
        for _ in range(3):
            assert await graph_datasets(fin) == canonical(VISIBLE_TO_FIN)
            assert await graph_datasets(hr) == canonical(VISIBLE_TO_HR)
        assert len(search_graph._cache) <= 2

    async def test_short_lived_wrappers_never_share_a_graph(self, store: AccessStore) -> None:
        for _ in range(3):
            fin = AccessFilteredStorage(store.storage, tags={"fin"}, bypass=False)
            assert await graph_datasets(fin) == canonical(VISIBLE_TO_FIN)
            del fin
            gc.collect()
            hr = AccessFilteredStorage(store.storage, tags={"hr"}, bypass=False)
            assert await graph_datasets(hr) == canonical(VISIBLE_TO_HR)
            del hr
            gc.collect()
        assert len(search_graph._cache) <= 2

    async def test_retag_behind_a_future_mtime_reaches_a_fresh_view(self) -> None:
        async with access_store(backend="yaml", dialect="sqlite", unloadable=False) as s:
            yaml_store = cast(YAMLStorage, s.storage)
            future = time.time() + 3600
            os.utime(os.path.join(yaml_store.datasources_dir, f"{DS}.yaml"), (future, future))
            assert f"{DS}.pub" in await graph_datasets(AccessFilteredStorage(s.storage, tags={"fin"}, bypass=False))
            pub = await must_get(s.storage, "pub")
            await s.storage.save_dataset(pub.model_copy(update={"access_tags": ["hr"]}), _validate=False)
            assert f"{DS}.pub" not in await graph_datasets(AccessFilteredStorage(s.storage, tags={"fin"}, bypass=False))

    async def test_bypass_shares_the_inner_entry(self, store: AccessStore) -> None:
        await graph_datasets(store.storage)
        assert await graph_datasets(AccessFilteredStorage(store.storage, tags=set(), bypass=True)) == canonical(ALL_LOADABLE)
        assert len(search_graph._cache) == 1

    async def test_no_fingerprint_backend_rebuilds_after_a_change(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            storage = _NoFingerprintYAML(base_dir=tmp)
            await storage.save_datasource(DatasourceConfig(name=DS, type="sqlite", database=os.path.join(tmp, "x.db")))
            await storage.save_dataset(_table_dataset("first"), _validate=False)
            assert await graph_datasets(storage) == canonical({"first"})
            await storage.save_dataset(_table_dataset("second"), _validate=False)
            assert await graph_datasets(storage) == canonical({"first", "second"})


class TestCacheIdentity:
    async def test_file_backends_use_their_absolute_path(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            assert await YAMLStorage(base_dir=tmp).cache_identity() == os.path.abspath(tmp)
            db = os.path.join(tmp, "s.db")
            assert await SQLiteStorage(db_path=db).cache_identity() == os.path.abspath(db)

    async def test_other_backends_get_a_stable_per_instance_identity(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            a, b = _NoFingerprintYAML(base_dir=tmp), _NoFingerprintYAML(base_dir=tmp)
            first = await a.cache_identity()
            assert await a.cache_identity() == first
            assert await a.cache_identity() != await b.cache_identity()

    async def test_wrapper_identity_is_the_view(self, store: AccessStore) -> None:
        inner = await store.storage.cache_identity()

        def wrap(*tags: str, bypass: bool = False) -> AccessFilteredStorage:
            return AccessFilteredStorage(store.storage, tags=set(tags), bypass=bypass)

        assert await wrap("fin").cache_identity() == (inner, frozenset({"fin"}), False)
        fin_a, fin_b = wrap("fin"), wrap("fin")
        assert await fin_a.cache_identity() == await fin_b.cache_identity()
        assert await wrap("fin").cache_identity() != await wrap("hr").cache_identity()
        assert await wrap("x", bypass=True).cache_identity() == inner

    async def test_default_fingerprint_is_unknown(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            assert await _NoFingerprintYAML(base_dir=tmp).graph_fingerprint() is None

    async def test_wrapper_fingerprint_follows_the_inner_one(self, store: AccessStore) -> None:
        fin = AccessFilteredStorage(store.storage, tags={"fin"}, bypass=False)
        hr = AccessFilteredStorage(store.storage, tags={"hr"}, bypass=False)
        before = await fin.graph_fingerprint()
        assert before is not None
        assert before != await hr.graph_fingerprint()
        await store.storage.save_dataset(_table_dataset("extra"), _validate=False)
        assert await fin.graph_fingerprint() != before

    async def test_wrapper_over_unknown_fingerprint_is_unknown(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fin = AccessFilteredStorage(_NoFingerprintYAML(base_dir=tmp), tags={"fin"}, bypass=False)
            assert await fin.graph_fingerprint() is None


class TestViewFreshness:
    async def test_view_follows_inner_writes(self, store: AccessStore) -> None:
        fin = AccessFilteredStorage(store.storage, tags={"fin"}, bypass=False)
        assert set(await fin.list_datasets(DS)) == VISIBLE_TO_FIN
        await store.storage.save_dataset(_table_dataset("extra"), _validate=False)
        assert set(await fin.list_datasets(DS)) == VISIBLE_TO_FIN | {"extra"}
        pub = await must_get(store.storage, "pub")
        await store.storage.save_dataset(pub.model_copy(update={"access_tags": ["hr"]}), _validate=False)
        assert set(await fin.list_datasets(DS)) == (VISIBLE_TO_FIN | {"extra"}) - {"pub"}
        assert HIDDEN_FROM_FIN.isdisjoint(await fin.list_datasets(DS))

    async def test_wire_catalog_rebuilds_without_a_fingerprint(self) -> None:
        """One connection lists a dataset saved after its first catalog answer."""
        listing = "SELECT table_name FROM information_schema.tables WHERE table_name IN ('first', 'second')"
        with tempfile.TemporaryDirectory() as tmp:
            storage = _NoFingerprintYAML(base_dir=tmp)
            await storage.save_datasource(DatasourceConfig(name=DS, type="sqlite", database=os.path.join(tmp, "x.db")))
            await storage.save_dataset(_table_dataset("first"), _validate=False)
            engine = SlayerQueryEngine(storage=storage)
            loop = asyncio.get_running_loop()

            async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
                try:
                    await PgConnection(reader, writer, engine=engine, storage=storage, token=None, tls_ctx=None,
                                       catalog_ttl_seconds=0.0).run()
                finally:
                    writer.close()

            def client(port: int) -> tuple[set[str], set[str]]:
                with pg_connect(port, dbname=DS) as connection:
                    before = {name for (name,) in connection.execute(listing).fetchall()}
                    asyncio.run_coroutine_threadsafe(
                        storage.save_dataset(_table_dataset("second"), _validate=False), loop).result(timeout=30)
                    return before, {name for (name,) in connection.execute(listing).fetchall()}

            server = await asyncio.start_server(handle, host="127.0.0.1", port=0)
            try:
                before, after = await asyncio.to_thread(client, server.sockets[0].getsockname()[1])
            finally:
                server.close()
                await server.wait_closed()
                await engine.aclose()
                engine.close()
        assert (before, after) == ({"first"}, {"first", "second"})


@pytest.mark.parametrize("backend", ["yaml", "sqlite"])
async def test_concurrent_first_reads_of_a_pre_v15_store_agree(backend: str) -> None:
    with tempfile.TemporaryDirectory() as tmp:
        inner = await raw_store(
            backend=backend, base=tmp, datasource=DatasourceConfig(name="shop", type="sqlite", database=os.path.join(tmp, "x.db")),
            models=[orders_v10(version=14), customers_v10(version=14)],
        )
        fin = AccessFilteredStorage(inner, tags={"fin"}, bypass=False)
        listings = await asyncio.gather(*(fin.list_datasets("shop") for _ in range(8)))
        models = await asyncio.gather(*(fin.get_dataset("orders", data_source="shop") for _ in range(8)))
        assert all(sorted(names) == ["customers", "orders"] for names in listings)
        assert all(m is not None and [j.to for j in m.relationships] == ["customers"] for m in models)
        assert sorted(await fin.list_datasets("shop")) == ["customers", "orders"]


@pytest.mark.parametrize("first", ["load_datasets", "ontology_use"])
async def test_a_view_first_built_by_load_datasets_sees_the_document_datasets(tmp_path, first: str) -> None:
    """The caller's view is the same whichever read builds it first, document datasets included."""
    async with flights_engine("duckdb", tmp_path) as engine:
        await hide(engine.storage, "AIRCRAFT", data_source=FLIGHTS_DS)
        caller = view(engine.storage)
        if first == "load_datasets":
            loaded, _ = await caller.load_datasets(data_source=FLIGHTS_DS)
        else:
            loaded = (await caller.ontology_use(FLIGHTS_DS)).datasets
        again, _ = await caller.load_datasets(data_source=FLIGHTS_DS)
    expected = {"AIRPORT", "CARRIER", "FLIGHT", "ROUTE", "RUNWAY"}
    assert {d.name for d in loaded} == {d.name for d in again} == expected
