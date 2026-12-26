"""Stored root extensions move into ``extensions`` on load, silently (spec: models/stored-upgrade)."""

from __future__ import annotations

import warnings
from collections.abc import Iterator

import pytest

from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.core.query import DatasetExtension, SlayerQuery, query_stages
from slayer.core.warnings import SlayerStoredUpgradeNeededWarning
from slayer.database import engine_factory
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.memories.models import Memory
from slayer.storage.base import StorageBackend
from slayer.storage.migrations import CURRENT_VERSIONS, stamp_stored
from tests._stored_upgrade_fixtures import (
    BACKENDS,
    DS,
    by_dimension,
    customers_v10,
    metric_total,
    memory_v2,
    orders_v10,
    query_backed_v10,
    raw_ossie,
    source_queries,
    raw_store,
    rev_query,
    run,
    seed_shop,
)

LEGACY_EXTENSION = {
    "source_name": "orders",
    "joins": [{"target_model": "customers", "join_pairs": [["customer_id", "id"]], "cardinality": "many_to_one"}],
}
#: The rows the stage returned before the upgrade: sum(amount * 2) by customers.region.
RECORDED = {"North": 240.0, "South": 180.0}


def _stage(version: int | None = 9) -> dict:
    stage = {"source_model": LEGACY_EXTENSION, "dimensions": ["customers.region"],
             "measures": [{"formula": "sum(amount * 2)", "name": "rev2"}]}
    return stage if version is None else {"version": version, **stage}


def _assert_upgraded(query: SlayerQuery | None) -> None:
    assert query is not None
    assert query.version == CURRENT_VERSIONS["SlayerQuery"]
    assert query.population == "orders"
    (extension,) = query.extensions or []
    assert isinstance(extension, DatasetExtension)
    assert extension.dataset == "orders"
    assert [(j.to, j.column_pairs) for j in extension.relationships or []] == [("customers", [("customer_id", "id")])]


@pytest.fixture(autouse=True)
def quiet() -> Iterator[list[warnings.WarningMessage]]:
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        yield caught
    assert [str(w.message) for w in caught if issubclass(w.category, FutureWarning)
        and not isinstance(w.message, SlayerStoredUpgradeNeededWarning)] == []


@pytest.fixture
def shop_ds(tmp_path) -> Iterator[DatasourceConfig]:
    db = str(tmp_path / "shop.duckdb")
    seed_shop(db, dialect="duckdb")
    ds = DatasourceConfig(name=DS, type="duckdb", database=db)
    try:
        yield ds
    finally:
        engine_factory.invalidate_engine(ds)


async def _qb_store(tmp_path, ds: DatasourceConfig, backend: str) -> StorageBackend:
    qb = query_backed_v10(name="rev2_q", stages=[_stage()], version=CURRENT_VERSIONS["SlayerModel"])
    return await raw_store(backend=backend, base=str(tmp_path / "store"), datasource=ds,
                           models=[orders_v10(), customers_v10(), qb])


class TestVersion:
    def test_query_version_bumped(self) -> None:
        assert CURRENT_VERSIONS["SlayerQuery"] >= 13


class TestQueryDocument:
    @pytest.mark.parametrize("version", [9, 10, 11, 12])
    def test_a_stored_query_converts_silently(self, version: int) -> None:
        _assert_upgraded(SlayerQuery.model_validate(_stage(version=version)))

    def test_upgrade_is_idempotent(self) -> None:
        once = SlayerQuery.model_validate(_stage())
        dumped = once.model_dump(mode="json", exclude_none=True)
        twice = SlayerQuery.model_validate(dumped)
        assert twice == once
        assert twice.model_dump(mode="json", exclude_none=True) == dumped
        assert dumped["population"] == "orders"


class TestStoredModels:
    @pytest.mark.parametrize("backend", BACKENDS)
    async def test_a_query_backed_model_stage_loads_upgraded_and_returns_its_rows(
        self, tmp_path, shop_ds, backend: str,
    ) -> None:
        storage = await _qb_store(tmp_path, shop_ds, backend)
        model = await storage.get_dataset("rev2_q", data_source=DS)
        assert model is not None
        _assert_upgraded((query_stages(model.source_queries) or [None])[0])
        resp = await run(storage, {"population": "rev2_q", "dimensions": ["rev2_q.customers__region"],
                                   "metrics": [{"metric": "sum(rev2_q.rev2)", "alias": "t"}]})
        assert by_dimension(resp, dim_suffix="customers__region") == RECORDED

    async def test_a_saved_query_run_by_name_returns_its_rows(self, tmp_path, shop_ds) -> None:
        storage = await _qb_store(tmp_path, shop_ds, "yaml")
        engine = SlayerQueryEngine(storage=storage)
        try:
            resp = await engine.execute("rev2_q")
        finally:
            engine.close()
        assert by_dimension(resp, dim_suffix="region") == RECORDED

    @pytest.mark.parametrize("backend", BACKENDS)
    async def test_a_save_writes_the_upgraded_form_and_reloads_unchanged(
        self, tmp_path, shop_ds, backend: str,
    ) -> None:
        storage = await _qb_store(tmp_path, shop_ds, backend)
        model = await storage.get_dataset("rev2_q", data_source=DS)
        assert model is not None
        await storage.save_dataset(model)
        [stage] = source_queries((await raw_ossie(storage, "rev2_q"))["dataset"])
        assert stage["version"] == CURRENT_VERSIONS["SlayerQuery"]
        assert stage["population"] == "orders"
        assert [e["dataset"] for e in stage["extensions"]] == ["orders"]
        assert await storage.get_dataset("rev2_q", data_source=DS) == model.model_copy(update={"semantic_model": DS})

    def test_a_current_version_model_holding_a_stored_stage(self) -> None:
        doc = query_backed_v10(name="rev2_q", stages=[_stage()], version=CURRENT_VERSIONS["SlayerModel"])
        _assert_upgraded((query_stages(SlayerDataset.model_validate(doc).source_queries) or [None])[0])


class TestMemories:
    @pytest.mark.parametrize("backend", BACKENDS)
    async def test_a_current_version_memory_holding_a_stored_query(
        self, tmp_path, shop_ds, backend: str,
    ) -> None:
        memory = memory_v2(memory_id="m_ext", query=_stage(), version=CURRENT_VERSIONS["Memory"])
        storage = await raw_store(backend=backend, base=str(tmp_path / "store"), datasource=shop_ds,
                                  models=[orders_v10(), customers_v10()], memories=[memory])
        loaded = await storage.get_memory("m_ext")
        _assert_upgraded(loaded.query)
        assert loaded.query is not None
        assert by_dimension(await run(storage, loaded.query), dim_suffix="region") == RECORDED

    def test_an_unversioned_stored_memory(self) -> None:
        doc = {"id": "m_old", "learning": "x", "entities": [], "query": _stage(version=None)}
        _assert_upgraded(Memory.model_validate(stamp_stored(doc)).query)

    def test_a_memory_dump_reloads_unchanged(self) -> None:
        memory = Memory.model_validate(memory_v2(memory_id="m_ext", query=_stage(), version=CURRENT_VERSIONS["Memory"]))
        again = Memory.model_validate(memory.model_dump(mode="json", exclude_none=True))
        assert again == memory


EXTENDED_ORDERS = {
    "source_name": "orders",
    "columns": [{"name": "extended_date", "sql": "CAST(ordered_at AS DATE)", "type": "DATE"},
                {"name": "status_code", "sql": "status", "type": "TEXT"}],
}
EXTENDED_CUSTOMERS = {
    "source_name": "customers",
    "columns": [{"name": "signup_day", "sql": "CAST(signed_up_at AS DATE)", "type": "DATE"}],
}


def _legacy_root_stage(stored_filter: str) -> dict:
    return {"version": 9, **rev_query(filters=[stored_filter]), "source_model": EXTENDED_ORDERS}


def _extensions_stage(stored_filter: str) -> dict:
    return {"version": 12, **rev_query(filters=[stored_filter]), "extensions": [EXTENDED_CUSTOMERS]}


async def _loaded_stage(storage: StorageBackend) -> SlayerQuery:
    model = await storage.get_dataset("rev_x", data_source=DS)
    assert model is not None
    (stage,) = query_stages(model.source_queries)
    return stage


def _assert_no_extension_columns(query: SlayerQuery) -> None:
    assert all("columns" not in e for e in query.model_dump(exclude_none=True).get("extensions", []))


class TestExtensionColumnFilterLiterals:
    @pytest.mark.parametrize("backend", BACKENDS)
    @pytest.mark.parametrize(("stage", "repaired", "expected"), [
        pytest.param(_legacy_root_stage("extended_date >= '2024/01/01'"),
                     "CAST(CAST(orders.ordered_at AS DATE) AS DATE) >= '2024-01-01'", 200.0,
                     id="legacy-root-extension-column"),
        pytest.param(_legacy_root_stage("ordered_at >= '2024/01/01'"), "orders.ordered_at >= '2024-01-01'", 200.0,
                     id="legacy-root-base-column"),
        pytest.param(_extensions_stage("customers.signup_day >= '2024/01/01'"),
                     "CAST(CAST(customers.signed_up_at AS DATE) AS DATE) >= '2024-01-01'", 180.0,
                     id="extension-of-joined-model"),
    ])
    async def test_a_stored_stage_filter_on_an_extension_column_is_repaired_and_runs(
        self, tmp_path, shop_ds, backend: str, stage: dict, repaired: str, expected: float,
    ) -> None:
        qb = query_backed_v10(name="rev_x", stages=[stage])
        storage = await raw_store(backend=backend, base=str(tmp_path / "store"), datasource=shop_ds,
                                  models=[orders_v10(), customers_v10(), qb])
        loaded = await _loaded_stage(storage)
        assert loaded.filters == [repaired]
        _assert_no_extension_columns(loaded)
        resp = await run(storage, {"population": "rev_x", "metrics": ["sum(rev_x.rev)"]})
        assert metric_total(resp, metric="rev_sum") == expected

    async def test_a_non_temporal_extension_column_literal_stays_verbatim(self, tmp_path, shop_ds) -> None:
        qb = query_backed_v10(name="rev_x", stages=[_legacy_root_stage("status_code = '2024/01/01'")])
        storage = await raw_store(backend="yaml", base=str(tmp_path / "store"), datasource=shop_ds,
                                  models=[orders_v10(), customers_v10(), qb])
        loaded = await _loaded_stage(storage)
        assert loaded.filters == ["orders.status = '2024/01/01'"]
        _assert_no_extension_columns(loaded)
        resp = await run(storage, {"population": "rev_x", "metrics": ["sum(rev_x.rev)"]})
        assert metric_total(resp, metric="rev_sum") == 60.0

    @pytest.mark.parametrize("backend", BACKENDS)
    async def test_a_stored_memory_filter_on_a_legacy_extension_column_is_repaired(
        self, tmp_path, shop_ds, backend: str,
    ) -> None:
        memory = memory_v2(memory_id="m_ext_f", query=_legacy_root_stage("extended_date >= '2024/01/01'"))
        storage = await raw_store(backend=backend, base=str(tmp_path / "store"), datasource=shop_ds,
                                  models=[orders_v10(), customers_v10()], memories=[memory])
        loaded = await storage.get_memory("m_ext_f")
        assert loaded.query is not None
        assert loaded.query.filters == ["CAST(CAST(orders.ordered_at AS DATE) AS DATE) >= '2024-01-01'"]
        _assert_no_extension_columns(loaded.query)
        assert metric_total(await run(storage, loaded.query), metric="rev") == 200.0
