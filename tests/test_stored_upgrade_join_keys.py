"""Undeclared join keys become hidden base columns of their own document on load (spec: models/join-keys)."""

from __future__ import annotations

import asyncio
import warnings
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path

import pytest
import sqlglot
from sqlglot import exp
from sqlglot.expressions.core import Expression

from slayer.core.enums import DataType
from slayer.core.models import DatasourceConfig
from slayer.database import engine_factory
from slayer.storage.base import _RAW_PASS
from slayer.storage.document_keys import keys_for
from tests._stored_upgrade_fixtures import (
    assert_current,
    raw_ossie,
    slayer_payload,
    AMOUNT_BY_REGION,
    BACKENDS,
    DS,
    by_dimension,
    field_of,
    customers_v10,
    orders_v10,
    raw_doc,
    raw_store,
    run,
    seed_shop,
    stored_bytes,
)
from tests._storage_upgrade_cli import store_path, upgrade

REGION_QUERY = {"population": "orders", "dimensions": ["customers.region"], "metrics": ["sum(orders.amount)"]}


@pytest.fixture(params=["duckdb", "sqlite"])
def shop_ds(request: pytest.FixtureRequest, tmp_path: Path) -> Generator[DatasourceConfig]:
    dialect = request.param
    db = str(tmp_path / f"shop.{dialect}")
    seed_shop(db, dialect=dialect)
    ds = DatasourceConfig(name=DS, type=dialect, database=db)
    try:
        yield ds
    finally:
        engine_factory.invalidate_engine(ds)


def _hidden(doc: dict, name: str) -> dict:
    """The raw field ``name`` of a stored dataset, spelled as its version stores it."""
    [col] = [c for c in doc[keys_for(entity="SlayerModel", version=doc.get("version", 1)).fields] if c.get("name") == name]
    return col


def _join_on(sql: str, *, dialect: str) -> Expression:
    [join] = list(sqlglot.parse_one(sql, read=dialect).find_all(exp.Join))
    on = join.args.get("on")
    assert on is not None
    return on


def _assert_cast_free_key_equality(sql: str, *, dialect: str) -> None:
    on = _join_on(sql, dialect=dialect)
    assert not list(on.find_all(exp.Cast, exp.TryCast)), on.sql(dialect=dialect)
    assert isinstance(on, exp.EQ), on.sql(dialect=dialect)
    assert {c.name for c in on.find_all(exp.Column)} == {"customer_id", "id"}


class TestSourceSide:
    @pytest.mark.parametrize("backend", BACKENDS)
    async def test_cube_import_shape_loads_with_hidden_key(self, tmp_path, shop_ds: DatasourceConfig, backend):
        base = str(tmp_path / "store")
        storage = await raw_store(backend=backend, base=base, datasource=shop_ds,
                                  models=[orders_v10(declare_fk=False), customers_v10()])
        before = stored_bytes(backend=backend, base=base, name="orders")
        orders = await storage.get_dataset("orders", data_source=DS)
        assert orders is not None
        col = field_of(orders, "customer_id")
        assert col.hidden is True
        assert stored_bytes(backend=backend, base=base, name="orders") == before
        assert (await asyncio.to_thread(upgrade, store_path(storage))).code == 0
        doc = await raw_ossie(storage, "orders")
        assert_current(doc)
        [key] = [f for f in doc["dataset"]["fields"] if f["name"] == "customer_id"]
        assert (slayer_payload(key).get("field") or {}).get("hidden") is True
        assert key["datatype"] == "Integer"

    @pytest.mark.parametrize("backend", BACKENDS)
    async def test_query_returns_the_0_10_2_rows_with_cast_free_on(self, tmp_path, shop_ds: DatasourceConfig, backend):
        storage = await raw_store(backend=backend, base=str(tmp_path / "store"), datasource=shop_ds,
                                  models=[orders_v10(declare_fk=False), customers_v10()])
        resp = await run(storage, REGION_QUERY)
        assert by_dimension(resp, dim_suffix="region") == AMOUNT_BY_REGION
        dry = await run(storage, REGION_QUERY, dry_run=True)
        assert dry.sql is not None
        assert shop_ds.type is not None
        _assert_cast_free_key_equality(dry.sql, dialect=shop_ds.type)

    @pytest.mark.parametrize("backend", BACKENDS)
    async def test_second_load_is_a_noop_and_resave_passes(self, tmp_path, shop_ds: DatasourceConfig, backend):
        base = str(tmp_path / "store")
        storage = await raw_store(backend=backend, base=base, datasource=shop_ds,
                                  models=[orders_v10(declare_fk=False), customers_v10()])
        assert await storage.get_dataset("orders", data_source=DS) is not None
        after_first = stored_bytes(backend=backend, base=base, name="orders")
        orders = await storage.get_dataset("orders", data_source=DS)
        assert orders is not None
        assert stored_bytes(backend=backend, base=base, name="orders") == after_first
        await storage.save_dataset(orders)

    async def test_hidden_key_type_defaults_when_peer_type_is_unknown(self, tmp_path, shop_ds: DatasourceConfig):
        customers = customers_v10()
        customers["columns"][0]["type"] = "not_a_type"
        storage = await raw_store(backend="yaml", base=str(tmp_path / "store"), datasource=shop_ds,
                                  models=[orders_v10(declare_fk=False), customers])
        orders = await storage.get_dataset("orders", data_source=DS)
        assert orders is not None
        assert field_of(orders, "customer_id").datatype in (None, DataType.STRING)


class TestTargetSide:
    @pytest.mark.parametrize("backend", BACKENDS)
    @pytest.mark.parametrize("target_version", [10, 13])
    async def test_undeclared_target_key_becomes_hidden(self, tmp_path, shop_ds: DatasourceConfig, backend, target_version):
        storage = await raw_store(
            backend=backend, base=str(tmp_path / "store"), datasource=shop_ds,
            models=[orders_v10(), customers_v10(declare_pk=False, version=target_version)])
        customers = await storage.get_dataset("customers", data_source=DS)
        assert customers is not None
        col = field_of(customers, "id")
        assert col.hidden is True
        assert col.datatype is DataType.INTEGER
        resp = await run(storage, REGION_QUERY)
        assert by_dimension(resp, dim_suffix="region") == AMOUNT_BY_REGION

    @pytest.mark.parametrize("backend", BACKENDS)
    async def test_query_through_undeclared_target_key(self, tmp_path, shop_ds: DatasourceConfig, backend):
        storage = await raw_store(
            backend=backend, base=str(tmp_path / "store"), datasource=shop_ds,
            models=[orders_v10(), customers_v10(declare_pk=False)])
        resp = await run(storage, REGION_QUERY)
        assert by_dimension(resp, dim_suffix="region") == AMOUNT_BY_REGION
        orders = await storage.get_dataset("orders", data_source=DS)
        assert orders is not None
        assert [c.name for c in orders.fields].count("id") == 0

    async def test_query_backed_target_is_untouched(self, tmp_path, shop_ds: DatasourceConfig):
        qb = {"version": 10, "name": "customers", "data_source": DS,
              "source_queries": [{"source_model": "people", "dimensions": ["region"],
                                  "measures": [{"formula": "count(*)", "name": "n"}]}]}
        people = {**customers_v10(), "name": "people"}
        storage = await raw_store(backend="yaml", base=str(tmp_path / "store"), datasource=shop_ds,
                                  models=[orders_v10(), qb, people])
        model = await storage.get_dataset("customers", data_source=DS)
        assert model is not None
        assert "id" not in {c.name for c in model.fields}


class TestFirstOpenCost:
    @pytest.mark.parametrize("backend", BACKENDS)
    async def test_load_models_reads_each_raw_document_a_bounded_number_of_times(self, tmp_path, backend):
        n = 20
        models = [
            {"version": 10, "name": f"m{i}", "sql_table": f"t{i}", "data_source": DS,
             "columns": [{"name": "id", "type": "INT", "primary_key": True}],
             "joins": [{"target_model": f"m{(i + 1) % n}", "join_pairs": [["fk", "id"]], "cardinality": "many_to_one"}]}
            for i in range(n)
        ]
        storage = await raw_store(backend=backend, base=str(tmp_path / "store"), datasource=None, models=models)
        read = storage._load_raw_dataset_dict
        reads: list[str] = []

        async def counted(*, name: str, data_source: str) -> dict | None:
            reads.append(name)
            return await read(name=name, data_source=data_source)

        storage._load_raw_dataset_dict = counted  # type: ignore[method-assign]
        loaded, failed = await storage.load_datasets(data_source=DS)
        assert (len(loaded), failed) == (n, [])
        assert all(field_of(m, "fk").hidden for m in loaded)
        assert len(reads) <= 3 * n


@contextmanager
def _raw_pass() -> Generator[None]:
    token = _RAW_PASS.set({})
    try:
        yield
    finally:
        _RAW_PASS.reset(token)


class TestRawPassMemo:
    async def test_two_backends_never_share_a_read(self, tmp_path):
        stores = [
            await raw_store(backend="yaml", base=str(tmp_path / f"s{i}"), datasource=None,
                            models=[customers_v10(declare_pk=bool(i))])
            for i in range(2)
        ]
        with _raw_pass():
            docs = [await s._cached_raw_dataset_dict(name="customers", data_source=DS) for s in stores]
        assert [[c["name"] for c in d["columns"]][0] for d in docs if d] == ["name", "id"]

    @pytest.mark.parametrize("backend", BACKENDS)
    async def test_cancelled_waiter_does_not_fail_the_other(self, tmp_path, backend):
        storage = await raw_store(backend=backend, base=str(tmp_path / "store"), datasource=None,
                                  models=[customers_v10()])
        read, gate = storage._load_raw_dataset_dict, asyncio.Event()

        async def slow(*, name: str, data_source: str) -> dict | None:
            await gate.wait()
            return await read(name=name, data_source=data_source)

        storage._load_raw_dataset_dict = slow  # type: ignore[method-assign]
        with _raw_pass():
            first, second = (asyncio.ensure_future(storage._cached_raw_dataset_dict(name="customers", data_source=DS))
                             for _ in range(2))
            await asyncio.sleep(0)
            first.cancel()
            gate.set()
            doc = await second
        assert doc is not None
        assert doc["name"] == "customers"

    @pytest.mark.parametrize("backend", BACKENDS)
    async def test_column_sample_update_is_seen_within_the_pass(self, tmp_path, backend):
        storage = await raw_store(backend=backend, base=str(tmp_path / "store"), datasource=None,
                                  models=[customers_v10()])
        with _raw_pass():
            await storage._cached_raw_dataset_dict(name="customers", data_source=DS)
            await storage.update_field_sampled(data_source=DS, dataset_name="customers", field_name="region",
                                                sampled="s", sampled_values=["North"], distinct_count=1)
            assert await storage._cached_raw_dataset_dict(name="customers", data_source=DS) is None
            loaded = await storage.get_dataset("customers", data_source=DS)
            assert loaded is not None
            region = loaded.get_field("region")
            assert region is not None
            assert region.distinct_count == 1
        # The sample's write moves the 2.0 row into the datasource model.
        [region] = [f for f in (await raw_ossie(storage, "customers"))["dataset"]["fields"] if f["name"] == "region"]
        assert slayer_payload(region)["field"]["distinct_count"] == 1


class TestLeftForValidation:
    @pytest.mark.parametrize("backend", BACKENDS)
    async def test_dotted_key_fails_while_siblings_load(self, tmp_path, shop_ds: DatasourceConfig, backend):
        orders = orders_v10(declare_fk=False, joins=[
            {"target_model": "customers", "join_pairs": [["orders.customer_id", "id"]]}])
        storage = await raw_store(backend=backend, base=str(tmp_path / "store"), datasource=shop_ds,
                                  models=[orders, customers_v10()])
        with pytest.raises(ValueError, match=r"orders\.customer_id"):
            await storage.get_dataset("orders", data_source=DS)
        assert await storage.get_dataset("customers", data_source=DS) is not None
        assert "orders.customer_id" not in {c["name"] for c in (await raw_doc(storage, "orders"))["columns"]}

    async def test_corrupt_sibling_does_not_block_the_target_scan(self, tmp_path, shop_ds: DatasourceConfig):
        storage = await raw_store(
            backend="sqlite", base=str(tmp_path / "store"), datasource=shop_ds,
            models=[orders_v10(), customers_v10(declare_pk=False)],
            raw_rows=[("broken", "{not json")])
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            customers = await storage.get_dataset("customers", data_source=DS)
            orders = await storage.get_dataset("orders", data_source=DS)
        assert orders is not None
        assert customers is not None
        assert "id" in {c.name for c in customers.fields}
        assert not [w for w in caught if "broken" in str(w.message)]
        with pytest.raises(ValueError, match="broken"):
            await storage.get_dataset("broken", data_source=DS)

    async def test_corrupt_sibling_warns_once_per_enumeration(self, tmp_path, shop_ds: DatasourceConfig):
        storage = await raw_store(
            backend="sqlite", base=str(tmp_path / "store"), datasource=shop_ds,
            models=[orders_v10(), customers_v10(declare_pk=False)],
            raw_rows=[("broken", "{not json")])
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            [spine] = await storage.builtin_datasets(DS, detailed=True)
        assert spine is not None
        unloadable = [w for w in caught
                      if getattr(getattr(w.message, "payload", None), "kind", None) == "unloadable_document"]
        assert len(unloadable) == 1
        assert "broken" in str(unloadable[0].message)
