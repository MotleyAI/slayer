"""Stored extension columns are inlined on load; an unconvertible document fails to load, untouched.

Spec: models/stored-upgrade › Stored extension columns are inlined.
"""

from __future__ import annotations

import os
import warnings
from collections.abc import Iterator
from typing import Any

import pytest
import yaml

from slayer.core.enums import DataType
from slayer.core.errors import StoredDocumentLoadError
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.query import QueryDimension, QueryMetric, SlayerQuery, query_stages
from slayer.database import engine_factory
from slayer.storage.base import StorageBackend
from slayer.storage.migrations import CURRENT_VERSIONS
from slayer.storage.sqlite_conn import transaction
from tests._engine_helpers import owned_query_engine
from tests._stored_upgrade_fixtures import (
    BACKENDS,
    DS,
    customers_v10,
    memory_v2,
    orders_v10,
    query_backed_v10,
    raw_ossie,
    assert_current,
    source_queries,
    raw_store,
    region_join,
    regions_v10,
    run,
    seed_shop,
    stored_bytes,
)

#: Stored versions written before this change.
_MODEL_V, _QUERY_V, _MEMORY_V = 21, 13, 9
_OTHER_DS = "archive"
_REV = {"formula": "sum(amount)", "name": "rev"}


def _stage(**fields: Any) -> dict:
    return {"version": _QUERY_V, "source_model": "orders", **fields}


def _qb(name: str, *stages: dict) -> dict:
    return query_backed_v10(name=name, stages=list(stages), version=_MODEL_V)


def _ext(source_name: str, *columns: dict, **fields: Any) -> dict:
    return {"source_name": source_name, "columns": list(columns), **fields}


@pytest.fixture
def shop_ds(tmp_path) -> Iterator[DatasourceConfig]:
    db = str(tmp_path / "shop.duckdb")
    seed_shop(db, dialect="duckdb")
    ds = DatasourceConfig(name=DS, type="duckdb", database=db)
    try:
        yield ds
    finally:
        engine_factory.invalidate_engine(ds)


async def _store(tmp_path, ds: DatasourceConfig, backend: str, *docs: dict, orders: dict | None = None,
                 memories: tuple[dict, ...] = ()) -> StorageBackend:
    return await raw_store(backend=backend, base=str(tmp_path / "store"), datasource=ds,
                           models=[orders or orders_v10(), customers_v10(), *docs], memories=memories)


async def _load(storage: StorageBackend, name: str) -> tuple[SlayerDataset, list[warnings.WarningMessage]]:
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        model = await storage.get_dataset(name, data_source=DS)
    assert model is not None
    return model, list(caught)


def _conversion_warnings(caught: list[warnings.WarningMessage], *, document: str, column: str) -> list[str]:
    return [str(w.message) for w in caught if document in str(w.message) and column in str(w.message)]


def _stage_of(dataset: SlayerDataset) -> SlayerQuery:
    (stage,) = query_stages(dataset.source_queries)
    return stage


def _no_extension_columns(query: SlayerQuery) -> None:
    for extension in query.extensions or []:
        assert "columns" not in extension.model_dump(exclude_none=True)


def _rows(resp: Any, *keys: str) -> list[tuple]:
    return sorted(tuple(r[k] for k in keys) for r in resp.data)


# --------------------------------------------------------------------------- #
# Use sites.
# --------------------------------------------------------------------------- #
_TIER = _stage(extensions=[_ext("customers", {"name": "tier_label", "sql": "upper(region)"})],
               dimensions=["customers.tier_label"], measures=[_REV])


class TestDimension:
    @pytest.mark.parametrize("backend", BACKENDS)
    async def test_a_joined_column_keeps_its_stage_column(self, tmp_path, shop_ds, backend: str) -> None:
        storage = await _store(tmp_path, shop_ds, backend, _qb("rev_by_tier", _TIER))
        model, caught = await _load(storage, "rev_by_tier")
        stage = _stage_of(model)
        _no_extension_columns(stage)
        assert QueryDimension(field="upper(customers.region)", alias="customers__tier_label") in (
            stage.dimensions or [])
        assert len(_conversion_warnings(caught, document="rev_by_tier", column="tier_label")) == 1
        resp = await run(storage, {"population": "rev_by_tier", "dimensions": ["rev_by_tier.customers__tier_label"],
                                   "metrics": [{"metric": "sum(rev_by_tier.rev)", "alias": "t"}]})
        assert _rows(resp, "rev_by_tier.customers__tier_label", "t") == [("NORTH", 120.0), ("SOUTH", 90.0)]

    @pytest.mark.parametrize("backend", BACKENDS)
    async def test_a_converted_model_is_persisted_by_a_save(self, tmp_path, shop_ds, backend: str) -> None:
        storage = await _store(tmp_path, shop_ds, backend, _qb("rev_by_tier", _TIER))
        model, _ = await _load(storage, "rev_by_tier")
        again, caught = await _load(storage, "rev_by_tier")
        assert again == model
        assert _conversion_warnings(caught, document="rev_by_tier", column="tier_label") != []
        await storage.save_dataset(model)
        doc = await raw_ossie(storage, "rev_by_tier")
        assert_current(doc)
        [stage] = source_queries(doc["dataset"])
        assert stage["version"] == CURRENT_VERSIONS["SlayerQuery"]
        assert all("columns" not in e for e in stage.get("extensions") or [])
        async with owned_query_engine(storage=storage) as engine:
            by_name = await engine.execute("rev_by_tier")
        key = next(k for k in by_name.columns if k.endswith("tier_label"))
        assert {r[key]: r[next(k for k in by_name.columns if k.endswith("rev"))] for r in by_name.data} == {
            "NORTH": 120.0, "SOUTH": 90.0}

    async def test_a_root_column_keeps_its_name(self, tmp_path, shop_ds) -> None:
        stage = _stage(extensions=[_ext("orders", {"name": "status_label", "sql": "upper(status)", "type": "TEXT"})],
                       dimensions=["status_label"], measures=[_REV])
        storage = await _store(tmp_path, shop_ds, "yaml", _qb("by_status", stage))
        model, _ = await _load(storage, "by_status")
        assert QueryDimension(field="upper(orders.status)", alias="status_label") in (_stage_of(model).dimensions or [])
        resp = await run(storage, {"population": "by_status", "dimensions": ["by_status.status_label"],
                                   "metrics": [{"metric": "sum(by_status.rev)", "alias": "t"}]})
        assert _rows(resp, "by_status.status_label", "t") == [("2024/01/01", 60.0), ("NEW", 70.0), ("OK", 80.0)]


class TestMeasure:
    @pytest.mark.parametrize("backend", BACKENDS)
    async def test_a_measure_keeps_its_generated_name(self, tmp_path, shop_ds, backend: str) -> None:
        stage = _stage(extensions=[_ext("orders", {"name": "double_amount", "sql": "amount * 2", "type": "DOUBLE"})],
                       dimensions=["status"], measures=["sum(double_amount)"])
        storage = await _store(tmp_path, shop_ds, backend, _qb("dbl", stage))
        model, caught = await _load(storage, "dbl")
        loaded = _stage_of(model)
        assert QueryMetric(metric="sum(CAST(orders.amount * 2 AS DOUBLE))", alias="double_amount_sum") in (loaded.metrics or [])
        assert len(_conversion_warnings(caught, document="dbl", column="double_amount")) == 1
        resp = await run(storage, {"population": "dbl", "metrics": [{"metric": "sum(dbl.double_amount_sum)", "alias": "t"}]})
        assert resp.data[0]["t"] == pytest.approx(420.0)

    async def test_a_joined_measure_takes_the_flattened_name(self, tmp_path, shop_ds) -> None:
        stage = _stage(extensions=[_ext("customers", {"name": "cid", "sql": "id * 10", "type": "INT"})],
                       dimensions=["status"], measures=["sum(customers.cid)"])
        storage = await _store(tmp_path, shop_ds, "yaml", _qb("cids", stage))
        model, _ = await _load(storage, "cids")
        assert QueryMetric(metric="sum(CAST(customers.id * 10 AS INT))", alias="customers__cid_sum") in (
            _stage_of(model).metrics or [])
        resp = await run(storage, {"population": "cids", "dimensions": ["cids.status"],
                                   "metrics": [{"metric": "sum(cids.customers__cid_sum)", "alias": "t"}]})
        assert _rows(resp, "cids.status", "t") == [("2024/01/01", 20.0), ("new", 40.0), ("ok", 60.0)]


class TestQualification:
    async def test_a_named_edge_qualifies_the_expression(self, tmp_path, shop_ds) -> None:
        buyer = {"target_model": "customers", "name": "buyer", "join_pairs": [["customer_id", "id"]],
                 "cardinality": "many_to_one"}
        stage = _stage(extensions=[_ext("customers", {"name": "region_label", "sql": "lower(region)"})],
                       dimensions=["buyer.region_label"], measures=[_REV])
        storage = await _store(tmp_path, shop_ds, "yaml", _qb("by_buyer", stage), orders=orders_v10(joins=[buyer]))
        model, _ = await _load(storage, "by_buyer")
        assert QueryDimension(field="lower(orders.buyer.region)", alias="buyer__region_label") in (
            _stage_of(model).dimensions or [])
        resp = await run(storage, {"population": "by_buyer", "dimensions": ["by_buyer.buyer__region_label"],
                                   "metrics": [{"metric": "sum(by_buyer.rev)", "alias": "t"}]})
        assert _rows(resp, "by_buyer.buyer__region_label", "t") == [("north", 120.0), ("south", 90.0)]

    async def test_an_inferred_population_qualifies_the_expression(self, tmp_path, shop_ds) -> None:
        stage = {"version": _QUERY_V, "extensions": [_ext("customers", {"name": "tier_label", "sql": "upper(region)"})],
                 "dimensions": ["status", "customers.tier_label"], "measures": [{"formula": "count(*)", "name": "n"}]}
        storage = await _store(tmp_path, shop_ds, "yaml", _qb("rootless", stage))
        model, _ = await _load(storage, "rootless")
        loaded = _stage_of(model)
        assert QueryDimension(field="upper(customers.region)", alias="customers__tier_label") in (
            loaded.dimensions or [])
        resp = await run(storage, loaded)
        assert _rows(resp, "orders.status", "customers__tier_label", "n") == [
            ("2024/01/01", "SOUTH", 1), ("new", "NORTH", 2), ("ok", "NORTH", 2), ("ok", "SOUTH", 1)]

    async def test_an_alias_qualifies_the_expression(self, tmp_path, shop_ds) -> None:
        alias = {"target_model": "customers", "name": "cust", "join_pairs": [["customer_id", "id"]]}
        stage = _stage(extensions=[{"dataset": "orders", "relationships": [alias]},
                                   _ext("customers", {"name": "region_label", "sql": "lower(region)"})],
                       dimensions=["cust.region_label"], measures=[_REV])
        storage = await _store(tmp_path, shop_ds, "yaml", _qb("by_alias", stage))
        model, _ = await _load(storage, "by_alias")
        assert QueryDimension(field="lower(orders.customers.region)", alias="cust__region_label") in (
            _stage_of(model).dimensions or [])
        resp = await run(storage, {"population": "by_alias", "dimensions": ["by_alias.cust__region_label"],
                                   "metrics": [{"metric": "sum(by_alias.rev)", "alias": "t"}]})
        assert _rows(resp, "by_alias.cust__region_label", "t") == [("north", 120.0), ("south", 90.0)]

    async def test_an_owner_qualified_reference_reads_the_owners_column(self, tmp_path, shop_ds) -> None:
        stage = _stage(extensions=[_ext("customers", {"name": "tier_label", "sql": "upper(customers.region)"})],
                       dimensions=["customers.tier_label"], measures=[_REV])
        storage = await _store(tmp_path, shop_ds, "yaml", _qb("qualified", stage))
        model, _ = await _load(storage, "qualified")
        assert QueryDimension(field="upper(customers.region)", alias="customers__tier_label") in (
            _stage_of(model).dimensions or [])

    @pytest.mark.parametrize("written", ["customers.tier_label", "Customers.TIER_LABEL"])
    async def test_an_unquoted_reference_matches_the_column_in_any_case(self, tmp_path, shop_ds, written: str) -> None:
        stage = _stage(extensions=[_ext("customers", {"name": "Tier_Label", "sql": "upper(region)"})],
                       dimensions=[written], measures=[_REV], filters=[f"{written} = 'NORTH'"])
        storage = await _store(tmp_path, shop_ds, "yaml", _qb("cased", stage))
        model, _ = await _load(storage, "cased")
        loaded = _stage_of(model)
        # A hop keeps its written spelling, which resolves the same.
        assert [d.field.casefold() for d in loaded.dimensions or [] if d.ref is None] == [
            "upper(customers.region)"]
        assert [f.casefold() for f in loaded.filters or []] == ["upper(customers.region) = 'north'"]
        resp = await run(storage, loaded)
        assert [r["rev"] for r in resp.data] == [120.0]

    async def test_a_quoted_hop_in_its_exact_spelling_is_inlined(self, tmp_path, shop_ds) -> None:
        storage = await _quoted_hop_store(tmp_path, shop_ds, written='customers."Regions".lbl')
        model, _ = await _load(storage, "quoted_hop")
        assert [d.field for d in _stage_of(model).dimensions or []] == ["upper(customers.Regions.label)"]

    async def test_a_quoted_hop_in_another_case_does_not_resolve(self, tmp_path, shop_ds) -> None:
        storage = await _quoted_hop_store(tmp_path, shop_ds, written='customers."regions".lbl')
        with pytest.raises(StoredDocumentLoadError, match="does not resolve"):
            await storage.get_dataset("quoted_hop", data_source=DS)

    async def test_an_extension_column_reading_a_quoted_hop_in_its_exact_spelling_is_inlined(
            self, tmp_path, shop_ds) -> None:
        storage = await _quoted_hop_store(tmp_path, shop_ds, written="customers.cl",
                                          columns=({"name": "cl", "sql": 'lower("Regions".lbl)'},))
        model, _ = await _load(storage, "quoted_hop")
        [field] = [d.field for d in _stage_of(model).dimensions or []]
        assert field.replace('"', "") == "lower(upper(customers.Regions.label))"

    async def test_an_extension_column_reading_a_quoted_hop_in_another_case_does_not_resolve(
            self, tmp_path, shop_ds) -> None:
        storage = await _quoted_hop_store(tmp_path, shop_ds, written="customers.cl",
                                          columns=({"name": "cl", "sql": 'lower("regions".lbl)'},))
        with pytest.raises(StoredDocumentLoadError, match="does not resolve"):
            await storage.get_dataset("quoted_hop", data_source=DS)


async def _quoted_hop_store(tmp_path, ds: DatasourceConfig, *, written: str,
                            columns: tuple[dict, ...] = ()) -> StorageBackend:
    extensions = [_ext("Regions", {"name": "lbl", "sql": "upper(label)"})]
    if columns:
        extensions.append(_ext("customers", *columns))
    stage = _stage(extensions=extensions, dimensions=[written], measures=[_REV])
    return await raw_store(backend="yaml", base=str(tmp_path / "store"), datasource=ds, models=[
        orders_v10(), customers_v10(joins=[region_join("Regions")]), regions_v10(name="Regions"),
        _qb("quoted_hop", stage)])


_Q_AMOUNT = "iif(orders.status = 'ok', orders.amount, NULL)"
_SHAPES = _stage(
    extensions=[_ext("orders",
                     {"name": "q_amount", "sql": "amount", "filter": "status = 'ok'"},
                     {"name": "q_double", "sql": "q_amount * 2"},
                     {"name": "status"})],
    dimensions=["order_id"],
    measures=["sum(q_amount)", "sum(q_double)", "count(status)"],
    filters=["q_double > 30", "status = 'ok'"],
    order=[{"column": {"name": "q_amount_sum"}, "direction": "desc", "raw_formula": "sum(q_amount)"}],
)
#: Hand-computed (order_id, q_amount_sum, q_double_sum, status_count), in result order.
_SHAPES_ROWS = [(4, 40.0, 80.0, 1), (3, 30.0, 60.0, 1)]


class TestColumnShapes:
    @pytest.mark.parametrize("backend", BACKENDS)
    async def test_filtered_chained_and_sql_less_columns(self, tmp_path, shop_ds, backend: str) -> None:
        storage = await _store(tmp_path, shop_ds, backend, _qb("shapes", _SHAPES))
        model, caught = await _load(storage, "shapes")
        stage = _stage_of(model)
        _no_extension_columns(stage)
        formulas = {m.alias: m.metric for m in stage.metrics or []}
        assert formulas == {"q_amount_sum": f"sum({_Q_AMOUNT})", "q_double_sum": f"sum({_Q_AMOUNT} * 2)",
                            "status_count": "count(orders.status)"}
        assert f"{_Q_AMOUNT} * 2" in (stage.filters or [])[0]
        assert (stage.filters or [])[1] == "orders.status = 'ok'"
        assert _Q_AMOUNT in ((stage.order or [])[0].raw_expression or "")
        for column in ("q_amount", "q_double", "status"):
            assert len(_conversion_warnings(caught, document="shapes", column=column)) == 1
        resp = await run(storage, stage)
        keys = ("orders.order_id", "q_amount_sum", "q_double_sum", "status_count")
        assert [tuple(r[k] for k in keys) for r in resp.data] == _SHAPES_ROWS

    @pytest.mark.parametrize(("type_", "sql", "expected"), [
        ("INT", "amount", "CAST(orders.amount AS INT)"),
        ("DOUBLE", "amount", "CAST(orders.amount AS DOUBLE)"),
        ("DATE", "ordered_at", "CAST(orders.ordered_at AS DATE)"),
        ("TIMESTAMP", "ordered_at", "CAST(orders.ordered_at AS TIMESTAMP)"),
        ("BOOLEAN", "amount > 25", "CAST(orders.amount > 25 AS BOOLEAN)"),
        ("TEXT", "status", "orders.status"),
        ("UNKNOWN", "status", "orders.status"),
    ])
    async def test_a_declared_type_is_kept_as_a_cast(self, tmp_path, shop_ds, type_: str, sql: str, expected: str) -> None:
        stage = _stage(extensions=[_ext("orders", {"name": "c", "sql": sql, "type": type_})],
                       dimensions=["c"], measures=[_REV])
        storage = await _store(tmp_path, shop_ds, "yaml", _qb("typed", stage))
        model, _ = await _load(storage, "typed")
        assert QueryDimension(field=expected, alias="c") in (_stage_of(model).dimensions or [])

    async def test_a_label_carries_over_where_the_position_holds_one(self, tmp_path, shop_ds) -> None:
        column = {"name": "stamp", "sql": "ordered_at", "type": "TIMESTAMP", "label": "Stamp",
                  "format": {"type": "currency"}}
        stage = _stage(extensions=[_ext("orders", column)], measures=[_REV],
                       time_dimensions=[{"dimension": {"name": "stamp"}, "granularity": "year"}])
        storage = await _store(tmp_path, shop_ds, "yaml", _qb("labelled", stage))
        model, _ = await _load(storage, "labelled")
        [td] = _stage_of(model).time_dimensions or []
        assert td.label == "Stamp"


_STAMP = {"name": "stamp", "sql": "ordered_at", "type": "TIMESTAMP"}
_BUCKET = {"name": "bucket", "sql": "iif(amount > 25, 'big', 'small')", "type": "TEXT"}


class TestEveryPosition:
    async def test_time_dimension_and_main_time_dimension(self, tmp_path, shop_ds) -> None:
        stage = _stage(extensions=[_ext("orders", _STAMP)], measures=[_REV], main_time_dimension="stamp",
                       time_dimensions=[{"dimension": {"name": "stamp"}, "granularity": "year"}])
        storage = await _store(tmp_path, shop_ds, "yaml", _qb("by_year", stage))
        model, _ = await _load(storage, "by_year")
        loaded = _stage_of(model)
        _no_extension_columns(loaded)
        assert "CAST(orders.ordered_at AS TIMESTAMP)" in str(loaded.main_time_dimension)
        assert "CAST(orders.ordered_at AS TIMESTAMP)" in str((loaded.time_dimensions or [])[0].field)
        resp = await run(storage, loaded)
        assert sorted(float(r["rev"]) for r in resp.data) == [10.0, 50.0, 150.0]

    async def test_partition_and_ranking_keys_and_extension_measures(self, tmp_path, shop_ds) -> None:
        stage = _stage(
            extensions=[_ext("orders", _STAMP, _BUCKET,
                             metrics=[{"name": "big_total", "expression": "sum(iif(bucket = 'big', amount, 0))"}])],
            dimensions=["status", "bucket"],
            measures=[{"formula": "sum(amount, partition_by=bucket)", "name": "per_bucket"},
                      {"formula": "last(amount, stamp)", "name": "latest"}, "big_total"],
        )
        storage = await _store(tmp_path, shop_ds, "yaml", _qb("keys", stage))
        model, _ = await _load(storage, "keys")
        loaded = _stage_of(model)
        _no_extension_columns(loaded)
        formulas = {m.alias: m.metric for m in loaded.metrics or []}
        assert "iif(orders.amount > 25, 'big', 'small')" in formulas["per_bucket"]
        assert "CAST(orders.ordered_at AS TIMESTAMP)" in formulas["latest"]
        [big_total] = [m.text for e in loaded.extensions or [] for m in e.metrics or [] if m.name == "big_total"]
        assert "iif(amount > 25, 'big', 'small')" in big_total
        resp = await run(storage, loaded)
        keys = ("orders.status", "bucket", "per_bucket", "latest", "orders.big_total")
        assert _rows(resp, *keys) == [
            ("2024/01/01", "big", 180.0, 60.0, 60.0), ("new", "big", 180.0, 50.0, 50.0),
            ("new", "small", 30.0, 20.0, 0.0), ("ok", "big", 180.0, 40.0, 70.0), ("ok", "small", 30.0, 10.0, 0.0),
        ]


# --------------------------------------------------------------------------- #
# Unconvertible documents.
# --------------------------------------------------------------------------- #
_UNCONVERTIBLE = {
    "inline-source": _stage(source_model={"name": "x", "sql_table": "orders", "data_source": DS,
                                          "fields": [{"name": "amount", "datatype": "Float"}]}, measures=[_REV]),
    "not-mode-b": _stage(extensions=[_ext("orders", {"name": "yr", "sql": "strftime('%Y', ordered_at)"})],
                         dimensions=["yr"], measures=[_REV]),
    "array": _stage(extensions=[_ext("orders", {"name": "arr", "sql": "amount", "type": "ARRAY"})],
                    dimensions=["status"], measures=[_REV]),
    "hidden-sql-less": _stage(extensions=[_ext("orders", {"name": "nope"})], dimensions=["nope"], measures=[_REV]),
    "filtered-sql-less": _stage(extensions=[_ext("orders", {"name": "status", "filter": "amount > 25"})],
                                dimensions=["status"], measures=[_REV]),
    "shadowing": _stage(extensions=[_ext("orders", {"name": "status", "sql": "upper(status)"})],
                        dimensions=["status"], measures=[_REV]),
    "cycle": _stage(extensions=[_ext("orders", {"name": "a", "sql": "b + 1"}, {"name": "b", "sql": "a + 1"})],
                    dimensions=["a"], measures=[_REV]),
    "join-key-source": _stage(
        extensions=[_ext("orders", {"name": "cid", "sql": "customer_id"},
                         relationships=[{"to": "customers", "name": "c2", "from_columns": ["cid"], "to_columns": ["id"]}])],
        dimensions=["c2.region"], measures=[_REV]),
    "join-key-target": _stage(
        extensions=[{"dataset": "orders",
                     "relationships": [{"to": "customers", "name": "c3", "from_columns": ["customer_id"], "to_columns": ["kid"]}]},
                    _ext("customers", {"name": "kid", "sql": "id"})],
        dimensions=["c3.region"], measures=[_REV]),
    "unattributable": _stage(extensions=[_ext("ghosts", {"name": "g", "sql": "id"})], measures=[_REV]),
}


class TestUnconvertible:
    @pytest.mark.parametrize("backend", BACKENDS)
    @pytest.mark.parametrize("case", sorted(_UNCONVERTIBLE))
    async def test_fails_to_load_untouched_and_others_load(self, tmp_path, shop_ds, backend: str, case: str) -> None:
        good = _qb("good", _TIER)
        storage = await _store(tmp_path, shop_ds, backend, good, _qb("bad", _UNCONVERTIBLE[case]))
        base = str(tmp_path / "store")
        before = stored_bytes(backend=backend, base=base, name="bad")
        with pytest.raises(StoredDocumentLoadError) as exc:
            await storage.get_dataset("bad", data_source=DS)
        assert f"{DS}.bad" in str(exc.value)
        assert stored_bytes(backend=backend, base=base, name="bad") == before
        loaded, failed = await storage.load_datasets(data_source=DS)
        assert {m.name for m in loaded} == {"orders", "customers", "good"}
        assert [e.name for e in failed] == ["bad"]

    async def test_an_extension_of_a_name_several_models_match_fails_to_load(self, tmp_path, shop_ds) -> None:
        stage = _stage(extensions=[_ext("Customers", {"name": "tier_label", "sql": "upper(region)"})],
                       dimensions=["customers.tier_label"], measures=[_REV])
        storage = await _store(tmp_path, shop_ds, "yaml", {**customers_v10(), "name": "CUSTOMERS"}, _qb("bad", stage))
        with pytest.raises(StoredDocumentLoadError):
            await storage.get_dataset("bad", data_source=DS)


# --------------------------------------------------------------------------- #
# Memories.
# --------------------------------------------------------------------------- #
def _memory_bytes(*, backend: str, base: str, storage: StorageBackend, memory_id: str) -> str:
    if backend == "yaml":
        with open(storage._memory_md_path(memory_id), encoding="utf-8") as f:  # type: ignore[attr-defined]  # NOSONAR(S7493) — test read
            return f.read()
    with transaction(os.path.join(base, "store.db")) as conn:
        return conn.execute("SELECT data FROM memories WHERE id = ?", (memory_id,)).fetchone()[0]


class TestMemories:
    @pytest.mark.parametrize("backend", BACKENDS)
    async def test_a_memory_converts_on_every_load_without_write_back(self, tmp_path, shop_ds, backend: str) -> None:
        memory = memory_v2(memory_id="m_tier", query=_TIER, version=_MEMORY_V)
        storage = await _store(tmp_path, shop_ds, backend, memories=(memory,))
        base = str(tmp_path / "store")
        before = _memory_bytes(backend=backend, base=base, storage=storage, memory_id="m_tier")
        for _ in range(2):
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                loaded = await storage.get_memory("m_tier")
            assert loaded.query is not None
            _no_extension_columns(loaded.query)
            assert QueryDimension(field="upper(customers.region)", alias="customers__tier_label") in (
                loaded.query.dimensions or [])
            assert len(_conversion_warnings(list(caught), document="m_tier", column="tier_label")) == 1
        assert _memory_bytes(backend=backend, base=base, storage=storage, memory_id="m_tier") == before
        query = (await storage.get_memory("m_tier")).query
        assert query is not None
        resp = await run(storage, query)
        assert _rows(resp, "customers__tier_label", "rev") == [("NORTH", 120.0), ("SOUTH", 90.0)]

    async def test_an_unconvertible_memory_fails_to_load(self, tmp_path, shop_ds) -> None:
        memory = memory_v2(memory_id="m_bad", query=_UNCONVERTIBLE["not-mode-b"], version=_MEMORY_V)
        storage = await _store(tmp_path, shop_ds, "yaml", memories=(memory,))
        with pytest.raises(StoredDocumentLoadError) as exc:
            await storage.get_memory("m_bad")
        assert "m_bad" in str(exc.value)

    @pytest.mark.parametrize("backend", BACKENDS)
    @pytest.mark.parametrize(("priority", "converts"), [
        ([DS], True), ([DS, _OTHER_DS], True), ([_OTHER_DS, DS], False), ([], False),
    ])
    async def test_a_memory_converts_in_the_datasource_priority_resolves(
        self, tmp_path, shop_ds, backend: str, priority: list[str], converts: bool,
    ) -> None:
        storage = await self._two_datasources(tmp_path, shop_ds, backend=backend, clash=True)
        await storage.set_datasource_priority(priority)
        if not converts:
            with pytest.raises(StoredDocumentLoadError):
                await storage.get_memory("m_tier")
            return
        loaded = await storage.get_memory("m_tier")
        assert loaded.query is not None
        assert QueryDimension(field="upper(customers.region)", alias="customers__tier_label") in (
            loaded.query.dimensions or [])

    @pytest.mark.parametrize("backend", BACKENDS)
    async def test_a_memory_whose_datasources_agree_converts_without_priority(
        self, tmp_path, shop_ds, backend: str,
    ) -> None:
        storage = await self._two_datasources(tmp_path, shop_ds, backend=backend, clash=False)
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            loaded = await storage.get_memory("m_tier")
        assert loaded.query is not None
        assert QueryDimension(field="upper(customers.region)", alias="customers__tier_label") in (
            loaded.query.dimensions or [])
        assert len(_conversion_warnings(list(caught), document="m_tier", column="tier_label")) == 1

    @staticmethod
    async def _two_datasources(tmp_path, shop_ds: DatasourceConfig, *, backend: str, clash: bool) -> StorageBackend:
        """``m_tier`` over ``shop`` and a copy datasource sorting first; ``clash`` makes ``tier_label`` a field there."""
        storage = await _store(tmp_path, shop_ds, backend,
                               memories=(memory_v2(memory_id="m_tier", query=_TIER, version=_MEMORY_V),))
        await storage.save_datasource(shop_ds.model_copy(update={"name": _OTHER_DS}))
        orders = await storage.get_dataset("orders", data_source=DS)
        customers = await storage.get_dataset("customers", data_source=DS)
        assert orders is not None
        assert customers is not None
        extra = [DatasetField(name="tier_label", expression="region", datatype=DataType.STRING)] if clash else []
        await storage.save_dataset(orders.model_copy(update={"data_source": _OTHER_DS}))
        await storage.save_dataset(customers.model_copy(update={
            "data_source": _OTHER_DS, "fields": [*customers.fields, *extra]}))
        return storage


class TestFreshInputIsNeverConverted:
    def test_a_versioned_payload_outside_storage_is_refused(self) -> None:
        with pytest.raises(ValueError, match="fields"):
            SlayerQuery.model_validate(_TIER)

    def test_a_versioned_model_document_outside_storage_is_refused(self) -> None:
        document = yaml.safe_load(yaml.safe_dump(_qb("rev_by_tier", _TIER)))
        with pytest.raises(ValueError, match="columns"):
            SlayerDataset.model_validate(document)
