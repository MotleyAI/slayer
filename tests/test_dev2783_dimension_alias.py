"""A dimension's alias names its column whatever it spells.

Spec: ``queries/computed-dimensions`` › A named computed dimension keys by its name. Values from the
``tests/_dev1739_fixtures.py`` dataset: order ids 1..7; amount by ``customers.region_id`` 1/2 = 160/50.
"""

from __future__ import annotations

from typing import Any

import pytest

from slayer.core.errors import DimensionTypeError, UnknownReferenceError
from slayer.core.models import SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.cardinality.unrelated import first_hop_names
from slayer.engine.population.inference import _dimension_refs
from slayer.engine.population.stage_reading import stage_names
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.live_schema.schema_drift import _stage_refs
from tests._deprecated_input_helpers import deprecated_in
from tests._dev1739_fixtures import dev1739_datasets, make_exec_engine
from tests._dev2243_fixtures import dataset, document_text, field
from tests._dev2696_fixtures import names_engine, quoted

REVENUE = {"metric": "sum(orders.amount)", "alias": "revenue"}
SPEND = {"metric": "sum(customers.spend)", "alias": "sp"}
ORDERS_ID = {"field": "orders.id", "alias": "orders_id"}
ORDER_IDS = [1, 2, 3, 4, 5, 6, 7]
BY_REGION = [(1, 160.0), (2, 50.0)]
MODES = [None, "broadcast", "associate", "error"]


@pytest.fixture(params=["sqlite", "duckdb"])
async def exec_engine(request):
    async for engine in make_exec_engine(request):
        yield engine


def _rows(resp: Any, *keys: str) -> list[tuple]:
    return sorted(tuple(float(r[k]) if isinstance(r[k], float) else r[k] for k in keys) for r in resp.data)


def _orders(*dimensions: Any, **body: Any) -> dict[str, Any]:
    return {"population": "orders", "dimensions": list(dimensions), **body}


class TestADatasetPrefixedAliasNamesItsColumn:
    @pytest.mark.parametrize(("entry", "column", "distinct"), [
        (ORDERS_ID, "orders_id", ORDER_IDS),
        ({"field": "orders.amount", "alias": "orders_amount"}, "orders_amount", [10, 20, 25, 30, 40, 60]),
    ], ids=["orders_id", "orders_amount"])
    @pytest.mark.parametrize("grouped", [True, False], ids=["grouped", "raw_rows"])
    async def test_result_column(self, exec_engine: SlayerQueryEngine, entry: dict, column: str, distinct: list,
                                 grouped: bool) -> None:
        body = {} if grouped else {"distinct_dimension_values": False}
        resp = await exec_engine.execute(_orders(entry, **body))
        assert resp.columns == [column]
        if grouped:
            assert sorted(r[column] for r in resp.data) == distinct
        else:
            assert len(resp.data) == 7

    async def test_root_relative_leaf_alias(self, exec_engine: SlayerQueryEngine) -> None:
        resp = await exec_engine.execute(_orders({"field": "id", "alias": "id"}))
        assert resp.columns == ["id"]
        assert sorted(r["id"] for r in resp.data) == ORDER_IDS


class TestADatasetPrefixedAliasCrossesAStage:
    @staticmethod
    def _stages(outer: str) -> list[SlayerQuery | dict]:
        return [{"name": "s", **_orders(ORDERS_ID, distinct_dimension_values=False)},
                {"population": "s", "dimensions": [outer]}]

    async def test_read_by_its_alias(self, exec_engine: SlayerQueryEngine) -> None:
        resp = await exec_engine.execute(self._stages("s.orders_id"))
        assert sorted(r["s.orders_id"] for r in resp.data) == ORDER_IDS

    async def test_the_field_name_is_no_column(self, exec_engine: SlayerQueryEngine) -> None:
        stages = self._stages("s.id")
        with pytest.raises(UnknownReferenceError, match="orders_id"):
            await exec_engine.execute(stages)


CRI = {"field": "customers.region_id", "alias": "customers_region_id"}


class TestAJoinedRoutesOwnNameAsAlias:
    async def test_single_query(self, exec_engine: SlayerQueryEngine) -> None:
        resp = await exec_engine.execute(_orders(CRI, metrics=[REVENUE]))
        assert resp.columns == ["customers_region_id", "revenue"]
        assert _rows(resp, "customers_region_id", "revenue") == BY_REGION

    async def test_across_a_stage(self, exec_engine: SlayerQueryEngine) -> None:
        resp = await exec_engine.execute([
            {"name": "cr", **_orders(CRI, metrics=[REVENUE])},
            {"population": "cr", "dimensions": ["cr.customers_region_id"],
             "metrics": [{"metric": "sum(cr.revenue)", "alias": "revenue"}]},
        ])
        assert _rows(resp, "cr.customers_region_id", "revenue") == BY_REGION


class TestTheListedColumnsEqualTheCompiledOnes:
    STAGE = _orders(ORDERS_ID)

    def test_static_names(self) -> None:
        datasets = {d.name: d for d in dev1739_datasets()}
        names = stage_names(SlayerQuery.model_validate(self.STAGE), among=[], datasets=datasets, data_source="test")
        assert list(names.outputs) == ["orders_id"]

    async def test_compiled_names(self, exec_engine: SlayerQueryEngine) -> None:
        expanded = await exec_engine.expand_query_backed_dataset(SlayerDataset(
            name="qb", data_source="test", source_queries=[SlayerQuery.model_validate(self.STAGE)]))
        assert [f.name for f in expanded.fields] == ["orders_id"]

    async def test_a_query_over_the_saved_dataset_reads_it(self, exec_engine: SlayerQueryEngine) -> None:
        await exec_engine.save_dataset(SlayerDataset.model_validate(
            {"name": "qb", "data_source": "test", "source_queries": [self.STAGE]}))
        resp = await exec_engine.execute({"population": "qb", "dimensions": ["qb.orders_id"]})
        assert sorted(r["qb.orders_id"] for r in resp.data) == ORDER_IDS


def _joined(alias: str) -> dict[str, Any]:
    """Population inferred; ``sum(customers.spend)`` by ``orders.status`` differs per mode."""
    return {"dimensions": [{"field": "customers.region_id", "alias": alias}, "orders.status"],
            "metrics": [SPEND, REVENUE]}


def _root_relative(alias: str) -> dict[str, Any]:
    return _orders({"field": "customer_id", "alias": alias}, "orders.status", metrics=[SPEND, REVENUE])


async def _outcome(engine: SlayerQueryEngine, body: dict[str, Any], *, alias: str) -> tuple:
    """The run's population, columns and rows with ``alias`` read as ``x``; or its error's kind."""
    try:
        resp = await engine.execute(body)
    except Exception as exc:  # noqa: BLE001 — the outcome compared is the error itself
        return ("error", type(exc).__name__, getattr(exc, "code", None))
    columns = ["x" if c == alias else c for c in resp.columns]
    return ("ok", resp.population, columns, _rows(resp, *resp.columns))


class TestSuchAnAliasBehavesAsAnyOther:
    CASES = [(_joined, "customers_region_id"), (_root_relative, "customer_id")]
    IDS = ["joined", "root_relative"]

    @pytest.mark.parametrize(("build", "alias"), CASES, ids=IDS)
    @pytest.mark.parametrize("mode", MODES, ids=[str(m) for m in MODES])
    async def test_population_rows_and_errors(self, exec_engine: SlayerQueryEngine, build, alias: str,
                                              mode: str | None) -> None:
        extra = {} if mode is None else {"to_many_handling": mode}
        ours = await _outcome(exec_engine, {**build(alias), **extra}, alias=alias)
        other = await _outcome(exec_engine, {**build("x"), **extra}, alias="x")
        assert ours == other

    @pytest.mark.parametrize(("build", "alias"), CASES, ids=IDS)
    def test_population_inference_reads_the_entry_alike(self, build, alias: str) -> None:
        assert _dimension_refs(SlayerQuery.model_validate(build(alias))) == _dimension_refs(
            SlayerQuery.model_validate(build("x")))

    @pytest.mark.parametrize(("build", "alias"), CASES, ids=IDS)
    def test_the_unrelated_dataset_check_reads_the_entry_alike(self, build, alias: str) -> None:
        assert first_hop_names(SlayerQuery.model_validate(build(alias))) == first_hop_names(
            SlayerQuery.model_validate(build("x")))

    @pytest.mark.parametrize(("build", "alias"), CASES, ids=IDS)
    def test_schema_drift_reads_the_entry_alike(self, build, alias: str) -> None:
        assert _stage_refs(SlayerQuery.model_validate(build(alias))) == _stage_refs(
            SlayerQuery.model_validate(build("x")))


async def _refined(engine: SlayerQueryEngine, *, saved_alias: str, entry: Any) -> tuple:
    """The refined run's columns, ``saved_alias`` read as ``A``, and its rows; or its error's kind."""
    name = f"saved_{saved_alias}"
    if await engine.storage.get_dataset(name) is None:
        await engine.create_dataset_from_query(
            query=_orders({"field": "orders.id", "alias": saved_alias}, metrics=[REVENUE]), name=name)
    try:
        resp = await engine.execute(name, refine={"dimensions": [entry]})
    except Exception as exc:  # noqa: BLE001 — the outcome compared is the error itself
        return ("error", type(exc).__name__, getattr(exc, "code", None))
    columns = [c.replace(saved_alias, "A") for c in resp.columns]
    return ("ok", columns, _rows(resp, *resp.columns))


class TestRefiningASavedQueryThatHoldsSuchAnAlias:
    @pytest.mark.parametrize("entry", [
        lambda a: {"field": "orders.id", "alias": a},
        lambda _a: {"field": "orders.id", "alias": "oid"},
        lambda _a: "orders.id",
    ], ids=["same_entry", "other_alias", "unaliased"])
    async def test_merges_as_an_aliased_reference(self, exec_engine: SlayerQueryEngine, entry) -> None:
        ours = await _refined(exec_engine, saved_alias="orders_id", entry=entry("orders_id"))
        other = await _refined(exec_engine, saved_alias="pk", entry=entry("pk"))
        assert ours == other


class TestTheDeprecatedSpellingKeepsItsMeaning:
    @pytest.mark.parametrize(("name", "column"), [("orders_id", "orders.id"), ("oid", "oid")])
    async def test_keyed(self, exec_engine: SlayerQueryEngine, name: str, column: str) -> None:
        resp = await exec_engine.execute(_orders({"expression": "orders.id", "name": name}))
        assert resp.columns == [column]
        olds = [w["old"] if isinstance(w, dict) else w.old for w in deprecated_in(resp.warnings)]
        assert any("expression" in old for old in olds), olds


class TestAnAliasedOpaqueFieldIsNotGrouped:
    @pytest.mark.parametrize("entry", ["t.p", {"field": "t.p", "alias": "t_p"}, {"field": "t.p", "alias": "pk"}],
                             ids=["unaliased", "own_name", "other_alias"])
    async def test_refused(self, entry: Any) -> None:
        blobs = document_text(name="blobs", datasets=[dataset("t", source="my_orders", primary_key=["order_id"], fields=[
            field("order_id"), field("p", quoted("x.y"), datatype="Opaque")])])
        async with names_engine(documents=(blobs,)) as eng:
            with pytest.raises(DimensionTypeError):
                await eng.execute({"population": "t", "dimensions": [entry], "metrics": ["count(t.*)"]})


async def test_slayer_sql_aliases_are_unchanged(exec_engine: SlayerQueryEngine) -> None:
    resp = await exec_engine.execute_slayer_sql("SELECT orders.id AS orders_id FROM orders GROUP BY 1")
    assert resp.columns == ["orders_id"]
    assert sorted(r["orders_id"] for r in resp.data) == ORDER_IDS
