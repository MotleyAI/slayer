"""Each saved metric binds its ``{var}`` on its own wherever its dataset is read (SQLite + DuckDB).

Dataset: ``tests/_dev1739_fixtures.py``. orders (id, customer, amount, status): 1 c1 10 ok, 2 c1 20 ok, 3 c2 40 ok,
4 c2 30 ok, 5 c3 25 ok, 6 c3 25 hold, 7 c1 60 ok. ``big_orders`` (``amount >= {floor}``, default 25) is 5 in all,
c1 1, c2 2, c3 2; at ``floor`` 40 it is 2, at 30 c1 1, c2 2, c3 0; at 100 it is 0. ``tagged`` (``status = '{st}'``,
no default) is 6 at ``ok``.
"""

from __future__ import annotations

from typing import Any, Dict, List, Sequence

import pytest

from slayer.core.enums import DataType
from slayer.core.errors import UnresolvedPlaceholderError, VariableError
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import DatasetField, DatasetMetric, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev1739_fixtures import customers_dataset, orders_dataset

BIG = DatasetMetric(name="big_orders", expression="count(*) FILTER (WHERE amount >= {floor})")
TAGGED = DatasetMetric(name="tagged", expression="count(*) FILTER (WHERE status = '{st}')")
TAGGED_SHARE = DatasetMetric(name="tagged_share", expression="tagged / count(*)")
CUT = DatasetMetric(name="cut_orders", expression="count(*) FILTER (WHERE amount >= {cut})")
EXT_TAGGED = {"name": "ext_tagged", "expression": "count(*) FILTER (WHERE status = '{st}')"}
MISSING_ST = "Undefined variable 'st'"


def _orders(*metrics: DatasetMetric, fields: Sequence[DatasetField] = ()) -> SlayerDataset:
    base = orders_dataset()
    return base.model_copy(update={
        "metrics": [BIG, TAGGED, *metrics], "fields": [*base.fields, *fields], "query_variables": {"floor": 25},
    })


@pytest.fixture
async def engine(exec_engine: SlayerQueryEngine) -> SlayerQueryEngine:
    await exec_engine.save_dataset(_orders(TAGGED_SHARE, CUT))
    return exec_engine


async def run(engine: SlayerQueryEngine, **query: Any):
    return await engine.execute(SlayerQuery.model_validate(query))


def only_value(resp) -> Any:
    assert resp.row_count == 1, resp.data
    (value,) = resp.data[0].values()
    return value


async def refused(engine: SlayerQueryEngine, query: Any, match: str = MISSING_ST, **kw: Any) -> None:
    with pytest.raises(VariableError, match=match):
        await engine.execute(query, **kw)


class TestReadThroughARelationship:
    @pytest.mark.parametrize(("variables", "expected"), [({}, 5), ({"floor": 40}, 2), ({"floor": 100}, 0)])
    async def test_reverse_takes_the_value_and_the_default(self, engine, variables: dict, expected: int) -> None:
        reverse = await run(engine, population="customers", metrics=["customers.orders.big_orders"], variables=variables)
        at_home = await run(engine, population="orders", metrics=["orders.big_orders"], variables=variables)
        assert only_value(reverse) == only_value(at_home) == expected

    @pytest.mark.parametrize(("variables", "expected"), [({}, 0), ({"s": 100}, 2)])
    async def test_forward(self, engine, variables: dict, expected: int) -> None:
        await engine.save_dataset(customers_dataset().model_copy(update={
            "metrics": [DatasetMetric(name="rich", expression="count(*) FILTER (WHERE spend >= {s})"),
                        DatasetMetric(name="by_tier", expression="count(*) FILTER (WHERE tier = '{t}')")],
            "query_variables": {"s": 1000},
        }))
        resp = await run(engine, population="orders", metrics=["orders.customers.rich"], variables=variables)
        assert only_value(resp) == expected

    @pytest.mark.parametrize(("variables", "expected"), [({}, [2, 3, 1]), ({"floor": 30}, [2, 1])])
    async def test_in_a_filter_and_an_order(self, engine, variables: dict, expected: list) -> None:
        resp = await run(
            engine, population="customers", dimensions=["customers.id"],
            filters=["customers.orders.big_orders > 0"],
            order=[{"field": "customers.orders.big_orders", "direction": "desc"},
                   {"field": "customers.id", "direction": "asc"}],
            variables=variables,
        )
        assert [r["customers.id"] for r in resp.data] == expected

    async def test_a_fields_missing_variable_never_blocks_a_metric(self, exec_engine) -> None:
        scaled = DatasetField(name="scaled", datatype=DataType.FLOAT, expression=ExpressionObject(nonportable_dialects=[
            DialectEntry(dialect=d, expression="amount * {k}") for d in ("DUCKDB", "SQLITE")]))
        await exec_engine.save_dataset(_orders(fields=[scaled]))
        for floor, expected in ((100, 0), (40, 2)):
            resp = await run(exec_engine, population="customers", metrics=["customers.orders.big_orders"],
                             variables={"floor": floor})
            assert only_value(resp) == expected


class TestAnUnreadMetric:
    @pytest.mark.parametrize("variables", [{}, {"floor": 40}])
    @pytest.mark.parametrize(("population", "metric"), [("orders", "count(orders.*)"),
                                                        ("customers", "count(customers.orders.*)")])
    async def test_never_refuses_the_query(self, engine, variables: dict, population: str, metric: str) -> None:
        resp = await run(engine, population=population, metrics=[metric], variables=variables)
        assert only_value(resp) == 7


class TestAReadMetricWithAMissingValue:
    @pytest.mark.parametrize("variables", [{}, {"floor": 40}])
    @pytest.mark.parametrize(("population", "metric", "name"), [
        ("orders", "orders.tagged", "st"),
        ("customers", "customers.orders.tagged", "st"),
        ("customers", "customers.orders.cut_orders", "cut"),
    ])
    async def test_is_refused(self, engine, variables: dict, population: str, metric: str, name: str) -> None:
        query = SlayerQuery.model_validate({"population": population, "metrics": [metric], "variables": variables})
        await refused(engine, query, match=f"Undefined variable '{name}'")

    async def test_is_refused_in_a_filter(self, engine) -> None:
        query = SlayerQuery.model_validate({"population": "customers", "dimensions": ["customers.id"],
                                            "filters": ["customers.orders.tagged > 0"]})
        await refused(engine, query)

    async def test_given_the_value_it_counts(self, engine) -> None:
        resp = await run(engine, population="customers", metrics=["customers.orders.tagged"], variables={"st": "ok"})
        assert only_value(resp) == 6


class TestAMetricReadThroughAnotherMetric:
    async def test_refused_without_the_value(self, engine) -> None:
        await refused(engine, SlayerQuery.model_validate({
            "population": "customers", "metrics": ["customers.orders.tagged_share"]}))

    async def test_given_the_value(self, engine) -> None:
        through = await run(engine, population="customers", metrics=["customers.orders.tagged_share"],
                            variables={"st": "ok"})
        at_home = await run(engine, population="orders", metrics=["orders.tagged_share"], variables={"st": "ok"})
        assert only_value(through) == only_value(at_home)
        assert float(only_value(through)) == pytest.approx(6 / 7)


class TestAQueryBackedDatasetsOwnMetric:
    @pytest.mark.parametrize(("variables", "expected"), [({}, 420.0), ({"k": 3}, 630.0)])
    async def test_binds(self, exec_engine, variables: dict, expected: float) -> None:
        await exec_engine.save_dataset(SlayerDataset.model_validate({
            "name": "qb", "data_source": "test",
            "source_queries": [{"population": "orders", "dimensions": ["orders.region"],
                                "metrics": [{"metric": "sum(orders.amount)", "alias": "amt"}]}],
            "metrics": [{"name": "scaled", "expression": "sum(amt) * {k}"}],
            "query_variables": {"k": 2},
        }))
        resp = await run(exec_engine, population="qb", metrics=["qb.scaled"], variables=variables)
        assert float(only_value(resp)) == pytest.approx(expected)


def _spliced(*, metric: str) -> List[SlayerDataset]:
    """``q`` reads ``orders`` by region through ``metric``; ``a`` and ``b`` read ``q`` under ``st`` ok and hold."""
    q = SlayerDataset.model_validate({"name": "q", "data_source": "test", "source_queries": [
        {"population": "orders", "dimensions": ["orders.region"], "metrics": [{"metric": metric, "alias": "v"}]}]})
    readers = [SlayerDataset.model_validate({
        "name": n, "data_source": "test", "query_variables": {"st": st},
        "source_queries": [{"population": "q", "dimensions": ["q.region", "q.v"]}]}) for n, st in (("a", "ok"), ("b", "hold"))]
    return [q, *readers]


_TWO_CONTEXTS: List[Dict[str, Any]] = [
    {"name": "x", "population": "a", "dimensions": ["a.region", "a.v"]},
    {"population": "b", "dimensions": ["b.region", "b.v"]},
]


async def _saved_while_st_defaulted(engine: SlayerQueryEngine, datasets: List[SlayerDataset]) -> None:
    """Save ``datasets`` while ``orders`` defaults ``st``, then drop that default, as a plain save allows."""
    await engine.save_dataset(_orders().model_copy(update={"query_variables": {"floor": 25, "st": "ok"}}))
    for dataset in datasets:
        await engine.save_dataset(dataset)
    await engine.save_dataset(_orders())


class TestASplice:
    @staticmethod
    async def _saved(engine: SlayerQueryEngine, *, metric: str) -> None:
        await _saved_while_st_defaulted(engine, _spliced(metric=metric))

    async def test_a_metric_it_does_not_read_never_makes_it_conflict(self, exec_engine) -> None:
        await self._saved(exec_engine, metric="sum(orders.amount)")
        resp = await exec_engine.execute(_TWO_CONTEXTS)
        assert {r["b.region"]: r["b.v"] for r in resp.data} == {"North": 100.0, "South": 50.0, None: 60.0}

    async def test_a_metric_it_reads_still_conflicts(self, exec_engine) -> None:
        await self._saved(exec_engine, metric="orders.tagged")
        with pytest.raises(ValueError, match="conflicting values"):
            await exec_engine.execute(_TWO_CONTEXTS)


class TestTheDeferredFailureSurvivesEveryCopy:
    """A read is refused with the undefined-variable error, never the unresolved-placeholder one; an unread
    metric on the same path runs."""

    @staticmethod
    def _stage(*, metric: str, population: str = "customers", **extra: Any) -> List[Dict[str, Any]]:
        return [{"name": "s", "population": population, "dimensions": [f"{population}.id"],
                 "metrics": [{"metric": metric, "alias": "v"}], **extra},
                {"population": "s", "dimensions": ["s.id", "s.v"]}]

    @pytest.mark.parametrize(("population", "home"), [("orders", "orders"), ("customers", "customers.orders")])
    async def test_a_named_stage(self, engine, population: str, home: str) -> None:
        await refused(engine, self._stage(metric=f"{home}.tagged", population=population), variables={"floor": 40})
        resp = await engine.execute(self._stage(metric=f"{home}.big_orders", population=population),
                                    variables={"floor": 40})
        assert resp.row_count > 0

    async def test_a_stage_that_rebinds_the_dataset(self, engine) -> None:
        await refused(engine, self._stage(metric="customers.orders.tagged", variables={"floor": 40}))
        resp = await engine.execute(self._stage(metric="customers.orders.big_orders", variables={"floor": 30}))
        assert {r["s.id"]: r["s.v"] for r in resp.data} == {1: 1, 2: 2, 3: 0}

    @pytest.mark.parametrize("stage_variables", [{"floor": 30}, {"floor": 30, "k": 1}])
    async def test_a_stage_rebinds_a_dataset_whose_mode_a_value_the_statement_omits(
        self, exec_engine, stage_variables: dict,
    ) -> None:
        scaled = DatasetField(name="scaled", datatype=DataType.FLOAT, expression=ExpressionObject(nonportable_dialects=[
            DialectEntry(dialect=d, expression="amount * {k}") for d in ("DUCKDB", "SQLITE")]))
        await exec_engine.save_dataset(_orders(fields=[scaled]))
        resp = await exec_engine.execute(self._stage(metric="customers.orders.big_orders", variables=stage_variables))
        assert {r["s.id"]: r["s.v"] for r in resp.data} == {1: 1, 2: 2, 3: 0}

    async def test_a_spliced_stage(self, engine) -> None:
        await _saved_while_st_defaulted(engine, [SlayerDataset.model_validate({
            "name": name, "data_source": "test", "source_queries": [
                {"population": "customers", "dimensions": ["customers.id"],
                 "metrics": [{"metric": metric, "alias": "v"}], "variables": {"floor": 30}}]})
            for name, metric in (("qt", "customers.orders.tagged"), ("qbig", "customers.orders.big_orders"))])
        await refused(engine, SlayerQuery.model_validate({"population": "qt", "dimensions": ["qt.id", "qt.v"]}))
        given = await run(engine, population="qt", dimensions=["qt.id", "qt.v"], variables={"st": "ok"})
        assert {r["qt.id"]: r["qt.v"] for r in given.data} == {1: 3, 2: 2, 3: 1}
        resp = await run(engine, population="qbig", dimensions=["qbig.id", "qbig.v"])
        assert {r["qbig.id"]: r["qbig.v"] for r in resp.data} == {1: 1, 2: 2, 3: 0}

    @pytest.mark.parametrize(("population", "home"), [("orders", "orders"), ("customers", "customers.orders")])
    async def test_a_query_extensions_metric(self, engine, population: str, home: str) -> None:
        extensions = [{"dataset": "orders", "metrics": [EXT_TAGGED]}]
        await refused(engine, SlayerQuery.model_validate({
            "population": population, "extensions": extensions, "metrics": [f"{home}.ext_tagged"]}))
        unread = await run(engine, population=population, extensions=extensions, metrics=[f"count({home}.*)"])
        assert only_value(unread) == 7
        given = await run(engine, population=population, extensions=extensions, metrics=[f"{home}.ext_tagged"],
                          variables={"st": "ok"})
        assert only_value(given) == 6

    async def test_never_the_unresolved_placeholder_error(self, engine) -> None:
        with pytest.raises(ValueError) as info:
            await run(engine, population="customers", metrics=["customers.orders.tagged"])
        assert not isinstance(info.value, UnresolvedPlaceholderError)


class TestPreBindingReaders:
    async def test_an_unread_source_metric_does_not_block_a_query_backed_save(self, engine) -> None:
        saved = await engine.create_dataset_from_query(
            query=SlayerQuery.model_validate({"population": "orders", "dimensions": ["orders.region"],
                                              "metrics": ["sum(orders.amount)"]}),
            name="by_region",
        )
        assert saved.fields
        types = await engine.get_result_column_types("by_region")
        assert "region" in types

    async def test_population_inference(self, engine) -> None:
        resp = await run(engine, metrics=["sum(orders.amount)"], variables={"floor": 40})
        assert float(only_value(resp)) == pytest.approx(210.0)


def test_the_unresolved_placeholder_suggestion() -> None:
    msg = str(UnresolvedPlaceholderError(name="k", expression="amount > {k}"))
    assert "relationship" not in msg, msg
    assert "variables" in msg, msg
    assert "{{" in msg, msg
    assert "}}" in msg, msg
