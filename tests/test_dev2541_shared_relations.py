"""Equal relations from separate plans share one CTE (spec: sql/statement-assembly › Each distinct relation is
emitted once per statement)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

import pytest
import sqlglot
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.core.models import SlayerDataset
from slayer.core.query import QueryMetric, SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine

from tests._dev1832_fixtures import CHANGE_PCT_SUM_BY_MONTH, CHANGE_SUM_BY_MONTH, month_key, month_td, monthly_q
from tests._dev1832_fixtures import make_exec_engine as make_dev1832_engine
from tests._dev1840_fixtures import SPEND_BAND_170
from tests._dev1840_fixtures import make_exec_engine as make_dev1840_engine
from tests._dev1840_fixtures import q as q1840
from tests._dev1966_fixtures import CUST_REV, EMBEDDED_WITH, dev1966_engine, query, sorted_rows
from tests._dev1966_fixtures import m as m1966
from tests._dev1997_fixtures import table as table1997
from tests._dev2006_fixtures import AVG_LAST_BY_CUSTOMER, COUNT_LAST_BY_CUSTOMER, FIRST, FIRST_BY_CUSTOMER, LAST
from tests._dev2006_fixtures import by_customer, dev2006_datasets, m, snap_q
from tests._dev2006_fixtures import make_exec_engine as make_dev2006_engine
from tests._dev2212_fixtures import (
    BACKENDS, customers_dataset, orders_dataset, returns_dataset, rows, run, seed_engine, table,
)
from tests._dev2422_fixtures import CRM, by_region_month
from tests._dev2422_fixtures import m as m2422
from tests._dev2422_fixtures import make_engine as make_dev2422_engine
from tests._dev2437_fixtures import DUP_C1
from tests._dev2437_fixtures import engine as dev2437_engine
from tests._dev2541_fixtures import plan_and_render, twins
from tests._engine_helpers import _engine_generate
from tests._ossie_gate import TIER1_DIALECTS, sqlglot_name
from tests._unrelated_datasets_fixtures import main_engine
from tests._unrelated_datasets_fixtures import m as m_unrelated
from tests._unrelated_datasets_fixtures import query as unrelated_query
from tests._unrelated_datasets_fixtures import unrelated_warnings


R = "customers.region"


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


@pytest.fixture(params=BACKENDS)
async def dev2006_engine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    async for engine in make_dev2006_engine(request):
        yield engine


@pytest.fixture(params=BACKENDS)
async def dev1840_engine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    async for engine in make_dev1840_engine(request):
        yield engine


@pytest.fixture(params=BACKENDS)
async def dev1832_engine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    async for engine in make_dev1832_engine(request):
        yield engine


@pytest.fixture(params=BACKENDS)
async def dev2422_engine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    async for engine in make_dev2422_engine(request):
        yield engine


async def _no_twins(engine: SlayerQueryEngine, payload: Any) -> None:
    assert twins((await plan_and_render(engine, payload)).statement) == []


async def _bare_sources(engine: SlayerQueryEngine, payload: Any) -> list[str]:
    """FROM/JOIN sources spelled as a bare identifier: sharing cannot rebind them."""
    statement = (await plan_and_render(engine, payload)).statement
    return [n.this.name for n in statement.find_all(exp.From, exp.Join) if isinstance(n.this, exp.Identifier)]


async def test_a_reaggregations_driving_relation_is_rebindable(backend: str) -> None:
    payload = SlayerQuery.model_validate({"dimensions": [R], "metrics": [
        {"metric": "sum(sum(sum(returns.amount) + 0 * count(orders.order_id)))", "alias": "v"}]})
    async with seed_engine(backend) as eng:
        assert await _bare_sources(eng, payload) == []


async def test_a_windowed_driving_relation_is_rebindable(dev2422_engine) -> None:
    payload = by_region_month(m2422(f"cumsum(sum({CRM}, window='3m') FILTER (WHERE cities.country = 'UK'))"))
    assert await _bare_sources(dev2422_engine, payload) == []


def _approx(actual: dict, expected: dict) -> None:
    assert actual == {k: pytest.approx(v) for k, v in expected.items()}


async def test_two_producers_over_the_same_rows_share_their_row_relation(dev2006_engine) -> None:
    payload = snap_q(dimensions=["account_snapshots.customer_id"],
                     metrics=[m(f"avg({LAST})"), m(f"count({LAST})", "v1"), m(f"sum({FIRST})", "v2")])
    resp = await dev2006_engine.execute(payload)
    _approx(by_customer(resp), AVG_LAST_BY_CUSTOMER)
    _approx(by_customer(resp, "v1"), COUNT_LAST_BY_CUSTOMER)
    _approx(by_customer(resp, "v2"), FIRST_BY_CUSTOMER)
    await _no_twins(dev2006_engine, payload)


QB = SlayerDataset.model_validate({"name": "qb", "data_source": "test", "source_queries": [{
    "population": "account_snapshots", "dimensions": ["account_snapshots.customer_id"],
    "metrics": [{"metric": f"avg({LAST})", "alias": "v"}, {"metric": f"sum({FIRST})", "alias": "v2"}]}]})


async def test_the_type_probe_reads_a_shared_statement(dev2006_engine) -> None:
    # The law checks the probe statement; its twin ``_base`` relations would fail the test at teardown.
    await dev2006_engine.storage.save_dataset(QB)
    types = await dev2006_engine.get_result_column_types("qb")
    assert {k: t.type for k, t in types.items()} == {
        "customer_id": DataType.INTEGER, "v": DataType.FLOAT, "v2": DataType.FLOAT}


async def test_a_correlated_semi_join_reads_a_shared_statement(dev1840_engine) -> None:
    payload = q1840(dimensions=[{"field": SPEND_BAND_170, "alias": "sband"}],
                    metrics=[QueryMetric(metric="sum(orders.amount)", alias="m")], filters=["orders.channel = 'app'"])
    resp = await dev1840_engine.execute(payload)
    # app orders' customers: gold c1, c3 (spend 160) and silver c2, c5 (230)
    assert {r["sband"]: r["m"] for r in resp.data} == {"lo": 25.0, "hi": 40.0}
    await _no_twins(dev1840_engine, payload)


async def test_row_level_dimension_values_read_a_shared_statement(dev2006_engine) -> None:
    await dev2006_engine.storage.save_dataset(QB)
    payload = SlayerQuery.model_validate({"population": "qb", "dimensions": ["qb.customer_id", "qb.v", "qb.v2"],
                                          "distinct_dimension_values": False})
    resp = await dev2006_engine.execute(payload)
    _approx({r["qb.customer_id"]: r["qb.v"] for r in resp.data}, AVG_LAST_BY_CUSTOMER)
    _approx({r["qb.customer_id"]: r["qb.v2"] for r in resp.data}, FIRST_BY_CUSTOMER)
    await _no_twins(dev2006_engine, payload)


async def test_an_untrusted_hop_projection_reads_a_shared_statement(backend: str) -> None:
    pb = f"partition_by=[orders.order_id, {R}]"
    payload = SlayerQuery.model_validate({"dimensions": [R], "metrics": [
        {"metric": f"avg(last(orders.amount, {pb}))", "alias": "a"},
        {"metric": f"sum(first(orders.amount, {pb}))", "alias": "b"}]})
    async with dev2437_engine(backend, DUP_C1) as eng:
        resp = await eng.execute(payload)
        # C1's duplicated row counts once: EAST's orders total 350 over three orders
        assert {r[R]: (r["a"], r["b"]) for r in resp.data} == {
            "EAST": (pytest.approx(350 / 3), 350.0), "WEST": (300.0, 300.0)}
        assert "SELECT DISTINCT" in (resp.sql or "")
        await _no_twins(eng, payload)


async def test_nested_producers_share_their_row_supply(backend: str) -> None:
    metric = "sum(sum(sum(returns.amount) + 0 * count(orders.order_id)))"
    payload = SlayerQuery.model_validate({"dimensions": ["customers.region"], "metrics": [{"metric": metric,
                                                                                          "alias": "v"}]})
    async with seed_engine(backend) as eng:
        resp = await run(eng, dimensions=["customers.region"], metrics=[{"metric": metric, "alias": "v"}])
        assert table(resp, "customers.region", "v") == rows(("EAST", 25), ("NORTH", 10), ("WEST", None))
        await _no_twins(eng, payload)


async def test_a_spine_stages_row_supply_shares_the_stages_host_rows(exec_engine) -> None:
    spine = {"field": "time_spine.timestamp", "granularity": "month", "date_range": ["2024-01-01", "2024-03-31"]}
    payload = [
        SlayerQuery.model_validate({"name": "sp", "dimensions": ["orders.region"], "time_dimensions": [spine],
                                    "metrics": [{"metric": "sum(orders.amount)", "alias": "amt"}]}),
        SlayerQuery.model_validate({
            "population": "sp", "dimensions": ["sp.region"],
            "metrics": [{"metric": "count(sp.*)", "alias": "n"}, {"metric": "sum(sp.amt)", "alias": "s"},
                        {"metric": "sum(sp.amt, partition_by=[])", "alias": "grand"}],
            "filters": ["sp.amt > avg(sp.amt, partition_by=sp.region)"]}),
    ]
    assert table1997(await exec_engine.execute(payload)) == [{"sp.region": "North", "n": 1, "s": 70.0, "grand": 70.0}]
    await _no_twins(exec_engine, payload)


async def test_the_unit_row_is_emitted_once(backend: str) -> None:
    payload = unrelated_query(metrics=[m_unrelated("max(count(events.id), partition_by=[])", "top")])
    async with main_engine(backend) as eng:
        resp = await eng.execute(payload)
        assert [r["top"] for r in resp.data] == [5]  # five events
        await _no_twins(eng, payload)


@pytest.mark.parametrize("op, oracle", [("change", CHANGE_SUM_BY_MONTH), ("change_pct", CHANGE_PCT_SUM_BY_MONTH)])
async def test_a_shift_with_no_frame_to_move_reads_the_base_relation(dev1832_engine, op: str, oracle: dict) -> None:
    x = "sum(monthly.amount, partition_by=[monthly.region, monthly.ordered_at])"
    payload = monthly_q(metrics=[QueryMetric(metric=f"sum({op}({x}))", alias="m")],
                        time_dimensions=month_td("monthly"))
    resp = await dev1832_engine.execute(payload)
    month = next(c for c in resp.columns if "ordered_at" in c)
    assert {month_key(r[month]): r["m"] for r in resp.data if r["m"] is not None} == pytest.approx(oracle)
    await _no_twins(dev1832_engine, payload)


async def test_one_query_backed_model_read_by_two_stages(backend: str) -> None:
    s1 = query(name="s1", population="with_t", dimensions=["with_t.customer_id"],
               metrics=[m1966("sum(with_t.amount)", "a")])
    s2 = query(name="s2", population="with_t", dimensions=["with_t.customer_id"],
               metrics=[m1966("max(with_t.amount)", "b")])
    root = query(population="s1",
                 extensions=[{"dataset": "s1", "relationships": [
                     {"to": "s2", "from_columns": ["customer_id"], "to_columns": ["customer_id"]}]}],
                 dimensions=["s1.customer_id", "s1.a"])
    async with dev1966_engine(backend) as eng:
        resp = await eng.execute([s1, s2, root])
        assert sorted_rows(resp.data) == sorted_rows(
            [{"s1.customer_id": c, "s1.a": v} for c, v in EMBEDDED_WITH["with_t"][1].items()])
        await _no_twins(eng, [s1, s2, root])


@pytest.mark.parametrize("dialect", TIER1_DIALECTS)
async def test_a_shared_statement_renders_on_every_tier1_dialect(dialect: str) -> None:
    datasets = dev2006_datasets()
    payload = snap_q(dimensions=["account_snapshots.customer_id"],
                     metrics=[m(f"avg({LAST})"), m(f"count({LAST})", "v1"), m(f"sum({FIRST})", "v2")])
    sql = await _engine_generate(query=payload, dataset=datasets[0], extra_datasets=datasets[1:], dialect=dialect)
    assert twins(sqlglot.parse_one(sql, read=sqlglot_name(dialect))) == []


def _splice_datasets() -> list[SlayerDataset]:
    """``q`` read by ``a`` (m=5) and ``b`` (m=20); returns' filter reads ``{m}``."""
    returns = returns_dataset().model_copy(update={"filters": ["amount > {m}"], "query_variables": {"m": 12}})
    q = SlayerDataset.model_validate({"name": "q", "data_source": "test", "source_queries": [
        {"population": "customers", "dimensions": [R], "metrics": [{"metric": "returns.total_returns", "alias": "tr"}]}]})
    readers = [SlayerDataset.model_validate({
        "name": n, "data_source": "test", "query_variables": {"m": v},
        "source_queries": [{"population": "q", "dimensions": ["q.region", "q.tr"]}]}) for n, v in (("a", 5), ("b", 20))]
    return [customers_dataset(), orders_dataset(), returns, q, *readers]


def _q_twin() -> dict:
    """A user stage defined as ``q`` is under ``a``'s variables."""
    return {"name": "x2", "population": "customers", "dimensions": [R], "variables": {"m": 5},
            "metrics": [{"metric": "returns.total_returns", "alias": "tr"}]}


async def test_a_spliced_stage_shares_an_equal_user_stage(backend: str) -> None:
    stages: list[SlayerQuery | dict] = [_q_twin(), {"population": "a", "dimensions": ["a.region", "a.tr"]}]
    async with seed_engine(backend, datasets=_splice_datasets()) as eng:
        resp = await eng.execute(stages)
        assert {r["a.region"]: r["a.tr"] for r in resp.data} == {"EAST": 25, "WEST": None, "NORTH": 10}
        await _no_twins(eng, stages)


@pytest.mark.parametrize("order", [("a", "b"), ("b", "a")])
async def test_a_shared_spliced_stage_keeps_its_splice_conflict(backend: str, order: tuple[str, str]) -> None:
    first, root = order
    stages: list[SlayerQuery | dict] = [
        _q_twin(), {"name": "x", "population": first, "dimensions": [f"{first}.region", f"{first}.tr"]},
        {"population": root, "dimensions": [f"{root}.region", f"{root}.tr"]}]
    async with seed_engine(backend, datasets=_splice_datasets()) as eng:
        with pytest.raises(ValueError, match="conflicting values"):
            await eng.execute(stages)


async def test_a_shared_stage_keeps_its_reported_name(backend: str) -> None:
    def stage(name: str) -> dict:
        return {"name": name, "population": "customers", "dimensions": ["customers.city"],
                "metrics": [m_unrelated("count(events.id)", "n")]}

    payload: list[SlayerQuery | dict] = [stage("s1"), stage("s2"), {
        "population": "s1", "dimensions": ["s1.city", "s1.n", "s2.n"],
        "extensions": [{"dataset": "s1", "relationships": [{"to": "s2", "from_columns": ["city"],
                                                             "to_columns": ["city"]}]}]}]
    async with main_engine(backend) as eng:
        resp = await eng.execute(payload)
        assert {r["s1.city"]: (r["s1.n"], r["s2.n"]) for r in resp.data} == {"A": (5, 5), "B": (5, 5)}
        assert sorted(w.location for w in unrelated_warnings(resp)) == ["stage 's1'", "stage 's2'"]
        await _no_twins(eng, payload)


async def test_two_equal_stages_share_one_relation(backend: str) -> None:
    def stage(name: str) -> SlayerQuery:
        return query(name=name, population="with_t", dimensions=["with_t.customer_id"],
                     metrics=[m1966("sum(with_t.amount)", "a")])

    root = query(population="s1",
                 extensions=[{"dataset": "s1", "relationships": [
                     {"to": "s2", "from_columns": ["customer_id"], "to_columns": ["customer_id"]}]}],
                 dimensions=["s1.customer_id", "s1.a", "s2.a"])
    async with dev1966_engine(backend) as eng:
        resp = await eng.execute([stage("s1"), stage("s2"), root])
        assert resp.columns == ["s1.customer_id", "s1.a", "s2.a"]
        assert sorted_rows(resp.data) == sorted_rows(
            [{"s1.customer_id": c, "s1.a": v, "s2.a": v} for c, v in CUST_REV.items()])
        await _no_twins(eng, [stage("s1"), stage("s2"), root])
