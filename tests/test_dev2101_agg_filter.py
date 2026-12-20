"""``agg(…) FILTER (WHERE c)`` (spec: aggregations/functional-form › An aggregation accepts a FILTER clause)."""

from __future__ import annotations

from collections.abc import AsyncIterator
import pytest
import pytest_asyncio

from slayer.core.errors import QueryTypeError
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2101_fixtures import (
    EXEC_BACKENDS,
    TIER1_DIALECTS,
    by_key,
    emit,
    engine_for,
    m,
    num,
    q,
    single,
)
from tests._module_engines import MODULE_LOOP, checked, entered

PAID = "orders.status = 'paid'"
MONTH = [{"field": "orders.created_at", "granularity": "month"}]


@pytest_asyncio.fixture(scope="module", loop_scope="module", params=EXEC_BACKENDS)
async def engine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    """Read-only, one per backend per module."""
    async with checked(entered(engine_for(request.param))) as e:
        yield e


async def _filtered_equals_restricted(engine: SlayerQueryEngine, expression: str, **kw) -> None:
    """``expression FILTER (WHERE paid)`` equals ``expression`` over a query restricted to the paid rows."""
    filtered = await engine.execute(q(metrics=[m(f"{expression} FILTER (WHERE {PAID})")], **kw))
    restricted = await engine.execute(q(metrics=[m(expression)], filters=[PAID], **kw))
    key = lambda r: tuple(str(v) for k, v in sorted(r.items()) if k != "v")  # noqa: E731
    got = {key(r): num(r["v"]) for r in filtered.data}
    want = {key(r): num(r["v"]) for r in restricted.data}
    assert got.keys() >= want.keys()
    for k, v in want.items():
        assert got[k] == pytest.approx(v), (expression, k)


class TestFilterValues:
    @MODULE_LOOP
    async def test_filtered_count_by_region(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(dimensions=["orders.region"], metrics=[m(f"count(orders.*) FILTER (WHERE {PAID})")]))
        assert {k: num(v) for k, v in by_key(resp, "region").items()} == {"EU": 2, "US": 1, None: 0}

    @MODULE_LOOP
    async def test_filtered_sum_equals_masked_sum(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(dimensions=["orders.region"], metrics=[
            m(f"sum(orders.amount) FILTER (WHERE {PAID})", "f"), m(f"sum(iif({PAID}, orders.amount, NULL))", "masked"),
        ]))
        filtered = {r["orders.region"]: num(r["f"]) for r in resp.data}
        masked = {r["orders.region"]: num(r["masked"]) for r in resp.data}
        assert filtered == masked == {"EU": 30.0, "US": 40.0, None: None}

    @MODULE_LOOP
    @pytest.mark.parametrize(("formula", "expected"), [
        ("count(orders.discount)", 1), ("count(distinct orders.region)", 2), ("avg(orders.amount)", 70 / 3), ("min(orders.amount)", 10.0),
        ("max(orders.amount)", 40.0), ("sum(orders.amount)", 70.0),
    ])
    async def test_builtin_aggregations(self, engine: SlayerQueryEngine, formula: str, expected: float) -> None:
        resp = await engine.execute(q(metrics=[m(f"{formula} FILTER (WHERE {PAID})")]))
        assert num(single(resp)) == pytest.approx(expected)

    @MODULE_LOOP
    async def test_weighted_average_masks_numerator_and_denominator(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(metrics=[m(f"weighted_avg(orders.price, weight=orders.quantity) FILTER (WHERE {PAID})")]))
        assert num(single(resp)) == pytest.approx(3.6)
        await _filtered_equals_restricted(engine, "weighted_avg(orders.price, weight=orders.quantity)")

    @MODULE_LOOP
    @pytest.mark.parametrize("formula", [
        "corr(orders.price, other=orders.quantity)", "covar_samp(orders.price, other=orders.quantity)", "covar_pop(orders.price, other=orders.quantity)",
    ])
    async def test_paired_statistics_mask_both_inputs(self, engine: SlayerQueryEngine, formula: str) -> None:
        await _filtered_equals_restricted(engine, formula)

    @MODULE_LOOP
    async def test_custom_aggregation(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(metrics=[m(f"wsum(orders.price) FILTER (WHERE {PAID})")]))
        assert num(single(resp)) == pytest.approx(18.0)
        await _filtered_equals_restricted(engine, "wsum(orders.price, weight=orders.quantity)")

    @MODULE_LOOP
    async def test_filtered_last_picks_the_newest_passing_row(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(SlayerQuery.model_validate({
            "population": "balances", "dimensions": ["balances.customer_id"],
            "metrics": [{"metric": "last(balances.balance, balances.updated_at) FILTER (WHERE balances.status = 'active')", "alias": "v"}],
        }))
        assert {int(k): num(v) for k, v in by_key(resp, "customer_id", dataset="balances").items()} == {1: 150.0, 2: 80.0}

    @MODULE_LOOP
    async def test_filtered_first_picks_the_oldest_passing_row(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(SlayerQuery.model_validate({
            "population": "balances", "dimensions": ["balances.customer_id"],
            "metrics": [{"metric": "first(balances.balance, balances.updated_at) FILTER (WHERE balances.status = 'inactive')", "alias": "v"}],
        }))
        assert {int(k): num(v) for k, v in by_key(resp, "customer_id", dataset="balances").items()} == {1: 999.0, 2: 70.0}

    @MODULE_LOOP
    async def test_with_partition_by(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(dimensions=["orders.region", "orders.city"], metrics=[
            m(f"sum(orders.amount, partition_by=orders.region) FILTER (WHERE {PAID})"),
        ]))
        got = {(r["orders.region"], r["orders.city"]): num(r["v"]) for r in resp.data}
        assert got == {("EU", "Paris"): 30.0, ("EU", "Berlin"): 30.0, ("US", "NYC"): 40.0, ("US", "LA"): 40.0,
                       (None, "Rome"): None}

    @MODULE_LOOP
    async def test_with_window(self, engine: SlayerQueryEngine) -> None:
        await _filtered_equals_restricted(engine, "sum(orders.amount, window='30d')", time_dimensions=MONTH)
        resp = await engine.execute(q(metrics=[m(f"sum(orders.amount, window='30d') FILTER (WHERE {PAID})")],
                                      time_dimensions=MONTH))
        got = {str(r["orders.created_at"])[:7]: num(r["v"]) for r in resp.data}
        assert got == {"2024-01": 30.0, "2024-02": 40.0, "2024-03": None}


class TestFilterPositions:
    @MODULE_LOOP
    async def test_unnamed_filtered_aggregation_never_collides(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(metrics=["sum(orders.amount)", f"sum(orders.amount) FILTER (WHERE {PAID})"]))
        assert len(resp.columns) == 2
        assert sorted(float(v) for v in resp.data[0].values()) == [70.0, 100.0]

    @MODULE_LOOP
    async def test_post_aggregate_filter(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(dimensions=["orders.region"], metrics=[m("count(orders.*)")],
                                      filters=[f"count(orders.*) FILTER (WHERE {PAID}) > 1"]))
        assert set(by_key(resp, "region")) == {"EU"}

    @MODULE_LOOP
    async def test_order_target(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(dimensions=["orders.region"], metrics=[m("count(orders.*)")],
                                      order=[{"field": f"count(orders.*) FILTER (WHERE {PAID})", "direction": "desc"}]))
        assert [r["orders.region"] for r in resp.data] == ["EU", "US", None]

    @MODULE_LOOP
    async def test_count_distinct_order_target(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(dimensions=["orders.status"], metrics=[m("count(orders.*)")],
                                      order=[{"field": "count(distinct orders.region)", "direction": "desc"},
                                             {"field": "orders.status"}]))
        assert [r["orders.status"] for r in resp.data] == ["paid", "Pending", "void"]

    @MODULE_LOOP
    async def test_inside_arithmetic(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(metrics=[m(f"sum(orders.amount) FILTER (WHERE {PAID}) / sum(orders.amount)")]))
        assert num(single(resp)) == pytest.approx(0.7)

    @MODULE_LOOP
    async def test_inside_a_transform(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(time_dimensions=MONTH, metrics=[m(f"cumsum(count(orders.*) FILTER (WHERE {PAID}))")]))
        assert sorted(float(r["v"]) for r in resp.data) == [2.0, 3.0, 3.0]

    @MODULE_LOOP
    async def test_inline_model_measure(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(
            population="orders",
            extensions=[{"dataset": "orders", "metrics": [
                {"name": "paid_total", "expression": f"sum(amount) FILTER (WHERE {PAID})"},
            ]}],
            metrics=["orders.paid_total"],
        ))
        assert num(single(resp, "orders.paid_total")) == 70.0


class TestFilterConditionIsRowLevel:
    @MODULE_LOOP
    @pytest.mark.parametrize("measures", [
        [m("sum(orders.amount) FILTER (WHERE orders.amount > avg(orders.amount))")],
        [m("sum(orders.amount) FILTER (WHERE cumsum(sum(orders.amount)) > 1)")],
        [m("sum(orders.amount) FILTER (WHERE orders.amount > avg(orders.amount, partition_by=orders.region))")],
    ], ids=["aggregate", "transform", "partitioned-aggregate"])
    async def test_non_row_level_condition_rejected(self, engine: SlayerQueryEngine, measures) -> None:
        query = q(metrics=measures)
        with pytest.raises(QueryTypeError) as info:
            await engine.execute(query)
        assert "FILTER" in str(info.value), str(info.value)


class TestFilterEmission:
    @pytest.mark.parametrize("dialect", TIER1_DIALECTS)
    @pytest.mark.parametrize("formula", [
        "count(orders.*)", "sum(orders.amount)", "count(distinct orders.region)", "weighted_avg(orders.price, weight=orders.quantity)",
        "last(orders.amount, orders.created_at)", "corr(orders.price, other=orders.quantity)",
    ])
    async def test_emits(self, dialect: str, formula: str) -> None:
        await emit(q(dimensions=["orders.region"], metrics=[m(f"{formula} FILTER (WHERE {PAID})")]), dialect=dialect)
