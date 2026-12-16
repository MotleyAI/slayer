"""One value, one producer: a defaulted grain is the same as the bare spelling, and a moved frame that
restricts none of a producer's rows leaves it the same producer (spec: queries/partitioned-aggregates ›
Structurally identical producers render once)."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

import pytest

from slayer.core.keys import is_kernel_requiring
from slayer.core.query import QueryMetric, SlayerQuery

from tests._dev1997_fixtures import (
    DOUBLE_ABOVE_CUSTOMER_AVG,
    KEPT_DOUBLE_ABOVE_CUSTOMER_AVG,
    SHIFT,
    assert_same_as_oracle,
    q,
    table,
)
from tests._dev2015_fixtures import m, spine_engine
from tests._dev2212_fixtures import BACKENDS
from tests._dev2541_fixtures import attaches, plan_and_render, producer_identities, producer_keys, twins

R = "customers.region"
ORDER_MONTH = {"field": "orders.order_date", "granularity": "month"}


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


def _cells(resp: Any, *names: str) -> Dict[tuple, tuple]:
    def month(v: Any) -> Optional[str]:
        return None if v is None else str(v)[:7]
    out = {(r[R], month(r["orders.order_date"])): tuple(r[n] for n in names) for r in resp.data}
    assert len(out) == len(resp.data)
    return out


class TestGrainSpelling:
    @pytest.mark.parametrize("op", ["first", "last"])
    async def test_an_aggregate_and_the_same_aggregate_as_a_transform_operand(self, backend: str, op: str) -> None:
        query = SlayerQuery.model_validate({
            "population": "customers", "dimensions": [R], "time_dimensions": [ORDER_MONTH],
            "metrics": [m("count(customers.id)", "n"), m(f"{op}(count(customers.id))", "p")]})
        async with spine_engine(backend) as eng:
            rendered = await plan_and_render(eng, query)
            resp = await eng.execute(query)
        assert len(producer_identities(rendered.planned_list, agg="count", leaf="id")) == 1
        assert twins(rendered.statement) == []
        assert _cells(resp, "n", "p") == {
            ("N", "2025-01"): (1, 1), ("N", "2025-02"): (1, 1), ("S", "2025-01"): (1, 1), ("E", None): (1, None)}

    async def test_a_grain_written_equal_to_the_default_grain(self, backend: str) -> None:
        query = SlayerQuery.model_validate({
            "population": "customers", "dimensions": [R],
            "metrics": [m("sum(orders.amount)", "a"), m(f"sum(orders.amount, partition_by={R})", "b")]})
        async with spine_engine(backend) as eng:
            rendered = await plan_and_render(eng, query)
            resp = await eng.execute(query)
        assert len(producer_identities(rendered.planned_list, agg="sum", leaf="amount")) == 2
        assert twins(rendered.statement) == []
        assert {r[R]: (r["a"], r["b"]) for r in resp.data} == {"N": (170.0, 170.0), "S": (50.0, 50.0),
                                                              "E": (None, None)}


# --------------------------------------------------------------------------- #
# Kernel-requiring aggregates keep their grain
# --------------------------------------------------------------------------- #
KERNEL_SHAPES = {
    "last": "last(orders.amount)",
    "first": "first(orders.amount)",
    "windowed": "sum(orders.amount, window='60d')",
    "rank": "percent_rank(sum(orders.amount))",
    "nested": "max(sum(orders.amount, partition_by=[orders.region, orders.city]))",
}
#: Kernel aggregates written at their producer's grain: the grain is kept.
WRITTEN_KERNEL_SHAPES = {
    "last": ("last(orders.amount, partition_by=orders.region)", "rank({}, direction='desc')"),
    "first": ("first(orders.amount, partition_by=orders.region)", "rank({}, direction='desc')"),
    "windowed": ("sum(orders.amount, window='60d', partition_by=orders.region)", "cumsum({})"),
}


def _orders_q(*metrics: QueryMetric) -> SlayerQuery:
    return q(dimensions=["orders.region"], time_dimensions=[{"field": "orders.ordered_at", "granularity": "month"}],
             metrics=list(metrics))


def _by_cell(rows: List[Dict[str, Any]], name: str) -> Dict[tuple, Any]:
    out = {(r["orders.region"], r["orders.ordered_at"]): r[name] for r in rows}
    assert len(out) == len(rows), "duplicate cells"
    return out


def _same_cells(alone: Dict[tuple, Any], both: Dict[tuple, Any]) -> None:
    """Every cell of ``alone`` keeps its value in ``both``; a cell only ``both`` has reads NULL."""
    assert set(alone) <= set(both)
    assert {k: both[k] for k in alone} == alone
    assert all(both[k] is None for k in set(both) - set(alone))


async def _assert_compositional(engine, *, expr: str, operand_of: str = "cumsum({})") -> Any:
    bare, operand = QueryMetric(metric=expr, alias="v"), QueryMetric(metric=operand_of.format(expr), alias="c")
    both = _orders_q(bare, operand)
    rendered = await plan_and_render(engine, both)
    got = table(await engine.execute(both))
    assert twins(rendered.statement) == []
    _same_cells(_by_cell(table(await engine.execute(_orders_q(bare))), "v"), _by_cell(got, "v"))
    _same_cells(_by_cell(table(await engine.execute(_orders_q(operand))), "c"), _by_cell(got, "c"))
    return rendered


#: ``(agg, window)`` of each kernel shape's own producer.
KERNEL_AGG = {"last": ("last", None), "first": ("first", None), "windowed": ("sum", "60d")}


def _kernel_twins(rendered: Any, shape: str) -> int:
    agg, window = KERNEL_AGG[shape]
    return len(producer_identities(rendered.planned_list, agg=agg, leaf="amount", window=window))


class TestKernelAggregates:
    @pytest.mark.parametrize("shape", sorted(KERNEL_SHAPES))
    async def test_bare_and_as_an_operand(self, exec_engine, shape: str) -> None:
        rendered = await _assert_compositional(exec_engine, expr=KERNEL_SHAPES[shape])
        if shape in KERNEL_AGG:
            # Kernel twins stay separately planned; their relations are shared at assembly.
            assert _kernel_twins(rendered, shape) == 2

    @pytest.mark.parametrize("shape", sorted(WRITTEN_KERNEL_SHAPES))
    async def test_a_written_kernel_grain_is_kept(self, exec_engine, shape: str) -> None:
        expr, operand_of = WRITTEN_KERNEL_SHAPES[shape]
        rendered = await _assert_compositional(exec_engine, expr=expr, operand_of=operand_of)
        kernel = [k for a in attaches(rendered.planned_list) for k in producer_keys(a) if is_kernel_requiring(k)]
        assert kernel
        assert all(k.partition_keys is not None for k in kernel), kernel
        assert _kernel_twins(rendered, shape) == 2


# --------------------------------------------------------------------------- #
# A moved frame that restricts none of a producer's rows (Axiom 11.3)
# --------------------------------------------------------------------------- #
SPINE_RANGE = ["2024-01-01", "2024-03-31"]
MOVED_RANGE = ["2023-12-01", "2024-02-29"]


def _spine_month(date_range: List[str]) -> Dict[str, Any]:
    return {"field": "time_spine.timestamp", "granularity": "month", "date_range": date_range}


def _previous_month(month: str) -> str:
    year, mon = (int(p) for p in month.split("-"))
    return f"{year - 1}-12" if mon == 1 else f"{year}-{mon - 1:02d}"


class TestUnreadFrame:
    @pytest.mark.parametrize("predicate, kept", [
        (DOUBLE_ABOVE_CUSTOMER_AVG, KEPT_DOUBLE_ABOVE_CUSTOMER_AVG),
        ("orders.amount >= avg(orders.amount, partition_by=[orders.region, orders.ordered_at])", (1, 2, 3, 4, 5, 6, 7)),
    ], ids=["axis_free", "fact_time_grain"])
    async def test_an_axis_free_producer_under_time_shift_is_the_in_frame_producer(
        self, exec_engine, predicate: str, kept: tuple,
    ) -> None:
        kw: Dict[str, Any] = dict(
            population=None, dimensions=["orders.region"], time_dimensions=[_spine_month(SPINE_RANGE)],
            metrics=[QueryMetric(metric="sum(orders.amount, window='90d')", alias="w"), SHIFT],
        )
        rendered = await plan_and_render(exec_engine, q(filters=[predicate], **kw))
        assert len(producer_identities(rendered.planned_list, agg="avg", leaf="amount")) == 1
        assert twins(rendered.statement) == []
        await assert_same_as_oracle(exec_engine, predicate=predicate, kept=kept, **kw)

    @pytest.mark.parametrize("inner, agg, window, extra", [
        ("sum(orders.amount, window='60d')", "sum", "60d", []),
        ("cumsum(sum(orders.amount))", "sum", None, []),
        ("lag(sum(orders.amount))", "sum", None, []),
        ("sum(orders.amount)", "sum", None, ["orders.ordered_at >= '2024-01-15'"]),
    ], ids=["window", "spine_buckets", "domain", "filter"])
    async def test_a_producer_whose_rows_the_moved_frame_restricts_stays_separate(
        self, exec_engine, inner: str, agg: str, window: Optional[str], extra: List[str],
    ) -> None:
        def shape(date_range: List[str], *metrics: QueryMetric) -> SlayerQuery:
            return q(population=None, dimensions=["orders.region"], time_dimensions=[_spine_month(date_range)],
                     metrics=list(metrics), filters=list(extra))

        value = QueryMetric(metric=inner, alias="v")
        shifted = shape(SPINE_RANGE, value, QueryMetric(metric=f"time_shift({inner}, -1)", alias="prev"))
        rendered = await plan_and_render(exec_engine, shifted)
        assert len(producer_identities(rendered.planned_list, agg=agg, leaf="amount", window=window)) == 2
        got = table(await exec_engine.execute(shifted))
        moved = {(r["orders.region"], r["time_spine.timestamp"]): r["v"]
                 for r in table(await exec_engine.execute(shape(MOVED_RANGE, value)))}
        in_frame = {(r["orders.region"], r["time_spine.timestamp"]): r["v"]
                    for r in table(await exec_engine.execute(shape(SPINE_RANGE, value)))}
        for r in got:
            region, month = r["orders.region"], r["time_spine.timestamp"]
            assert r["v"] == in_frame.get((region, month)), r
            assert r["prev"] == moved.get((region, _previous_month(month))), r
