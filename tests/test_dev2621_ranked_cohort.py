"""A ranked aggregation is no default ranking key of itself (specs: aggregations/functional-form › Default ranking
key; queries/time-dimensions › A time bucket of an attached value behaves as a column's in every time position).

Issue fixture ``customer`` ← ``orders`` ← ``lineitem``; revenue = sum(extended_price * (1 - discount)):

orders (order_key customer_key order_date)   lineitem (order_key extended_price discount ship_date) → revenue
   1  1  2023-03-01                              1 100 0    2023-03-05 | 1 50 0.25 2023-03-10  → 137.5
   2  1  2024-05-10                              2 200 0    2024-05-15                         → 200
   3  2  2024-02-01                              3  80 0.5  2025-01-02                         → 40
   4  2  2025-01-15                              4 300 0    2025-01-20                         → 300
   5  3  2025-06-01                              5  60 0    2025-06-02                         → 60

Order cohort (first order year): c1 2023, c2 2024, c3 2025. Ship cohort (first ship year): c1 2023, c2 2025, c3 2025.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator, Iterator
from contextlib import asynccontextmanager
from decimal import Decimal
from typing import Any, Optional

import pytest
from pydantic import BaseModel, ValidationError

from slayer.core.enums import DataType, TimeGranularity
from slayer.core.errors import TimeAxisError
from slayer.core.keys import AggregateKey, FieldKey, TimeTruncKey, TransformKey, walk_value_keys
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine import plan
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.ir.planned import PlannedQuery, RankedProducerKernel, TrailingWindowProducerKernel
from tests._dev1737_fixtures import TableSpec, seed_backend
from tests._dev1824_fixtures import make_exec_engine, month_key
from tests._engine_helpers import seeded_exec_engine

BACKENDS = ["sqlite", "duckdb"]
COHORT = "first(orders.ordered_at, partition_by=orders.customer_id)"
ORDER_COHORT = "first(orders.order_date, partition_by=orders.customer_key)"
SHIP_COHORT = "first(lineitem.ship_date, partition_by=orders.customer_key)"
#: Cohort month of ``min(orders.ordered_at, partition_by=orders.customer_id)`` on the dev1824 fixture.
COHORT_SUM = {"2024-01": 140.0, "2024-02": 70.0}
ORDER_COHORT_REVENUE = {"2023": 337.5, "2024": 340.0, "2025": 60.0}
SHIP_COHORT_REVENUE = {"2023": 337.5, "2025": 400.0}

CUSTOMER = TableSpec(name="customer", columns=[("customer_key", "INT")], rows=[(1,), (2,), (3,)])
ORDERS = TableSpec(
    name="orders",
    columns=[("order_key", "INT"), ("customer_key", "INT"), ("order_date", "DATE")],
    rows=[(1, 1, "2023-03-01"), (2, 1, "2024-05-10"), (3, 2, "2024-02-01"), (4, 2, "2025-01-15"),
          (5, 3, "2025-06-01")],
)
LINEITEM = TableSpec(
    name="lineitem",
    columns=[("order_key", "INT"), ("line_number", "INT"), ("extended_price", "DOUBLE"), ("discount", "DOUBLE"),
             ("ship_date", "DATE")],
    rows=[(1, 1, 100.0, 0.0, "2023-03-05"), (1, 2, 50.0, 0.25, "2023-03-10"), (2, 1, 200.0, 0.0, "2024-05-15"),
          (3, 1, 80.0, 0.5, "2025-01-02"), (4, 1, 300.0, 0.0, "2025-01-20"), (5, 1, 60.0, 0.0, "2025-06-02")],
)
TPCH_TABLES = [CUSTOMER, ORDERS, LINEITEM]


def _tpch_datasets() -> list[SlayerDataset]:
    return [
        SlayerDataset(
            name="orders", source="orders", data_source="test",
            fields=[
                DatasetField(name="order_key", datatype=DataType.INTEGER),
                DatasetField(name="customer_key", datatype=DataType.INTEGER),
                DatasetField(name="order_date", datatype=DataType.DATE),
            ], primary_key=['order_key'],
            relationships=[DatasetRelationship(to="customer", from_columns=["customer_key"],
                                               to_columns=["customer_key"])],
        ),
        SlayerDataset(
            name="customer", source="customer", data_source="test",
            fields=[DatasetField(name="customer_key", datatype=DataType.INTEGER)], primary_key=['customer_key'],
        ),
        SlayerDataset(
            name="lineitem", source="lineitem", data_source="test",
            fields=[
                DatasetField(name="order_key", datatype=DataType.INTEGER),
                DatasetField(name="line_number", datatype=DataType.INTEGER),
                DatasetField(name="extended_price", datatype=DataType.FLOAT),
                DatasetField(name="discount", datatype=DataType.FLOAT),
                DatasetField(name="ship_date", datatype=DataType.DATE),
            ], primary_key=['order_key', 'line_number'],
            metrics=[DatasetMetric(name="revenue", expression="sum(extended_price * (1 - discount))")],
            relationships=[DatasetRelationship(to="orders", from_columns=["order_key"], to_columns=["order_key"])],
        ),
    ]


@asynccontextmanager
async def _tpch_engine(
    backend: str, *, datasets: Optional[list[SlayerDataset]] = None,
) -> AsyncGenerator[SlayerQueryEngine]:
    if backend == "duckdb":
        pytest.importorskip("duckdb")
    async with seeded_exec_engine(
        dialect=backend, seed=lambda p: seed_backend(backend, p, TPCH_TABLES),
        datasets=_tpch_datasets() if datasets is None else datasets,
    ) as (engine, _db):
        yield engine


@pytest.fixture(params=BACKENDS)
async def orders_engine(request) -> AsyncGenerator[SlayerQueryEngine]:
    async for e in make_exec_engine(request):
        yield e


@pytest.fixture(params=BACKENDS)
async def tpch_engine(request) -> AsyncGenerator[SlayerQueryEngine]:
    async with _tpch_engine(request.param) as e:
        yield e


def _q(**kw: Any) -> SlayerQuery:
    return SlayerQuery.model_validate({"population": "orders", **kw})


def _m(expression: str, alias: str = "v") -> dict[str, str]:
    return {"metric": expression, "alias": alias}


def _td(field: str, granularity: str = "month", alias: str = "cohort") -> dict[str, str]:
    return {"field": field, "granularity": granularity, "alias": alias}


def _min(text: str) -> str:
    return text.replace("first(", "min(")


def _num(value: Any) -> Optional[float]:
    return None if value is None else float(value)


def _rows(resp: SlayerResponse, *, width: int = 7, keys: tuple[str, ...] = ("cohort",)) -> dict[Any, Any]:
    """``{bucket key (or tuple): value columns}`` — bucket values cut to ``width`` characters."""
    out: dict[Any, Any] = {}
    for row in resp.data:
        k = tuple(None if row[c] is None else str(row[c])[:width] for c in keys)
        k = k[0] if len(k) == 1 else k
        assert k not in out, resp.data
        out[k] = tuple(_num(row[c]) for c in resp.columns if c not in keys)
    return out


def _single(rows: dict[Any, Any]) -> dict[Any, Optional[float]]:
    return {k: v[0] for k, v in rows.items()}


# --------------------------------------------------------------------------- #
# Kernel invariant: no final ranked / trailing-window kernel holds an aggregate or transform ranking key.
# --------------------------------------------------------------------------- #
def _models(node: Any, seen: set[int]) -> Iterator[BaseModel]:
    if id(node) in seen:
        return
    seen.add(id(node))
    if isinstance(node, BaseModel):
        yield node
        for value in node.__dict__.values():
            yield from _models(value, seen)
    elif isinstance(node, dict):
        for value in node.values():
            yield from _models(value, seen)
    elif isinstance(node, (list, tuple, set, frozenset)):
        for value in node:
            yield from _models(value, seen)


def _ranking_keys(planned: list[PlannedQuery]) -> list[Any]:
    """The ranking key of every ranked / trailing-window kernel in the captured plans."""
    return [
        m.ranking_time_key for m in _models(planned, set())
        if isinstance(m, (RankedProducerKernel, TrailingWindowProducerKernel)) and m.ranking_time_key is not None
    ]


def _holds_aggregate_or_transform(key: Any) -> bool:
    return any(isinstance(k, (AggregateKey, TransformKey)) for k in walk_value_keys(key))


@pytest.fixture
def planned(monkeypatch: pytest.MonkeyPatch) -> list[PlannedQuery]:
    """Every ``PlannedQuery`` the engine plans while the test runs."""
    captured: list[PlannedQuery] = []
    real = plan.plan_query

    def spy(**kw: Any) -> PlannedQuery:
        out = real(**kw)
        captured.append(out)
        return out

    monkeypatch.setattr(plan, "plan_query", spy)
    return captured


async def _execute(engine: SlayerQueryEngine, query: Any, planned: list[PlannedQuery]) -> SlayerResponse:
    resp = await engine.execute(query)
    keys = _ranking_keys(planned)
    assert keys, "no ranked kernel captured"
    assert [k for k in keys if _holds_aggregate_or_transform(k)] == []
    return resp


# --------------------------------------------------------------------------- #
# Issue fixture
# --------------------------------------------------------------------------- #
class TestIssueCohort:
    async def test_first_cohort_time_dimension_equals_min(self, tpch_engine, planned) -> None:
        query = {"metrics": [_m("lineitem.revenue")]}
        got = await _execute(tpch_engine, _q(time_dimensions=[_td(ORDER_COHORT, "year")], **query), planned)
        want = await tpch_engine.execute(_q(time_dimensions=[_td(_min(ORDER_COHORT), "year")], **query))
        assert _rows(got, width=4) == _rows(want, width=4)
        assert _single(_rows(got, width=4)) == pytest.approx(ORDER_COHORT_REVENUE)

    async def test_first_cohort_computed_dimension_equals_min(self, tpch_engine, planned) -> None:
        def query(cohort: str) -> SlayerQuery:
            return _q(dimensions=[{"field": f"date_trunc('year', {cohort})", "alias": "cohort"}],
                      metrics=[_m("lineitem.revenue")])

        got = await _execute(tpch_engine, query(ORDER_COHORT), planned)
        want = await tpch_engine.execute(query(_min(ORDER_COHORT)))
        assert _rows(got, width=4) == _rows(want, width=4)
        assert _single(_rows(got, width=4)) == pytest.approx(ORDER_COHORT_REVENUE)

    async def test_target_rooted_cohort_equals_min(self, tpch_engine, planned) -> None:
        query = {"metrics": [_m("lineitem.revenue")]}
        got = await _execute(tpch_engine, _q(time_dimensions=[_td(SHIP_COHORT, "year")], **query), planned)
        want = await tpch_engine.execute(_q(time_dimensions=[_td(_min(SHIP_COHORT), "year")], **query))
        assert _rows(got, width=4) == _rows(want, width=4)
        assert _single(_rows(got, width=4)) == pytest.approx(SHIP_COHORT_REVENUE)


# --------------------------------------------------------------------------- #
# Orders fixture (default time dimension ordered_at)
# --------------------------------------------------------------------------- #
class TestRankedCohort:
    async def test_first_cohort_month_is_the_min_cohort(self, orders_engine, planned) -> None:
        query = {"metrics": [_m("sum(orders.amount)")]}
        got = await _execute(orders_engine, _q(time_dimensions=[_td(COHORT)], **query), planned)
        want = await orders_engine.execute(_q(time_dimensions=[_td(_min(COHORT))], **query))
        assert _rows(got) == _rows(want)
        assert {month_key(r["cohort"]): _num(r["v"]) for r in got.data} == COHORT_SUM

    async def test_last_cohort_equals_max(self, orders_engine, planned) -> None:
        last = "last(orders.ordered_at, partition_by=orders.customer_id)"
        query = {"metrics": [_m("sum(orders.amount)")]}
        got = await _execute(orders_engine, _q(time_dimensions=[_td(last)], **query), planned)
        want = await orders_engine.execute(_q(time_dimensions=[_td(last.replace("last(", "max("))], **query))
        assert _rows(got) == _rows(want)
        assert _single(_rows(got)) == {"2024-02": 70.0, "2024-03": 140.0}

    @pytest.mark.parametrize("field", [
        f"max({COHORT}, partition_by=orders.customer_id)",
        f"date_add({COHORT}, 1, 'day')",
    ], ids=["nested-aggregate", "scalar-call"])
    async def test_nested_ranked_aggregation_is_skipped(self, orders_engine, planned, field: str) -> None:
        query = {"metrics": [_m("sum(orders.amount)")]}
        got = await _execute(orders_engine, _q(time_dimensions=[_td(field)], **query), planned)
        want = await orders_engine.execute(_q(time_dimensions=[_td(_min(field))], **query))
        assert _rows(got) == _rows(want)
        assert _single(_rows(got)) == COHORT_SUM

    async def test_ranked_cohort_ranks_another_ranked_aggregation(self, orders_engine, planned) -> None:
        query = {"metrics": [_m("last(orders.amount)")]}
        got = await _execute(orders_engine, _q(time_dimensions=[_td(COHORT)], **query), planned)
        want = await orders_engine.execute(_q(time_dimensions=[_td(_min(COHORT))], **query))
        got_v, want_v = _single(_rows(got)), _single(_rows(want))
        assert set(got_v) == set(want_v) == {"2024-01", "2024-02"}
        # Jan: c3's tied rows (25, 25), never c1's latest order 60; Feb: c2's two rows tie on the cohort key.
        assert got_v["2024-01"] == want_v["2024-01"] == 25.0
        assert got_v["2024-02"] in {30.0, 40.0}

    async def test_earlier_candidate_still_wins(self, orders_engine, planned) -> None:
        query = {"dimensions": [{"field": "orders.ordered_at", "alias": "at"}], "metrics": [_m("sum(orders.amount)")]}
        got = await _execute(orders_engine, _q(time_dimensions=[_td(COHORT)], **query), planned)
        want = await orders_engine.execute(_q(time_dimensions=[_td(_min(COHORT))], **query))
        assert _rows(got, width=10, keys=("at", "cohort")) == _rows(want, width=10, keys=("at", "cohort"))

    async def test_ranked_aggregate_operand_as_its_own_time_axis(self, orders_engine) -> None:
        field = ("last(max(orders.ordered_at, partition_by=[orders.customer_id, orders.ordered_at]), "
                 "partition_by=orders.customer_id)")
        query = _q(time_dimensions=[_td(field)], metrics=[_m("sum(orders.amount)")])
        with pytest.raises(TimeAxisError):
            await orders_engine.execute(query, dry_run=True)


@pytest.mark.parametrize("backend", BACKENDS)
async def test_no_candidate_left_after_the_skip(backend: str) -> None:
    """A second temporal column and no declared default leave ``orders`` no default time dimension."""
    datasets = [
        ds.model_copy(update={"fields": [*ds.fields, DatasetField(name="booked_on", expression="order_date",
                                                                  datatype=DataType.DATE)]})
        if ds.name == "orders" else ds
        for ds in _tpch_datasets()
    ]
    query = _q(time_dimensions=[_td(ORDER_COHORT, "year")], metrics=[_m("count(orders.*)")])
    async with _tpch_engine(backend, datasets=datasets) as engine:
        with pytest.raises(ValueError, match="requires a ranking time field"):
            await engine.execute(query, dry_run=True)


# --------------------------------------------------------------------------- #
# Kernel construction
# --------------------------------------------------------------------------- #
_ORDERED_AT = FieldKey(path=("orders",), leaf="ordered_at")
_NON_ROW_KEYS = {
    "aggregate": AggregateKey(source=_ORDERED_AT, agg="first"),
    "nested-aggregate": TimeTruncKey(source=AggregateKey(source=_ORDERED_AT, agg="min"),
                                     granularity=TimeGranularity.MONTH),
    "transform": TransformKey(op="time_shift", input=_ORDERED_AT, args=(Decimal(1),)),
}


class TestKernelRankingKey:
    @pytest.mark.parametrize("key", list(_NON_ROW_KEYS))
    def test_ranked_kernel_refuses_a_non_row_ranking_key(self, key: str) -> None:
        with pytest.raises(ValidationError):
            RankedProducerKernel(agg="first", ranking_time_key=_NON_ROW_KEYS[key])

    @pytest.mark.parametrize("key", list(_NON_ROW_KEYS))
    def test_trailing_window_kernel_refuses_a_non_row_ranking_key(self, key: str) -> None:
        with pytest.raises(ValidationError):
            TrailingWindowProducerKernel(
                window_raw="90d", window_parts=[(90, "d")], window_granularity=TimeGranularity.DAY,
                bucket_slot_id="s0", ranking_time_key=_NON_ROW_KEYS[key],
            )

    def test_row_level_ranking_keys_are_accepted(self) -> None:
        RankedProducerKernel(agg="first", ranking_time_key=_ORDERED_AT)
        TrailingWindowProducerKernel(
            window_raw="90d", window_parts=[(90, "d")], window_granularity=TimeGranularity.DAY,
            bucket_slot_id="s0", ranking_time_key=_ORDERED_AT,
        )
