"""Which rows each producer reads under a filter over attached constituents.

spec: queries/positions › Filter conjuncts stratify by position (same aggregate in field and measure
position, time-shifted measures); engine Principle 4 (one interned producer per key over the same rows).
Plan shape is read from the dry-run SQL's top-level ``_cm_`` producer CTEs.
"""

from __future__ import annotations

from typing import Any, Dict, List

import pytest

from slayer.core.query import QueryMetric, SlayerQuery

from tests._dev1739_fixtures import make_exec_engine as make_dev1739_engine
from tests._dev1835_fixtures import cte_aliases
from tests._dev1847_fixtures import make_exec_engine as make_dev1847_engine
from tests._dev1997_fixtures import (
    ABOVE_REGION_AVG,
    DOUBLE_ABOVE_CUSTOMER_AVG,
    KEPT_DOUBLE_ABOVE_CUSTOMER_AVG,
    S,
    SHIFT,
    approx,
    assert_same_as_oracle,
    cell,
    month_td,
    q,
    run,
    table,
)

REGION = "orders.region"
REGION_AVG = "avg(orders.amount, partition_by=orders.region)"
REGION_SUM = "sum(orders.amount, partition_by=orders.region)"
SPINE_MONTH = {"field": "time_spine.timestamp", "granularity": "month", "date_range": ["2024-01-01", "2024-03-31"]}


async def _producers(engine, dialect: str, **kw: Any) -> List[str]:
    """Top-level synthesized producer CTEs of the dry-run SQL."""
    dry = await engine.execute(q(**kw), dry_run=True)
    return cte_aliases(dry.sql, "_cm_", dialect=dialect)


@pytest.fixture(params=["sqlite", "duckdb"])
async def dialect_engine(request):
    async for engine in make_dev1739_engine(request):
        yield request.param, engine


class TestSameKeyInTwoPositions:
    async def test_filter_and_measure_read_different_rows(self, dialect_engine) -> None:
        # The filter compares with North's average over all ok rows (25); the measure averages the kept rows (35).
        dialect, engine = dialect_engine
        kw: Dict[str, Any] = dict(
            dimensions=[REGION, "orders.city"],
            metrics=[QueryMetric(metric=REGION_AVG, alias="ra"), S],
            filter=["orders.status = 'ok'", ABOVE_REGION_AVG],
        )
        got = table(await run(engine, **kw))
        assert {(r["orders.region"], r["orders.city"]): (r["ra"], r["s"]) for r in got} == {
            ("North", "CityB"): (35.0, 40.0), ("North", None): (35.0, 30.0),
        }
        assert len(await _producers(engine, dialect, **kw)) == 2

    async def test_dimension_and_filter_share_one_producer(self, dialect_engine) -> None:
        # Over status='ok' rows the region totals are North 100, South 25, NULL 60.
        dialect, engine = dialect_engine
        band = f"CASE WHEN {REGION_SUM} > 40 THEN 'hi' ELSE 'lo' END"
        kw: Dict[str, Any] = dict(
            dimensions=[REGION, {"field": band, "alias": "band"}],
            metrics=[QueryMetric(metric="count(orders.*)", alias="n")],
            filter=["orders.status = 'ok'", f"orders.amount * 2 > {REGION_SUM}"],
        )
        got = table(await run(engine, **kw))
        assert {(r["orders.region"], r["band"]): r["n"] for r in got} == {("South", "lo"): 1, (None, "hi"): 1}
        assert len(await _producers(engine, dialect, **kw)) == 1


class TestTimeShift:
    async def test_axis_free_constituent_keeps_its_in_frame_value(self, exec_engine) -> None:
        # Each customer's average spans every month: January's row 2 (2*20 > 30) is kept, row 1 is not.
        got = await assert_same_as_oracle(
            exec_engine, predicate=DOUBLE_ABOVE_CUSTOMER_AVG, kept=KEPT_DOUBLE_ABOVE_CUSTOMER_AVG,
            dimensions=[REGION], time_dimensions=month_td(), metrics=[S, SHIFT],
        )
        assert cell(got, orders__region="North", orders__ordered_at="2024-02")["prev"] == approx(20.0)

    async def test_bucket_grained_constituent_is_read_in_the_moved_frame(self, exec_engine) -> None:
        # January's North rows compare with January's average (15): row 2 (20) feeds February's shifted value.
        predicate = "orders.amount > avg(orders.amount, partition_by=[orders.region, orders.ordered_at])"
        got = table(await run(
            exec_engine, dimensions=[REGION], time_dimensions=month_td(), metrics=[S, SHIFT], filters=[predicate],
        ))
        assert {(r["orders.region"], r["orders.ordered_at"]): (r["s"], r["prev"]) for r in got} == {
            ("North", "2024-01"): (20.0, None), ("North", "2024-02"): (40.0, 20.0),
        }

    async def test_inferred_spine_windowed_and_shifted(self, exec_engine) -> None:
        # Unpartitioned window: a partitioned one is wrong on the spine until DEV-2527.
        kw: Dict[str, Any] = dict(
            population=None, dimensions=[REGION], time_dimensions=[SPINE_MONTH],
            metrics=[QueryMetric(metric="sum(orders.amount, window='90d')", alias="w"), SHIFT],
        )
        got = await assert_same_as_oracle(
            exec_engine, predicate=DOUBLE_ABOVE_CUSTOMER_AVG, kept=KEPT_DOUBLE_ABOVE_CUSTOMER_AVG, **kw,
        )
        north_feb = cell(got, orders__region="North", time_spine__timestamp="2024-02")
        assert (north_feb["w"], north_feb["prev"]) == (approx(90.0), approx(20.0))


def _stage(**kw: Any) -> SlayerQuery:
    return SlayerQuery(**kw)


class TestMultiStage:
    async def test_downstream_filter_over_upstream_columns(self, exec_engine) -> None:
        # Upstream keeps rows 1, 2, 4, 5, 6 (amount <= customer average); downstream region averages are then
        # North 20 and South 25, so rows 2, 4 and 5, 6 survive.
        upstream = _stage(
            name="ord", dimensions=["orders.id", "orders.region"],
            metrics=[QueryMetric(metric="sum(orders.amount)", alias="amt")],
            filters=["orders.amount <= avg(orders.amount, partition_by=orders.customer_id)"],
        )
        downstream = _stage(
            population="ord", dimensions=["ord.region"],
            metrics=[QueryMetric(metric="count(ord.*)", alias="n"), QueryMetric(metric="sum(ord.amt)", alias="s"),
                     QueryMetric(metric="sum(ord.amt, partition_by=[])", alias="grand")],
            filters=["ord.amt >= avg(ord.amt, partition_by=ord.region)"],
        )
        got = table(await exec_engine.execute([upstream, downstream]))
        assert {r["ord.region"]: (r["n"], r["s"], r["grand"]) for r in got} == {
            "North": (2, 50.0, 100.0), "South": (2, 50.0, 100.0),
        }

    async def test_downstream_filter_over_a_spine_stage(self, exec_engine) -> None:
        # Spine stage amounts: North Jan 30 / Feb 70 / Mar NULL — only North's February exceeds its average (50).
        upstream = _stage(
            name="sp", dimensions=["orders.region"], time_dimensions=[SPINE_MONTH],
            metrics=[QueryMetric(metric="sum(orders.amount)", alias="amt")],
        )
        downstream = _stage(
            population="sp", dimensions=["sp.region"],
            metrics=[QueryMetric(metric="count(sp.*)", alias="n"), QueryMetric(metric="sum(sp.amt)", alias="s"),
                     QueryMetric(metric="sum(sp.amt, partition_by=[])", alias="grand")],
            filters=["sp.amt > avg(sp.amt, partition_by=sp.region)"],
        )
        got = table(await exec_engine.execute([upstream, downstream]))
        assert got == [{"sp.region": "North", "n": 1, "s": 70.0, "grand": 70.0}]


@pytest.fixture(params=["sqlite", "duckdb"])
async def dev1847_engine(request):
    async for engine in make_dev1847_engine(request):
        yield engine


class TestFilterOnlyReaggregationBesideSiblingProducer:
    REAGG_FILTER = "sum(sum(corders.amount, partition_by=[corders.id, customers.id])) > 35"
    SIBLINGS = [QueryMetric(metric="sum(corders.amount)", alias="t"),
                QueryMetric(metric="sum(customers.corders.amount)", alias="t2")]

    async def test_reported_shape(self, dev1847_engine) -> None:
        # Customer totals c1 30 / c2 40 / c3 100 all exceed 20.
        got = table(await dev1847_engine.execute(SlayerQuery.model_validate(dict(
            population="customers", dimensions=["customers.id"], metrics=self.SIBLINGS[:1],
            filter=["sum(sum(corders.amount, partition_by=[corders.id, customers.id])) > 20"],
        ))))
        assert got == [{"customers.id": 1.0, "t": 30.0}, {"customers.id": 2.0, "t": 40.0},
                       {"customers.id": 3.0, "t": 100.0}]

    async def test_sibling_values_and_kept_rows(self, dev1847_engine) -> None:
        got = table(await dev1847_engine.execute(SlayerQuery.model_validate(dict(
            population="customers", dimensions=["customers.id"], metrics=self.SIBLINGS, filter=[self.REAGG_FILTER],
        ))))
        assert got == [
            {"customers.id": 2.0, "t": 40.0, "t2": 40.0},
            {"customers.id": 3.0, "t": 100.0, "t2": 100.0},
        ]

    async def test_with_a_filter_over_an_attached_value(self, dev1847_engine) -> None:
        # Only c3 sits in the largest region id (2).
        got = table(await dev1847_engine.execute(SlayerQuery.model_validate(dict(
            population="customers", dimensions=["customers.id"],
            metrics=[*self.SIBLINGS, QueryMetric(metric="sum(customers.corders.amount, partition_by=[])", alias="grand")],
            filter=[self.REAGG_FILTER, "customers.region_id = max(customers.region_id, partition_by=[])"],
        ))))
        assert got == [{"customers.id": 3.0, "t": 100.0, "t2": 100.0, "grand": 100.0}]
