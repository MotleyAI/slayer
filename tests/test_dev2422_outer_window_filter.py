"""A re-aggregation's outer aggregation accepts ``window=`` and ``FILTER (WHERE …)``; both compose on every aggregation.

Spec: queries/partitioned-aggregates › Re-aggregation consumes attached operands as datasets;
aggregations/trailing-window › A trailing window over an aggregate reads its operand's cells;
aggregations/functional-form › An aggregation accepts a FILTER clause. Fixture: ``tests/_dev2422_fixtures.py``.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import date
from typing import Any

import pytest

from slayer.core.enums import TimeGranularity
from slayer.core.errors import AggregationFilterError, ReaggregationError, TimeAxisError
from slayer.core.keys import ArithmeticKey, FieldKey, LiteralKey, TimeTruncKey
from slayer.core.query import OrderItem, QueryMetric, SlayerQuery, TimeDimension
from slayer.core.window_duration import parse_window_duration
from slayer.engine.compile.shift import windowed_frame
from slayer.engine.plan import plan_query
from slayer.ir.bound import bound_filter_from_key
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.ir.planned import AssociationProducerKernel, PlannedQuery, TrailingWindowProducerKernel
from slayer.ir.source_bundle import ResolvedSourceBundle

from tests._dev2422_fixtures import (
    APR,
    BACKENDS,
    CITY,
    CR,
    CRM,
    DATE,
    FEB,
    JAN,
    JUN,
    MAR,
    MAY,
    REGION,
    assert_cells,
    by_region,
    by_region_month,
    cells,
    cities_dataset,
    m,
    make_engine,
    month_col,
    month_td,
    num,
    orders_dataset,
    orders_q,
    per_month,
    per_region,
    region_month,
)

W = f"sum({CRM}, window='3m')"
#: sum(CRM, window='3m') — equal to the row-level sum(amount, window='3m').
W_3M = cells({"North": {JAN: 10.0, FEB: 65.0, MAR: 72.0}, "South": {JAN: 40.0, MAR: 140.0, APR: 101.0}})
#: sum(amount) per (region, month).
MONTH_TOTAL = cells({"North": {JAN: 10.0, FEB: 55.0, MAR: 7.0}, "South": {JAN: 40.0, MAR: 100.0, APR: 1.0}})
RM = f"[{REGION}, {DATE}]"


@pytest.fixture(params=BACKENDS)
async def engine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    async for e in make_engine(request):
        yield e


def _plan(query: SlayerQuery) -> PlannedQuery:
    bundle = ResolvedSourceBundle(dialect="duckdb", population=orders_dataset(), referenced_datasets=[cities_dataset()])
    return plan_query(query=query, bundle=bundle)


def _outer_producers(pq: PlannedQuery) -> list:
    """Top-level attaches that re-aggregate a nested carrier."""
    return [a for a in pq.regroup_attach_plans if a.producer_plan.regroup_attach_plans]


def _spine(*metrics: QueryMetric) -> SlayerQuery:
    return SlayerQuery.model_validate({"metrics": [x.model_dump(exclude_none=True) for x in metrics], "time_dimensions": [
        {"field": "time_spine.timestamp", "granularity": "month", "date_range": ["2024-01-01", "2024-06-30"]}]})


async def test_the_fixture_reads_its_operand_cells(engine: SlayerQueryEngine) -> None:
    crm = await engine.execute(orders_q(dimensions=[CITY, REGION], time_dimensions=month_td(), metrics=[m(CRM)]))
    tkey = month_col(crm)
    assert {(r[CITY], r[REGION], str(r[tkey])[:7]): num(r["v"]) for r in crm.data} == {
        ("Alpha", "North", JAN): 10.0, ("Alpha", "North", FEB): 50.0, ("Beta", "North", FEB): 5.0,
        ("Alpha", "South", JAN): 40.0, ("Gamma", "South", MAR): 100.0, ("Beta", "North", MAR): 7.0,
        ("Alpha", "South", APR): 1.0}
    cr = await engine.execute(orders_q(dimensions=[CITY, REGION], metrics=[m(CR)]))
    assert {(r[CITY], r[REGION]): num(r["v"]) for r in cr.data} == {
        ("Alpha", "North"): 60.0, ("Beta", "North"): 12.0, ("Alpha", "South"): 41.0, ("Gamma", "South"): 100.0}


# --------------------------------------------------------------------------- #
# Outer window
# --------------------------------------------------------------------------- #
class TestOuterWindowOverCells:
    async def test_reducers_read_the_interval_cells(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(by_region_month(
            m(W), m(f"avg({CRM}, window='3m')", "a"), m(f"count({CRM}, window='3m')", "c"),
            m("sum(orders.amount, window='3m')", "row")))
        assert_cells(region_month(resp), W_3M)
        assert_cells(region_month(resp, "row"), W_3M)
        assert_cells(region_month(resp, "a"), cells({
            "North": {JAN: 10.0, FEB: 65.0 / 3, MAR: 18.0}, "South": {JAN: 40.0, MAR: 70.0, APR: 50.5}}))
        assert_cells(region_month(resp, "c"), cells({
            "North": {JAN: 1, FEB: 3, MAR: 4}, "South": {JAN: 1, MAR: 2, APR: 2}}))


class TestCellWindowTime:
    """Also aggregations/trailing-window › Cell window time is the bucket start; › A one-month window over
    monthly cells is the cell's own bucket."""

    async def test_a_cells_window_time_is_its_bucket_start(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(by_region_month(
            m(f"sum({CRM}, window='90d')"), m(f"sum({CRM}, window='1m')", "one"),
            m(f"sum(orders.amount, partition_by={RM})", "total"), m("sum(orders.amount, window='90d')", "row")))
        assert_cells(region_month(resp), cells({
            "North": {JAN: 10.0, FEB: 65.0, MAR: 62.0}, "South": {JAN: 40.0, MAR: 100.0, APR: 101.0}}))
        assert region_month(resp, "row")[("North", MAR)] == pytest.approx(72.0)
        assert_cells(region_month(resp, "one"), MONTH_TOTAL)
        assert_cells(region_month(resp, "total"), MONTH_TOTAL)


class TestFrameBoundsSelectOutputBuckets:
    """A frame bound selects the visible buckets; the window still reads the earlier cells, as over a stage."""

    async def test_a_date_range_keeps_the_earlier_interval_cells(self, engine: SlayerQueryEngine) -> None:
        march = [TimeDimension(field=DATE, granularity=TimeGranularity.MONTH, date_range=["2024-03-01", "2024-03-31"])]
        resp = await engine.execute(orders_q(dimensions=[REGION], time_dimensions=march, metrics=[
            m(W), m(f"sum({CRM}, window='90d')", "w90"), m("sum(orders.amount, window='3m')", "row")]))
        w3 = cells({"North": {MAR: 72.0}, "South": {MAR: 140.0}})
        assert_cells(region_month(resp), w3)
        assert_cells(region_month(resp, "row"), w3)
        assert_cells(region_month(resp, "w90"), cells({"North": {MAR: 62.0}, "South": {MAR: 100.0}}))

    @pytest.mark.parametrize(("window", "bucket", "lower"), [
        ("3m", TimeGranularity.MONTH, date(2023, 12, 1)), ("90d", TimeGranularity.MONTH, date(2023, 12, 1)),
        ("1m", TimeGranularity.DAY, date(2024, 2, 15)), ("1y2w", TimeGranularity.MONTH, date(2023, 2, 1)),
    ])
    def test_the_lower_bound_moves_back_over_the_window_and_the_upper_stays(
        self, window: str, bucket: TimeGranularity, lower: date,
    ) -> None:
        at = FieldKey(path=(), leaf="ordered_at")
        frame = windowed_frame(
            filters=[bound_filter_from_key(ArithmeticKey(op="and", operands=(
                ArithmeticKey(op=">=", operands=(at, LiteralKey(value=date(2024, 3, 15)))),
                ArithmeticKey(op="<", operands=(at, LiteralKey(value=date(2024, 4, 1)))),
                ArithmeticKey(op="=", operands=(FieldKey(path=(), leaf="city"), LiteralKey(value="Beta"))))))],
            n_date_range=1, axis=TimeTruncKey(source=at, granularity=bucket), date_axis=True,
            window_parts=parse_window_duration(window),
        )
        assert frame.n_frame == 3
        assert [bf.value_key for bf in frame.filters[:2]] == [
            ArithmeticKey(op=">=", operands=(at, LiteralKey(value=lower))),
            ArithmeticKey(op="<", operands=(at, LiteralKey(value=date(2024, 4, 1))))]
        assert frame.filters[2].value_key == ArithmeticKey(
            op="=", operands=(FieldKey(path=(), leaf="city"), LiteralKey(value="Beta")))

    async def test_a_frame_bound_conjoined_with_a_row_predicate(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(by_region_month(
            m(W), m("sum(orders.amount, window='3m')", "row"),
            filters=[f"{DATE} >= '2024-03-01' and {CITY} = 'Beta'"]))
        want = cells({"North": {MAR: 12.0}})
        assert_cells(region_month(resp), want)
        assert_cells(region_month(resp, "row"), want)


async def test_the_outer_aggregation_equals_the_same_aggregation_over_a_stage(engine: SlayerQueryEngine) -> None:
    exprs = {"w3": "sum({x}, window='3m')", "w90": "sum({x}, window='90d')",
             "fa": "sum({x}) FILTER (WHERE {city} = 'Alpha')"}
    inner = {"name": "s1", "population": "orders", "dimensions": [REGION, CITY],
             "time_dimensions": [{"field": DATE, "granularity": "month"}],
             "metrics": [{"metric": "sum(orders.amount)", "alias": "total"}]}
    outer = {"population": "s1", "dimensions": ["s1.region"],
             "time_dimensions": [{"field": "s1.ordered_at", "granularity": "month"}],
             "metrics": [{"metric": e.format(x="s1.total", city="s1.city"), "alias": k} for k, e in exprs.items()]}
    staged = await engine.execute([inner, outer])
    direct = await engine.execute(by_region_month(*(m(e.format(x=CRM, city=CITY), k) for k, e in exprs.items())))
    tkey = month_col(staged)
    for k in exprs:
        want = {(r["s1.region"], str(r[tkey])[:7]): num(r[k]) for r in staged.data}
        assert_cells(region_month(direct, k), want)


class TestOuterWindowAssociation:
    EXPR = f"sum(sum(orders.amount, partition_by=[{CITY}, {DATE}]), window='3m')"

    async def test_an_unattributable_dimension_associates_the_interval_cells(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(by_region_month(m(self.EXPR)))
        assert_cells(region_month(resp), cells({
            "North": {JAN: 50.0, FEB: 105.0, MAR: 112.0}, "South": {JAN: 50.0, MAR: 150.0, APR: 101.0}}))

    async def test_error_mode_refuses_the_dimension(self, engine: SlayerQueryEngine) -> None:
        query = by_region_month(m(self.EXPR), to_many_handling="error")
        with pytest.raises(ReaggregationError, match="region"):
            await engine.execute(query)


class TestOuterWindowTimeAxis:
    async def test_an_operand_without_the_bucket_is_a_time_axis_error(self, engine: SlayerQueryEngine) -> None:
        query = orders_q(time_dimensions=month_td(),
                         metrics=[m(f"sum(sum(orders.amount, partition_by={CITY}), window='3m')")])
        with pytest.raises(TimeAxisError, match=r"(?s)ordered_at.*partition_by|partition_by.*ordered_at"):
            await engine.execute(query)

    async def test_no_time_dimension_fails_as_a_windowed_row_aggregation(self, engine: SlayerQueryEngine) -> None:
        row_query = by_region(m("sum(orders.amount, window='3m')"))
        query = by_region(m(f"sum({CR}, window='3m')"))
        with pytest.raises(TimeAxisError) as row_ei:
            await engine.execute(row_query)
        with pytest.raises(TimeAxisError) as ei:
            await engine.execute(query)
        assert ei.value.summary == row_ei.value.summary


class TestWindowedOuterKeepsTheBucket:
    async def test_an_explicit_outer_partition_keeps_the_bucket(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(by_region_month(m(f"sum({CRM}, window='3m', partition_by={REGION})")))
        assert_cells(region_month(resp), W_3M)

    async def test_an_ungrained_parameter_is_typed_at_the_windowed_grain(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(by_region_month(m(f"weighted_avg({CRM}, weight=sum(orders.amount), window='3m')")))
        assert_cells(region_month(resp), cells({
            "North": {JAN: 10.0, FEB: 3125.0 / 120, MAR: 3174.0 / 127},
            "South": {JAN: 40.0, MAR: 11600.0 / 140, APR: 10001.0 / 101}}))


def test_a_windowed_outer_reads_the_carriers_cells() -> None:
    """The windowed outer de-duplicates carrier cells exactly as the unwindowed one; it never re-joins raw rows."""
    [plain] = _outer_producers(_plan(by_region_month(m(f"sum({CRM})"))))
    [windowed] = _outer_producers(_plan(by_region_month(m(W))))
    assert isinstance(plain.kernel, AssociationProducerKernel)
    assert isinstance(windowed.kernel, TrailingWindowProducerKernel)
    assert windowed.kernel.association is not None
    assert set(windowed.kernel.association.entity_keys) == set(plain.kernel.entity_keys)
    assert windowed.kernel.endpoints is not None
    assert len(windowed.producer_plan.regroup_attach_plans) == 1


# --------------------------------------------------------------------------- #
# Outer FILTER
# --------------------------------------------------------------------------- #
async def test_outer_filter_aggregates_the_passing_cells(engine: SlayerQueryEngine) -> None:
    exprs = {
        "a": f"sum({CR}) FILTER (WHERE {CITY} = 'Alpha')",
        "b": f"avg({CR}) FILTER (WHERE {CITY} <> 'Gamma')",
        "c": f"count({CR}) FILTER (WHERE {CITY} = 'Beta')",
        "d": f"sum({CR}) FILTER (WHERE {CITY} = 'Beta')",
        "e": f"sum({CR}) FILTER (WHERE cities.country = 'UK')",
        "f": f"dsum({CR}) FILTER (WHERE {CITY} = 'Alpha')",
        # the excluded Gamma cell's weight never reaches the denominator: South 41, not 82 / 3
        "g": f"weighted_avg({CR}, weight=count(orders.id, partition_by=[{CITY}, {REGION}])) "
             f"FILTER (WHERE {CITY} <> 'Gamma')",
    }
    resp = await engine.execute(by_region(*(m(e, k) for k, e in exprs.items())))
    want = {"a": (60, 41), "b": (36, 41), "c": (1, 0), "d": (12, None), "e": (60, 141), "f": (60, 41),
            "g": (pytest.approx(204.0 / 5), 41)}
    for k, (north, south) in want.items():
        assert per_region(resp, k) == {"North": north, "South": south}, k


class TestFilteredAndUnfilteredStayDistinct:
    EXPRS = (f"sum({CR})", f"sum({CR}) FILTER (WHERE {CITY} = 'Alpha')", f"sum({CR}) FILTER (WHERE {CITY} = 'Beta')")
    WANT = ({"North": 72.0, "South": 141.0}, {"North": 60.0, "South": 41.0}, {"North": 12.0, "South": None})

    @pytest.mark.parametrize("named", [False, True], ids=["unnamed", "named"])
    async def test_each_outer_aggregation_keeps_its_value(self, engine: SlayerQueryEngine, named: bool) -> None:
        metrics = [m(e, f"v{i}") if named else QueryMetric(metric=e) for i, e in enumerate(self.EXPRS)]
        query = by_region(*metrics)
        resp = await engine.execute(query)
        cols = [c for c in resp.columns if c != REGION]
        assert len(cols) == 3, resp.columns
        if named:
            assert [per_region(resp, f"v{i}") for i in range(3)] == list(self.WANT)
        else:
            assert sorted((per_region(resp, c) for c in cols), key=repr) == sorted(self.WANT, key=repr)
        assert len(_outer_producers(_plan(query))) == 3

    async def test_windowed_and_filtered_cells_stay_apart(self, engine: SlayerQueryEngine) -> None:
        alpha = f"FILTER (WHERE {CITY} = 'Alpha')"
        query = by_region_month(m(W, "w"), m(f"sum({CRM})", "s"), m(f"sum({CRM}) {alpha}", "fa"), m(f"{W} {alpha}", "wa"))
        resp = await engine.execute(query)
        assert_cells(region_month(resp, "w"), W_3M)
        assert_cells(region_month(resp, "s"), MONTH_TOTAL)
        assert_cells(region_month(resp, "fa"), cells({
            "North": {JAN: 10.0, FEB: 50.0, MAR: None}, "South": {JAN: 40.0, MAR: None, APR: 1.0}}))
        assert_cells(region_month(resp, "wa"), cells({
            "North": {JAN: 10.0, FEB: 60.0, MAR: 60.0}, "South": {JAN: 40.0, MAR: 40.0, APR: 1.0}}))
        assert len(_outer_producers(_plan(query))) == 4


class TestUndeterminedFilterCondition:
    @pytest.mark.parametrize(("expr", "column", "grain"), [
        (f"sum(sum(orders.amount, partition_by={CITY})) FILTER (WHERE {REGION} = 'North')", "region", ["city"]),
        (f"sum({CR}) FILTER (WHERE orders.big)", "big", ["city", "region"]),
    ], ids=["grain-column", "row-derived-field"])
    async def test_fails_naming_the_column_the_grain_and_the_remedy(
        self, engine: SlayerQueryEngine, expr: str, column: str, grain: list[str],
    ) -> None:
        query = by_region(m(expr))
        with pytest.raises(AggregationFilterError) as ei:
            await engine.execute(query)
        msg = str(ei.value)
        assert column in msg
        assert "operand grain" in msg
        assert all(k in msg for k in grain), msg
        assert "partition_by" in msg

    async def test_an_aggregate_inside_the_condition_stays_refused(self, engine: SlayerQueryEngine) -> None:
        query = by_region(m(f"sum({CR}) FILTER (WHERE {CR} > 0)"))
        with pytest.raises(AggregationFilterError, match="row-level condition"):
            await engine.execute(query)

    async def test_a_derived_field_over_grain_members_filters(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(by_region(m(f"sum({CR}) FILTER (WHERE orders.is_alpha)")))
        assert per_region(resp) == {"North": 60.0, "South": 41.0}


async def test_outer_filter_and_window_together(engine: SlayerQueryEngine) -> None:
    beta = f"FILTER (WHERE {CITY} = 'Beta')"
    resp = await engine.execute(by_region_month(
        m(f"count({CRM}, window='1m') {beta}", "c"), m(f"sum({CRM}, window='1m') {beta}", "s"),
        m(f"dsum({CRM}, window='3m') FILTER (WHERE {CITY} = 'Alpha')", "d")))
    assert_cells(region_month(resp, "c"), cells({"North": {JAN: 0, FEB: 1, MAR: 1}, "South": {JAN: 0, MAR: 0, APR: 0}}))
    assert_cells(region_month(resp, "s"), cells({
        "North": {JAN: None, FEB: 5.0, MAR: 7.0}, "South": {JAN: None, MAR: None, APR: None}}))
    assert_cells(region_month(resp, "d"), cells({
        "North": {JAN: 10.0, FEB: 60.0, MAR: 60.0}, "South": {JAN: 40.0, MAR: 40.0, APR: 1.0}}))


def test_retired_pins_no_longer_refuse_the_combination() -> None:
    query = by_region_month(m(f"sum({CR}, window='90d')"))
    with pytest.raises(TimeAxisError):
        _plan(query)
    _plan(by_region(m(f"sum({CR}) FILTER (WHERE {CITY} = 'Alpha')")))


# --------------------------------------------------------------------------- #
# Every position
# --------------------------------------------------------------------------- #
class TestWindowedOuterInEveryPosition:
    async def test_measure_filter(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(by_region_month(m(W), filters=[f"{W} > 70"]))
        assert_cells(region_month(resp), {k: W_3M[k] for k in [("North", MAR), ("South", MAR), ("South", APR)]})

    async def test_order_key(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(by_region_month(m(W), order=[OrderItem(field=W, direction="desc")]))
        assert [num(r["v"]) for r in resp.data] == [140.0, 101.0, 72.0, 65.0, 40.0, 10.0]

    async def test_arithmetic(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(by_region_month(m(f"{W} - sum(orders.amount)")))
        assert_cells(region_month(resp), cells({
            "North": {JAN: 0.0, FEB: 10.0, MAR: 65.0}, "South": {JAN: 0.0, MAR: 40.0, APR: 100.0}}))

    async def test_transform_input(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(by_region_month(m(f"cumsum({W})")))
        assert_cells(region_month(resp), cells({
            "North": {JAN: 10.0, FEB: 75.0, MAR: 147.0}, "South": {JAN: 40.0, MAR: 180.0, APR: 281.0}}))

    async def test_transform_input_reading_its_operands_own_rows(self, engine: SlayerQueryEngine) -> None:
        # A condition on a joined column makes the operand supply its own rows; the transform's cells are theirs.
        resp = await engine.execute(by_region_month(m(f"cumsum({W} FILTER (WHERE cities.country = 'UK'))")))
        assert_cells(region_month(resp), cells({
            "North": {JAN: 10.0, FEB: 70.0, MAR: 130.0}, "South": {JAN: 40.0, MAR: 180.0, APR: 281.0}}))

    async def test_source_of_a_further_reaggregation(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(orders_q(time_dimensions=month_td(), metrics=[
            m(f"max(sum({CRM}, window='3m', partition_by={RM}))")]))
        assert per_month(resp) == {JAN: 40.0, FEB: 65.0, MAR: 140.0, APR: 101.0}

    async def test_parameter(self, engine: SlayerQueryEngine) -> None:
        # (region, month) totals weighted by their W: Jan 10·10 + 40·40, Mar 7·72 + 100·140
        expr = (f"weighted_avg(sum(orders.amount, partition_by={RM}), "
                f"weight=sum({CRM}, window='3m', partition_by={RM}))")
        resp = await engine.execute(orders_q(time_dimensions=month_td(), metrics=[m(expr)]))
        got = per_month(resp)
        assert set(got) == {JAN, FEB, MAR, APR}
        assert got[JAN] == pytest.approx(1700.0 / 50)
        assert got[FEB] == pytest.approx(55.0)
        assert got[MAR] == pytest.approx(14504.0 / 212)
        assert got[APR] == pytest.approx(1.0)

    async def test_computed_dimension(self, engine: SlayerQueryEngine) -> None:
        band = f"CASE WHEN sum({CRM}, window='3m', partition_by={RM}) > 70 THEN 'hi' ELSE 'lo' END"
        resp = await engine.execute(orders_q(
            dimensions=[{"field": band, "alias": "band"}], time_dimensions=month_td(),
            metrics=[m("sum(orders.amount)")]))
        tkey = month_col(resp)
        got = {(r["band"], str(r[tkey])[:7]): num(r["v"]) for r in resp.data}
        assert got == {("lo", JAN): 50.0, ("lo", FEB): 55.0, ("hi", MAR): 107.0, ("hi", APR): 1.0}


# --------------------------------------------------------------------------- #
# first / last over an aggregate
# --------------------------------------------------------------------------- #
async def test_first_and_last_pick_among_passing_and_interval_cells(engine: SlayerQueryEngine) -> None:
    resp = await engine.execute(by_region_month(
        m(f"last({CRM}, partition_by={REGION}) FILTER (WHERE {CITY} = 'Alpha')", "la"),
        m(f"last({CRM}, partition_by={REGION})", "l"),
        m(f"first({CRM}, partition_by={REGION}) FILTER (WHERE {CITY} = 'Beta')", "fb"),
        m(f"first(sum(orders.amount, partition_by={RM}), window='3m')", "fw")))

    def per_region_every_month(north: Any, south: Any) -> dict:
        return cells({"North": dict.fromkeys((JAN, FEB, MAR), north), "South": dict.fromkeys((JAN, MAR, APR), south)})

    assert_cells(region_month(resp, "la"), per_region_every_month(50.0, 1.0))
    assert_cells(region_month(resp, "l"), per_region_every_month(7.0, 1.0))
    assert_cells(region_month(resp, "fb"), per_region_every_month(5.0, None))
    assert_cells(region_month(resp, "fw"), cells({
        "North": {JAN: 10.0, FEB: 10.0, MAR: 10.0}, "South": {JAN: 40.0, MAR: 40.0, APR: 100.0}}))


@pytest.mark.parametrize("named", [False, True], ids=["unnamed", "named"])
def test_filtered_and_unfiltered_picks_build_distinct_producers(named: bool) -> None:
    exprs = (f"last({CRM}, partition_by={REGION}) FILTER (WHERE {CITY} = 'Alpha')", f"last({CRM}, partition_by={REGION})",
             f"last({CRM}, partition_by={REGION}) FILTER (WHERE {CITY} = 'Beta')")
    metrics = [m(e, f"v{i}") if named else QueryMetric(metric=e) for i, e in enumerate(exprs)]
    assert len(_outer_producers(_plan(by_region_month(*metrics)))) == 3


# --------------------------------------------------------------------------- #
# Spine-backed operand
# --------------------------------------------------------------------------- #
async def test_outer_window_over_a_spine_backed_operand(engine: SlayerQueryEngine) -> None:
    operand = f"sum(orders.amount, partition_by=[{REGION}, time_spine.timestamp])"
    resp = await engine.execute(_spine(
        m(f"count({operand}, window='1m')", "c1"), m(f"sum({operand}, window='1m')", "s1"),
        m(f"count({operand}, window='3m')", "c3"), m(f"sum({operand}, window='3m')", "s3")))
    assert per_month(resp, "c1") == {JAN: 2, FEB: 1, MAR: 2, APR: 1, MAY: 0, JUN: 0}
    assert per_month(resp, "s1") == {JAN: 50.0, FEB: 55.0, MAR: 107.0, APR: 1.0, MAY: None, JUN: None}
    assert per_month(resp, "c3") == {JAN: 2, FEB: 3, MAR: 5, APR: 4, MAY: 3, JUN: 1}
    assert per_month(resp, "s3") == {JAN: 50.0, FEB: 105.0, MAR: 212.0, APR: 163.0, MAY: 108.0, JUN: 1.0}


async def test_a_spine_date_range_keeps_the_earlier_interval_cells(engine: SlayerQueryEngine) -> None:
    operand = f"sum(orders.amount, partition_by=[{REGION}, time_spine.timestamp])"
    resp = await engine.execute(SlayerQuery.model_validate({
        "metrics": [{"metric": f"sum({operand}, window='3m')", "alias": "s3"}],
        "time_dimensions": [
            {"field": "time_spine.timestamp", "granularity": "month", "date_range": ["2024-03-01", "2024-06-30"]}]}))
    assert per_month(resp, "s3") == {MAR: 212.0, APR: 163.0, MAY: 108.0, JUN: 1.0}


# --------------------------------------------------------------------------- #
# window= and FILTER over rows (aggregations/functional-form)
# --------------------------------------------------------------------------- #
class TestWindowedFilterOverRows:
    async def test_a_windowed_last_picks_the_latest_passing_row(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(by_region_month(
            m(f"last(orders.amount, window='3m') FILTER (WHERE {CITY} = 'Alpha')"),
            m("last(orders.amount, window='3m')", "u")))
        assert_cells(region_month(resp), cells({
            "North": {JAN: 10.0, FEB: 30.0, MAR: 30.0}, "South": {JAN: 40.0, MAR: 40.0, APR: 1.0}}))
        assert_cells(region_month(resp, "u"), cells({
            "North": {JAN: 10.0, FEB: 5.0, MAR: 7.0}, "South": {JAN: 40.0, MAR: 100.0, APR: 1.0}}))

    async def test_a_windowed_star_count_over_a_joined_condition(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(by_region_month(m("count(orders.*, window='3m') FILTER (WHERE cities.country = 'UK')")))
        assert_cells(region_month(resp), cells({"North": {JAN: 1, FEB: 3, MAR: 3}, "South": {JAN: 1, MAR: 2, APR: 2}}))
