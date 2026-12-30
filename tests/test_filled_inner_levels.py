"""Finer inner time buckets and filled inner levels of a re-aggregation, on SQLite and DuckDB.

Specs: queries/partitioned-aggregates › An inner level may be a finer time bucket, › A filled inner level crosses
its fill set with the other keys' tuples; queries/time-spine › A filled spine member.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import datetime

import pytest
import pytest_asyncio

from slayer.core.enums import DataType
from slayer.core.errors import PartitionKeyError, TimeSpineError, UnknownFunctionError
from slayer.core.models import Aggregation, DatasetMetric
from slayer.core.query import SlayerQuery
from slayer.engine.compile import stages
from slayer.engine.query_engine import SlayerQueryEngine

from tests._dev2015_fixtures import (
    BACKENDS,
    ORDERS_ROWS,
    calendar_dataset,
    orders_dataset,
    spine_datasets,
    spine_engine,
    spine_tables,
    spine_td,
)
from tests._module_engines import MODULE_LOOP, checked
from tests._relative_grain_fixtures import (
    DAY,
    FILL_CUSTOMERS,
    FILLED_DAY,
    JAN_BOUNDS,
    MONTH,
    MONTH_TD,
    OD,
    R,
    SPINE_DAY,
    by_months,
    by_regions,
    cells,
    query,
    refused,
    seed_datasets,
)
from tests._time_points_fixtures import PinnedClock

SHARED = pytest_asyncio.fixture(scope="module", loop_scope="module", params=BACKENDS)
TOTAL = Aggregation(name="total", expression="SUM({value})")
ZERO_FILLED = f"avg(coalesce(sum(orders.amount, partition_by=plus({FILL_CUSTOMERS})), 0))"
JAN_ORDERS = "orders.order_date in '2025-01'"
JAN_CALENDAR = "calendar.date in '2025-01'"


def _with_total() -> list:
    orders = orders_dataset()
    orders.aggregations = [TOTAL]
    return [orders if d.name == "orders" else d for d in seed_datasets()]


@SHARED
async def engine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    """The spine seed plus ``calendar``: orders (c1, 01-10, 100), (c2, 01-20, 50), (c1, 02-05, 70); c3 in E."""
    async with checked(spine_engine(request.param, datasets=_with_total())) as eng:
        yield eng


@SHARED
async def null_key(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    """The spine seed with the added order (4, NULL customer, 2025-01-15, 30)."""
    tables = spine_tables(orders_rows=[*ORDERS_ROWS, (4, None, "2025-01-15", 30.0)])
    async with checked(spine_engine(request.param, tables=tables, datasets=seed_datasets())) as eng:
        yield eng


@SHARED
async def stamped(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    """The spine seed with TIMESTAMP order dates at noon."""
    rows = [(i, c, f"{d} 12:00:00", a) for i, c, d, a in ORDERS_ROWS]
    tables = spine_tables(orders_rows=rows, date_type="TIMESTAMP")
    datasets = [*spine_datasets(date_type=DataType.DATETIME), calendar_dataset()]
    async with checked(spine_engine(request.param, tables=tables, datasets=datasets)) as eng:
        yield eng


@SHARED
async def saved_fill(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    """The spine seed with ``orders.zero_filled``: the customers fill saved on ``orders``."""
    orders = orders_dataset()
    orders.metrics = [DatasetMetric(
        name="zero_filled", expression="avg(coalesce(sum(amount, partition_by=plus(fill(customer_id, customers.id))), 0))")]
    datasets = [orders if d.name == "orders" else d for d in seed_datasets()]
    async with checked(spine_engine(request.param, datasets=datasets)) as eng:
        yield eng


# --------------------------------------------------------------------------- #
# An inner level may be a finer time bucket
# --------------------------------------------------------------------------- #
@MODULE_LOOP
class TestFinerInnerBuckets:
    async def test_average_daily_revenue_per_month(self, engine) -> None:
        rel = await by_months(engine, f"avg(sum(orders.amount, partition_by=plus({DAY})))")
        absolute = await by_months(engine, f"avg(sum(orders.amount, partition_by=[{MONTH}, {DAY}]))")
        assert rel == absolute == {"2025-01": 75.0, "2025-02": 70.0}

    @pytest.mark.parametrize("position", ["measure", "filter", "order", "dimension", "transform", "rank"])
    async def test_a_finer_bucket_outside_an_operand_stays_refused(self, engine, position: str) -> None:
        agg = f"sum(orders.amount, partition_by=[{MONTH}, {DAY}])"
        base = {"metrics": [{"metric": "sum(orders.amount)", "alias": "v0"}], "time_dimensions": [MONTH_TD]}
        q = {
            "measure": {**base, "metrics": [{"metric": agg, "alias": "v0"}]},
            "filter": {**base, "filters": [f"{agg} > 0"]},
            "order": {**base, "order": [{"field": agg, "direction": "desc"}]},
            "dimension": {**base, "dimensions": [{"field": agg, "alias": "d"}]},
            "transform": {**base, "metrics": [{"metric": f"cumsum({agg})", "alias": "v0"}]},
            "rank": {**base, "metrics": [{"metric": f"rank({agg}, direction='desc')", "alias": "v0"}]},
        }[position]
        err = await refused(engine, SlayerQuery.model_validate(q), error=PartitionKeyError)
        assert "date_trunc('day'" in str(err)


# --------------------------------------------------------------------------- #
# Fills from a value set
# --------------------------------------------------------------------------- #
@MODULE_LOOP
class TestFillFromValues:
    async def test_customers_without_orders_count_as_zero(self, engine) -> None:
        assert await by_months(engine, ZERO_FILLED) == {"2025-01": 50.0, "2025-02": 70 / 3}

    async def test_an_absolute_key_list_fills_alike(self, engine) -> None:
        absolute = f"avg(coalesce(sum(orders.amount, partition_by=[{MONTH}, {FILL_CUSTOMERS}]), 0))"
        assert await by_months(engine, absolute) == {"2025-01": 50.0, "2025-02": 70 / 3}

    async def test_weekdays_from_a_stage(self, engine) -> None:
        stage = SlayerQuery.model_validate({
            "name": "weekdays", "dimensions": ["calendar.date"],
            "filters": ["EXTRACT(DAYOFWEEK FROM calendar.date) <= 5", JAN_CALENDAR],
        })
        main = query(f"avg(coalesce(sum(orders.amount, partition_by=plus(fill({OD}, weekdays.date))), 0))",
                     dimensions=[R], filters=[JAN_ORDERS])
        resp = await engine.execute([stage, main])
        assert cells(resp, by=["region"]) == {"N": 100 / 23, "S": 50 / 23}

    async def test_a_filled_cell_takes_the_empty_value(self, engine, request: pytest.FixtureRequest) -> None:
        def over(inner: str) -> str:
            return inner.replace("KEYS", f"partition_by=plus({FILL_CUSTOMERS})")
        metrics = [
            over("avg(sum(orders.amount, KEYS))"),
            over("avg(count(orders.*, KEYS))"),
            over("avg(count_distinct(orders.id, KEYS))"),
            over("avg(total(orders.amount, KEYS))"),
            over("avg(avg(orders.amount, KEYS))"),
        ]
        want = {"2025-01": (75.0, 2 / 3, 2 / 3, 75.0, 75.0), "2025-02": (70.0, 1 / 3, 1 / 3, 70.0, 70.0)}
        # SQLite has no native lists, so no collect().
        if request.node.callspec.params["engine"] == "duckdb":
            metrics.append(over("count(collect(orders.amount, KEYS))"))
            want = {month: (*values, 3.0) for month, values in want.items()}
        assert await by_months(engine, *metrics) == want

    async def test_a_fill_never_adds_a_query_row(self, engine) -> None:
        assert set(await by_regions(engine, ZERO_FILLED)) == {"N", "S"}

    async def test_a_fill_leaves_its_siblings_alone(self, engine) -> None:
        got = await by_months(engine, ZERO_FILLED, "sum(orders.amount)", "count(orders.*)")
        assert got == {"2025-01": (50.0, 150.0, 2.0), "2025-02": (70 / 3, 70.0, 1.0)}

    async def test_a_fill_inside_a_stage(self, engine) -> None:
        stage = SlayerQuery.model_validate({
            "name": "monthly", "time_dimensions": [MONTH_TD], "metrics": [{"metric": ZERO_FILLED, "alias": "f"}],
        })
        resp = await engine.execute([stage, query("sum(monthly.f)", "count(monthly.*)", population="monthly")])
        assert cells(resp, by=[], n=2) == {(): (50 + 70 / 3, 2.0)}

    async def test_a_fill_beneath_a_transform_fills_its_operand(self, engine) -> None:
        got = await by_months(engine, f"avg(cumsum(count(orders.*, partition_by=plus({FILL_CUSTOMERS}))))")
        assert got == {"2025-01": 2 / 3, "2025-02": 1.0}

    async def test_several_filled_members_cross_all_their_fill_sets(self, engine) -> None:
        both = f"avg(coalesce(sum(orders.amount, partition_by=plus({FILL_CUSTOMERS}, {SPINE_DAY})), 0))"
        assert await by_regions(engine, both, filters=JAN_BOUNDS) == {"N": 100 / 93, "S": 50 / 93}

    async def test_a_time_bucket_key_buckets_its_fill_values(self, engine) -> None:
        week = f"avg(coalesce(sum(orders.amount, partition_by=plus(fill(date_trunc('week', {OD}), calendar.date))), 0))"
        assert await by_regions(engine, week, filters=[JAN_ORDERS, JAN_CALENDAR]) == {"N": 20.0, "S": 10.0}

    async def test_a_coarser_bucket_of_a_filled_column_is_derived_never_crossed(self, engine) -> None:
        days = f"avg(coalesce(sum(orders.amount, partition_by=plus(fill({DAY}, calendar.date))), 0))"
        assert await by_months(engine, days) == {"2025-01": 150 / 31, "2025-02": 70 / 28}

    async def test_a_filled_coarser_bucket_is_derived_from_a_filled_finer_one(self, engine) -> None:
        both = (f"avg(coalesce(sum(orders.amount, partition_by=plus(fill({DAY}, calendar.date), "
                f"fill({MONTH}, calendar.date))), 0))")
        got = await by_regions(engine, both, filters=["calendar.date < '2025-03-01'"])
        assert got == {"N": 170 / 59, "S": 50 / 59}

    async def test_a_filter_on_the_fill_dataset_restricts_the_fill_set(self, engine) -> None:
        got = await by_months(engine, ZERO_FILLED, filters=["customers.region != 'E'"])
        assert got == {"2025-01": 75.0, "2025-02": 35.0}

    async def test_a_filter_on_another_dataset_never_restricts_the_fill_set(self, engine) -> None:
        got = await by_months(engine, ZERO_FILLED, filters=["orders.amount > 60"])
        assert got == {"2025-01": 100 / 3, "2025-02": 70 / 3}

    @pytest.mark.parametrize("handling", [None, "error"])
    async def test_a_fill_is_the_same_under_every_to_many_handling_mode(self, engine, handling) -> None:
        extra = {} if handling is None else {"to_many_handling": handling}
        assert await by_months(engine, ZERO_FILLED, **extra) == {"2025-01": 50.0, "2025-02": 70 / 3}

    async def test_incomparable_fill_values_are_refused(self, engine) -> None:
        bad = "avg(sum(orders.amount, partition_by=plus(fill(orders.customer_id, calendar.date))))"
        err = await refused(engine, query(bad, time_dimensions=[MONTH_TD]))
        text = str(err).lower()
        assert DataType.INTEGER.value.lower() in text, text
        assert DataType.DATE.value.lower() in text, text

    @pytest.mark.parametrize("values", ["sum(orders.amount)", "orders.amount + 1"])
    async def test_a_fill_set_is_a_field(self, engine, values: str) -> None:
        bad = f"avg(sum(orders.amount, partition_by=plus(fill(orders.customer_id, {values}))))"
        err = await refused(engine, query(bad, time_dimensions=[MONTH_TD]), error=PartitionKeyError)
        assert "no field" in str(err)

    @pytest.mark.parametrize("member", [MONTH, "date_trunc('year', orders.order_date)"], ids=["same", "coarser"])
    async def test_a_fill_no_finer_than_its_consumer_is_refused(self, engine, member: str) -> None:
        bad = f"avg(sum(orders.amount, partition_by=plus(fill({member}, calendar.date))))"
        err = await refused(engine, query(bad, time_dimensions=[MONTH_TD]), error=PartitionKeyError)
        assert "population" in str(err)

    async def test_a_fill_no_finer_than_a_filled_consumer_is_refused(self, engine) -> None:
        bad = f"max(avg(sum(orders.amount, partition_by=[{FILL_CUSTOMERS}]), partition_by=[{FILL_CUSTOMERS}]))"
        err = await refused(engine, query(bad), error=PartitionKeyError)
        assert "population" in str(err)

    @pytest.mark.parametrize("position", ["measure", "rank", "metric"])
    async def test_a_fill_outside_an_inner_level_is_refused(self, engine, position: str) -> None:
        q = {
            "measure": query(f"sum(orders.amount, partition_by=[{FILL_CUSTOMERS}])", dimensions=["orders.customer_id"]),
            "rank": query("rank(sum(orders.amount), partition_by=[fill(orders.customer_id)], direction='desc')",
                          dimensions=["orders.customer_id"]),
            "metric": query("fill(orders.customer_id)", dimensions=["orders.customer_id"]),
        }[position]
        err = await refused(engine, q)
        assert not isinstance(err, UnknownFunctionError)
        remedy = getattr(err, "suggestion", None) or ""
        assert "fill(" in remedy, remedy
        assert "population" in remedy, remedy

    async def test_an_inner_level_filled_from_its_own_values(self, engine) -> None:
        own = "avg(coalesce(sum(orders.amount, partition_by=plus(fill(orders.customer_id))), 0))"
        assert await by_months(engine, own) == {"2025-01": 75.0, "2025-02": 35.0}

    async def test_an_expression_key_on_an_inner_level(self, engine) -> None:
        scaled = "avg(coalesce(sum(orders.amount, partition_by=plus(fill(orders.customer_id * 10))), 0))"
        assert await by_months(engine, scaled) == {"2025-01": 75.0, "2025-02": 35.0}
        aggregate = "count(orders.*, partition_by=[orders.customer_id])"
        bad = f"avg(sum(orders.amount, partition_by=plus(fill({aggregate}))))"
        err = await refused(engine, query(bad, time_dimensions=[MONTH_TD]))
        assert aggregate in str(err), err


@MODULE_LOOP
class TestSavedFill:
    async def test_a_saved_fill_reads_as_written_inline(self, saved_fill) -> None:
        assert await by_months(saved_fill, "orders.zero_filled") == await by_months(saved_fill, ZERO_FILLED)

    async def test_a_saved_fill_read_from_another_dataset_reads_as_written_inline(self, saved_fill) -> None:
        saved = await by_regions(saved_fill, "orders.zero_filled", population="customers")
        assert saved == await by_regions(saved_fill, ZERO_FILLED, population="customers")

    async def test_a_home_rooted_fill_keeps_its_member_in_the_grain(self, saved_fill, monkeypatch) -> None:
        rooted: list = []
        original = stages._HomeRooting._aggregate

        def recording(self, k):
            out = original(self, k)
            rooted.append(out)
            return out

        monkeypatch.setattr(stages._HomeRooting, "_aggregate", recording)
        await by_regions(saved_fill, ZERO_FILLED, population="customers")
        filled = [k for k in rooted if k.fills]
        assert filled
        assert all(f.member in k.partition_keys for k in filled for f in k.fills)


@MODULE_LOOP
class TestFillKeys:
    async def test_a_fact_row_with_a_null_key_keeps_its_own_cell(self, null_key) -> None:
        assert await by_months(null_key, ZERO_FILLED) == {"2025-01": 180 / 4, "2025-02": 70 / 3}

    @pytest.mark.parametrize("zone", [None, "America/New_York", "Asia/Tokyo"])
    async def test_matching_a_timestamp_key_with_date_values(self, stamped, zone) -> None:
        keys = f"partition_by=plus(fill({DAY}, calendar.date))"
        avg_sum = f"avg(coalesce(sum(orders.amount, {keys}), 0))"
        avg_count = f"avg(count(orders.*, {keys}))"
        extra = {} if zone is None else {"time_zone": zone}
        got = await by_regions(stamped, avg_sum, avg_count, filters=[JAN_ORDERS, JAN_CALENDAR], **extra)
        assert got == {"N": (100 / 31, 1 / 31), "S": (50 / 31, 1 / 31)}


# --------------------------------------------------------------------------- #
# A filled spine member
# --------------------------------------------------------------------------- #
@MODULE_LOOP
class TestFilledSpineMember:
    async def test_average_daily_revenue_per_region_empty_days_as_zero(self, engine) -> None:
        unfilled = f"avg(sum(orders.amount, partition_by=plus({SPINE_DAY})))"
        got = await by_regions(engine, f"avg({FILLED_DAY})", unfilled, filters=JAN_BOUNDS)
        assert got == {"N": (100 / 31, 100.0), "S": (50 / 31, 50.0)}

    @pytest.mark.parametrize("population", [None, "orders"])
    async def test_a_filled_spine_month_counts_each_months_orders(self, engine, population) -> None:
        months = "avg(coalesce(count(orders.*, partition_by=plus(date_trunc('month', time_spine.timestamp))), 0))"
        bounds = ["time_spine.timestamp >= '2025-01-01'", "time_spine.timestamp < '2025-04-01'"]
        extra = {} if population is None else {"population": population}
        resp = await engine.execute(query(months, filters=bounds, **extra))
        assert [r["v0"] for r in resp.data] == [pytest.approx(1.0)]

    async def test_an_except_of_a_spine_field_fills_nothing(self, engine) -> None:
        got = await by_regions(engine, "avg(sum(orders.amount, partition_by=except(time_spine.timestamp)))")
        assert got == await by_regions(engine, "avg(sum(orders.amount))")

    async def test_a_filled_spine_member_needs_a_lower_bound(self, engine) -> None:
        err = await refused(engine, query(f"avg({FILLED_DAY})", dimensions=[R]), error=TimeSpineError)
        assert "lower bound" in str(err)

    async def test_days_inside_a_spine_month(self, engine) -> None:
        resp = await engine.execute(query(f"avg({FILLED_DAY})", time_dimensions=[
            spine_td(granularity="month", date_range=["2025-01-01", "2025-03-31"])]))
        assert cells(resp, by=["time_spine.timestamp"]) == {"2025-01": 150 / 31, "2025-02": 70 / 28, "2025-03": 0.0}

    async def test_the_biggest_daily_drop(self, engine) -> None:
        lagged = (f"max(LAG({FILLED_DAY}) OVER (PARTITION BY except(time_spine.timestamp) ORDER BY {SPINE_DAY}) "
                  f"- {FILLED_DAY})")
        got = await by_regions(engine, f"max(-change({FILLED_DAY}))", lagged, filters=JAN_BOUNDS)
        assert got == {"N": (100.0, 100.0), "S": (50.0, 50.0)}

    async def test_a_lead_steps_onto_filled_days(self, engine) -> None:
        rise = (f"max(LEAD({FILLED_DAY}) OVER (PARTITION BY except(time_spine.timestamp) ORDER BY {SPINE_DAY}) "
                f"- {FILLED_DAY})")
        assert await by_regions(engine, rise, filters=JAN_BOUNDS) == {"N": 100.0, "S": 50.0}

    async def test_a_shift_over_a_filled_level_reaches_outside_the_bounds(self, engine) -> None:
        bounds = ["time_spine.timestamp >= '2025-01-11'", "time_spine.timestamp < '2025-02-01'"]
        got = await by_regions(engine, f"max(time_shift({FILLED_DAY}, -1))", filters=bounds)
        assert got == {"N": 100.0, "S": 50.0}

    async def test_a_streak_over_filled_days(self, engine) -> None:
        got = await by_regions(engine, f"max(consecutive_periods({FILLED_DAY} = 0))", filters=JAN_BOUNDS)
        assert got == {"N": 21.0, "S": 19.0}


@pytest.mark.parametrize("backend", BACKENDS)
async def test_the_upper_bound_defaults_to_the_current_bucket_at_the_filled_granularity(backend: str) -> None:
    clock = PinnedClock(datetime(2025, 2, 10, 12, 0, 0))
    async with spine_engine(backend, datasets=seed_datasets(), clock=clock) as eng:
        got = await by_regions(eng, f"avg({FILLED_DAY})", filters=["time_spine.timestamp >= '2025-02-01'"])
    assert got == {"N": 7.0}
