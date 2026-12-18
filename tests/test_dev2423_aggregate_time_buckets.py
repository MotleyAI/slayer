"""A time bucket takes its operand's phase; a time dimension over a grained aggregate is a dimension.

Executed on SQLite and DuckDB over ``tests/_dev1824_fixtures.py`` (specs: queries/time-dimensions,
queries/time-points, queries/date-functions).

Cohort = ``min(orders.ordered_at, partition_by=orders.customer_id)``: c1 → Jan 10, c2 → Feb 10, c3 → Jan 25.
Cohort Jan = c1 (10+20+60) + c3 (25+25) = 140; cohort Feb = c2 (40+30) = 70.
"""

from __future__ import annotations

from typing import Any, Optional

import pytest

from slayer.core.enums import DataType, TimeGranularity
from slayer.core.errors import (
    ComputedDimensionError,
    DistinctDimensionValuesError,
    TimeAxisError,
    TimeDimensionFieldError,
)
from slayer.core.keys import AggregateKey, FieldKey, Phase, TimeTruncKey, TransformKey, walk_value_keys
from slayer.core.query import SlayerQuery
from slayer.engine.compile import stages
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.ir.elaborated import ElaboratedStage
from tests._dev1824_fixtures import make_exec_engine, month_key
from tests._dev2000_fixtures import NY, TOKYO, default_datasets, field, orders_dataset as tz_orders_dataset, tz_engine
from tests._dev2015_fixtures import (
    JAN_MAR,
    orders_table as spine_orders_table,
    spine_engine,
    spine_tables,
    spine_td,
)
from tests._dev2015_fixtures import bucket_key as spine_bucket

COHORT = "min(orders.ordered_at, partition_by=orders.customer_id)"
COHORT_BUCKET = f"date_trunc('month', {COHORT})"
LATEST = "date_trunc('month', max(orders.ordered_at))"
COHORT_SUM = {"2024-01": 140.0, "2024-02": 70.0}


@pytest.fixture(params=["sqlite", "duckdb"])
async def engine(request):
    async for e in make_exec_engine(request):
        yield e


def _q(**kw: Any) -> SlayerQuery:
    return SlayerQuery.model_validate({"population": "orders", **kw})


def _m(expression: str, alias: str = "v") -> dict[str, str]:
    return {"metric": expression, "alias": alias}


def _cohort_td(**extra: Any) -> dict[str, Any]:
    return {"field": COHORT, "granularity": "month", "alias": "cohort", **extra}


def _cohort(**kw: Any) -> SlayerQuery:
    kw.setdefault("metrics", [_m("sum(orders.amount)")])
    return _q(time_dimensions=[_cohort_td()], **kw)


def _num(value: Any) -> Optional[float]:
    return None if value is None else float(value)


def _by_month(resp: SlayerResponse, key: str = "cohort", value: str = "v") -> dict[Optional[str], Optional[float]]:
    out: dict[Optional[str], Optional[float]] = {}
    for row in resp.data:
        k = None if row[key] is None else month_key(row[key])
        assert k not in out, resp.data
        out[k] = _num(row[value])
    return out


def _only_bucket_column(resp: SlayerResponse, *, value: str = "v") -> str:
    [key] = [c for c in resp.columns if c != value]
    return key


async def _plan_fails(engine: SlayerQueryEngine, query: Any, error: type[Exception]) -> Exception:
    with pytest.raises(error) as info:
        await engine.execute(query, dry_run=True)
    return info.value


class TestBucketPhase:
    def test_bucket_of_an_aggregate_is_aggregate_phase(self) -> None:
        agg = AggregateKey(source=FieldKey(path=("orders",), leaf="ordered_at"), agg="max")
        assert TimeTruncKey(source=agg, granularity=TimeGranularity.MONTH).phase == Phase.AGGREGATE

    def test_bucket_of_a_field_is_row_phase(self) -> None:
        col = FieldKey(path=("orders",), leaf="ordered_at")
        assert TimeTruncKey(source=col, granularity=TimeGranularity.MONTH).phase == Phase.ROW


class TestCohortDimension:
    async def test_cohort_month(self, engine) -> None:
        assert _by_month(await engine.execute(_cohort())) == COHORT_SUM

    async def test_cohort_month_as_a_computed_dimension(self, engine) -> None:
        resp = await engine.execute(_q(
            dimensions=[{"field": COHORT_BUCKET, "alias": "cohort"}], metrics=[_m("sum(orders.amount)")],
        ))
        assert _by_month(resp) == COHORT_SUM

    async def test_functional_form_equals_the_explicit_form(self, engine) -> None:
        functional = await engine.execute(_q(dimensions=[COHORT_BUCKET], metrics=[_m("sum(orders.amount)")]))
        explicit = await engine.execute(_q(
            time_dimensions=[{"field": COHORT, "granularity": "month"}], metrics=[_m("sum(orders.amount)")],
        ))
        assert functional.sql == explicit.sql
        assert functional.columns == explicit.columns
        assert _by_month(functional, _only_bucket_column(functional)) == COHORT_SUM
        assert _by_month(explicit, _only_bucket_column(explicit)) == COHORT_SUM

    async def test_bucket_of_an_attached_value_inside_an_expression_dimension(self, engine) -> None:
        resp = await engine.execute(_q(
            dimensions=[{"field": f"coalesce({COHORT_BUCKET}, orders.ordered_at)", "alias": "cohort"}],
            metrics=[_m("sum(orders.amount)")],
        ))
        assert _by_month(resp) == COHORT_SUM

    async def test_cohort_by_order_month(self, engine) -> None:
        resp = await engine.execute(_q(
            time_dimensions=[_cohort_td(), {"field": "orders.ordered_at", "granularity": "month", "alias": "om"}],
            metrics=[_m("sum(orders.amount)")],
        ))
        got = {(month_key(r["cohort"]), month_key(r["om"])): _num(r["v"]) for r in resp.data}
        assert got == {("2024-01", "2024-01"): 55.0, ("2024-01", "2024-03"): 85.0, ("2024-02", "2024-02"): 70.0}

    async def test_cumsum_steps_along_the_main_cohort_within_each_order_month(self, engine) -> None:
        resp = await engine.execute(_q(
            time_dimensions=[_cohort_td(), {"field": "orders.ordered_at", "granularity": "month", "alias": "om"}],
            main_time_dimension="cohort", metrics=[_m("cumsum(sum(orders.amount))")],
        ))
        got = {(month_key(r["cohort"]), month_key(r["om"])): _num(r["v"]) for r in resp.data}
        assert got == {("2024-01", "2024-01"): 55.0, ("2024-01", "2024-03"): 85.0, ("2024-02", "2024-02"): 70.0}

    async def test_cumsum_steps_along_the_main_cohort_within_one_order_year(self, engine) -> None:
        resp = await engine.execute(_q(
            time_dimensions=[_cohort_td(), {"field": "orders.ordered_at", "granularity": "year", "alias": "oy"}],
            main_time_dimension="cohort", metrics=[_m("cumsum(sum(orders.amount))")],
        ))
        assert _by_month(resp) == {"2024-01": 140.0, "2024-02": 210.0}


class TestCohortTypingErrors:
    async def test_ungrained_aggregate_in_a_granularity_call_is_a_typing_error(self, engine) -> None:
        query = _q(dimensions=["date_trunc('month', min(orders.ordered_at))"], metrics=[_m("sum(orders.amount)")])
        assert "partition_by=" in str(await _plan_fails(engine, query, ComputedDimensionError))

    async def test_ungrained_aggregate_in_a_time_dimension(self, engine) -> None:
        query = _q(time_dimensions=[{"field": "max(orders.ordered_at)", "granularity": "month", "alias": "latest"}],
                   metrics=[_m("sum(orders.amount)")])
        msg = str(await _plan_fails(engine, query, ComputedDimensionError))
        assert "partition_by=" in msg
        assert "latest" in msg

    async def test_aggregate_time_dimension_under_raw_rows_rejected(self, engine) -> None:
        query = _q(time_dimensions=[_cohort_td()], distinct_dimension_values=False)
        assert "cohort" in str(await _plan_fails(engine, query, DistinctDimensionValuesError))

    async def test_time_ordered_transform_as_its_own_axis(self, engine) -> None:
        query = _q(time_dimensions=[{"field": f"time_shift({COHORT}, 1)", "granularity": "month"}],
                   metrics=[_m("sum(orders.amount)")])
        err = await _plan_fails(engine, query, TimeAxisError)
        assert not isinstance(err, TimeDimensionFieldError), err


class TestCohortTimePositions:
    async def test_time_ordered_transforms_over_the_cohort_axis(self, engine) -> None:
        resp = await engine.execute(_cohort(metrics=[
            _m("cumsum(sum(orders.amount))", "cs"), _m("change(sum(orders.amount))", "ch"),
            _m("time_shift(sum(orders.amount), -1)", "ts"),
        ]))
        assert _by_month(resp, value="cs") == {"2024-01": 140.0, "2024-02": 210.0}
        assert _by_month(resp, value="ch") == {"2024-01": None, "2024-02": -70.0}
        assert _by_month(resp, value="ts") == {"2024-01": None, "2024-02": 140.0}

    async def test_rolling_window_over_the_cohort_axis(self, engine) -> None:
        resp = await engine.execute(_cohort(metrics=[_m("sum(orders.amount, window='3m')")]))
        assert _by_month(resp) == {"2024-01": 140.0, "2024-02": 210.0}

    async def test_date_range_on_the_cohort(self, engine) -> None:
        resp = await engine.execute(_q(
            time_dimensions=[_cohort_td(date_range=["2024-01-01", "2024-01-31"])], metrics=[_m("sum(orders.amount)")],
        ))
        assert _by_month(resp) == {"2024-01": 140.0}

    @pytest.mark.parametrize("snap, expected", [
        (False, COHORT_SUM),
        (True, {"2024-01": 140.0}),
    ], ids=["unsnapped", "whole-periods"])
    async def test_whole_periods_on_the_cohort(self, engine, snap: bool, expected: dict) -> None:
        resp = await engine.execute(_q(
            time_dimensions=[_cohort_td(date_range=["2024-01-05", "2024-02-20"])], whole_periods_only=snap,
            metrics=[_m("sum(orders.amount)")],
        ))
        assert _by_month(resp) == expected

    async def test_cohort_bucket_in_a_filter(self, engine) -> None:
        resp = await engine.execute(_cohort(filters=[f"{COHORT_BUCKET} >= '2024-02-01'"]))
        assert _by_month(resp) == {"2024-02": 70.0}

    async def test_cohort_bucket_in_a_filter_and_an_order_key(self, engine) -> None:
        resp = await engine.execute(_cohort(
            filters=[f"{COHORT_BUCKET} >= '2024-01-01'"], order=[{"field": COHORT_BUCKET, "direction": "desc"}],
        ))
        assert [month_key(r["cohort"]) for r in resp.data] == ["2024-02", "2024-01"]
        assert _by_month(resp) == COHORT_SUM

    async def test_order_by_a_projected_bucket_of_a_grained_aggregate(self, engine) -> None:
        resp = await engine.execute(_cohort(order=[{"field": COHORT_BUCKET, "direction": "desc"}]))
        assert [month_key(r["cohort"]) for r in resp.data] == ["2024-02", "2024-01"]

    async def test_ranking_by_an_explicit_key_per_cohort(self, engine) -> None:
        resp = await engine.execute(_cohort(metrics=[_m("last(orders.amount, orders.ordered_at)")]))
        assert _by_month(resp) == {"2024-01": 60.0, "2024-02": 30.0}

    async def test_default_ranking_key_the_ranked_home_does_not_determine(self, engine) -> None:
        # The cohort is no candidate for the customers home: the key falls back to customers' own time field.
        default = await engine.execute(_cohort(metrics=[_m("last(customers.spend)")]))
        explicit = await engine.execute(_cohort(metrics=[_m("last(customers.spend, customers.signup_at)")]))
        assert _by_month(default) == _by_month(explicit) == {"2024-01": 50.0, "2024-02": 200.0}

    async def test_count_distinct_cohort_months(self, engine) -> None:
        resp = await engine.execute(_q(metrics=[_m(f"count_distinct({COHORT_BUCKET})")]))
        assert [_num(r["v"]) for r in resp.data] == [2.0]


class TestCohortStages:
    def _inner(self) -> SlayerQuery:
        return SlayerQuery.model_validate({
            "name": "s1", "population": "orders", "time_dimensions": [_cohort_td()],
            "metrics": [_m("sum(orders.amount)", "rev")],
        })

    def _outer(self, field_: str, granularity: str) -> SlayerQuery:
        return SlayerQuery.model_validate({
            "population": "s1", "time_dimensions": [{"field": field_, "granularity": granularity, "alias": "t"}],
            "metrics": [_m("sum(s1.rev)")],
        })

    async def test_downstream_stage_rebuckets_the_cohort_at_year(self, engine) -> None:
        resp = await engine.execute([self._inner(), self._outer("s1.cohort", "year")])
        assert {str(r["t"])[:4]: _num(r["v"]) for r in resp.data} == {"2024": 210.0}

    async def test_downstream_stage_rejects_a_finer_rebucket(self, engine) -> None:
        msg = str(await _plan_fails(engine, [self._inner(), self._outer("s1.cohort", "day")], TimeDimensionFieldError))
        assert "month" in msg
        assert "day" in msg


class TestValuePickingKeepsTheBucket:
    def _inner(self) -> SlayerQuery:
        return SlayerQuery.model_validate({
            "name": "s1", "population": "orders", "dimensions": ["orders.customer_id"],
            "time_dimensions": [{"field": "orders.ordered_at", "granularity": "month"}],
            "metrics": [_m("sum(orders.amount)", "rev")],
        })

    def _outer(self, granularity: str) -> SlayerQuery:
        return SlayerQuery.model_validate({
            "population": "s1", "metrics": [_m("sum(s1.rev)")],
            "time_dimensions": [{"field": "min(s1.ordered_at, partition_by=s1.customer_id)",
                                 "granularity": granularity, "alias": "t"}],
        })

    async def test_coarser_rebucket_executes(self, engine) -> None:
        resp = await engine.execute([self._inner(), self._outer("year")])
        assert {str(r["t"])[:4]: _num(r["v"]) for r in resp.data} == {"2024": 210.0}

    async def test_finer_rebucket_rejected(self, engine) -> None:
        msg = str(await _plan_fails(engine, [self._inner(), self._outer("day")], TimeDimensionFieldError))
        assert "month" in msg
        assert "day" in msg

    async def test_partition_key_bucket_is_not_the_value_bucket(self, engine) -> None:
        inner = SlayerQuery.model_validate({
            "name": "s1", "population": "orders", "dimensions": ["orders.ordered_at"],
            "time_dimensions": [{"field": "orders.ordered_at", "granularity": "month", "alias": "m"}],
            "metrics": [_m("sum(orders.amount)", "rev")],
        })
        outer = SlayerQuery.model_validate({
            "population": "s1", "metrics": [_m("sum(s1.rev)")],
            "time_dimensions": [{"field": "min(s1.ordered_at, partition_by=s1.m)", "granularity": "day", "alias": "t"}],
        })
        resp = await engine.execute([inner, outer])
        assert sum(_num(r["v"]) or 0 for r in resp.data) == 210.0


class TestBucketOfAnAggregate:
    async def test_as_a_measure(self, engine) -> None:
        resp = await engine.execute(_q(dimensions=["orders.region"], metrics=[_m(LATEST)]))
        got = {r["orders.region"]: month_key(r["v"]) for r in resp.data}
        assert got == {"North": "2024-02", "South": "2024-03", None: "2024-03"}

    async def test_same_bucket_as_a_row_value(self, engine) -> None:
        measure = await engine.execute(_q(dimensions=["orders.region"], metrics=[_m(LATEST)]))
        rows = await engine.execute(_q(dimensions=["orders.id", {"field": "date_trunc('month', orders.ordered_at)",
                                                                 "alias": "b"}]))
        row_bucket = {month_key(r["b"]): r["b"] for r in rows.data}
        for r in measure.data:
            assert r["v"] == row_bucket[month_key(r["v"])]

    async def test_in_arithmetic(self, engine) -> None:
        span = "date_diff('month', date_trunc('month', min(orders.ordered_at)), " + LATEST + ")"
        resp = await engine.execute(_q(dimensions=["orders.region"], metrics=[_m(span)]))
        assert {r["orders.region"]: _num(r["v"]) for r in resp.data} == {"North": 1.0, "South": 2.0, None: 0.0}

    async def test_as_a_measure_filter(self, engine) -> None:
        resp = await engine.execute(_q(
            dimensions=["orders.region"], metrics=[_m("sum(orders.amount)")], filters=[f"{LATEST} >= '2024-03-01'"],
        ))
        assert {r["orders.region"]: _num(r["v"]) for r in resp.data} == {"South": 50.0, None: 60.0}

    async def test_as_an_order_key(self, engine) -> None:
        resp = await engine.execute(_q(
            dimensions=["orders.region"], metrics=[_m("sum(orders.amount)")],
            order=[{"field": LATEST, "direction": "desc"}],
        ))
        regions = [r["orders.region"] for r in resp.data]
        assert set(regions[:2]) == {"South", None}
        assert regions[2] == "North"


def _months(resp: SlayerResponse, key: str, *more: str) -> dict:
    return {(tuple(r[k] for k in (key, *more)) if more else r[key]): month_key(r["v"]) for r in resp.data}


class TestBucketOfACombinedAnswer:
    """A bucket whose aggregate is answered by a joined producer stages after it, as ``year(…)`` does."""

    async def test_aggregate_of_a_to_one_dataset(self, engine) -> None:
        resp = await engine.execute(_q(dimensions=["orders.region"],
                                       metrics=[_m("date_trunc('month', max(customers.signup_at))")]))
        assert _months(resp, "orders.region") == {"North": "2024-02", "South": "2024-03", None: "2024-01"}

    async def test_aggregate_of_a_child_dataset(self, engine) -> None:
        resp = await engine.execute(SlayerQuery.model_validate({
            "population": "customers", "dimensions": ["customers.tier"],
            "metrics": [_m("date_trunc('month', max(orders.ordered_at))")]}))
        assert _months(resp, "customers.tier") == {"gold": "2024-03", "silver": "2024-02"}

    async def test_buckets_of_two_homes_in_one_measure(self, engine) -> None:
        span = "date_diff('month', date_trunc('month', max(customers.signup_at)), " + LATEST + ")"
        resp = await engine.execute(_q(dimensions=["orders.region"], metrics=[_m(span)]))
        assert {r["orders.region"]: _num(r["v"]) for r in resp.data} == {"North": 0.0, "South": 0.0, None: 2.0}

    async def test_partitioned_aggregate(self, engine) -> None:
        resp = await engine.execute(_q(
            dimensions=["orders.region", "orders.channel"],
            metrics=[_m("date_trunc('month', max(orders.ordered_at, partition_by=orders.region))")]))
        assert _months(resp, "orders.region", "orders.channel") == {
            ("North", "web"): "2024-02", ("North", "app"): "2024-02",
            ("South", "web"): "2024-03", ("South", "app"): "2024-03", (None, "web"): "2024-03"}

    async def test_ranked_aggregate(self, engine) -> None:
        resp = await engine.execute(_q(dimensions=["orders.region"],
                                       metrics=[_m("date_trunc('month', last(orders.ordered_at, orders.ordered_at))")]))
        assert _months(resp, "orders.region") == {"North": "2024-02", "South": "2024-03", None: "2024-03"}

    async def test_as_a_measure_filter(self, engine) -> None:
        resp = await engine.execute(_q(
            dimensions=["orders.region"], metrics=[_m("sum(orders.amount)")],
            filters=["date_trunc('month', max(customers.signup_at)) >= '2024-02-01'"]))
        assert {r["orders.region"]: _num(r["v"]) for r in resp.data} == {"North": 100.0, "South": 50.0}

    @pytest.mark.parametrize("order_key", [COHORT_BUCKET, f"month({COHORT})"])
    async def test_order_key_over_the_projected_cohort_value(self, engine, order_key: str) -> None:
        resp = await engine.execute(_q(
            dimensions=["orders.customer_id"],
            time_dimensions=[{"field": COHORT, "granularity": "year", "alias": "cy"}],
            metrics=[_m("sum(orders.amount)")], order=[{"field": order_key, "direction": "desc"}]))
        assert resp.data[0]["orders.customer_id"] == 2
        assert {r["orders.customer_id"] for r in resp.data[1:]} == {1, 3}


class TestCohortBesideTheSpine:
    #: Customer 1 first orders in January (100, then 70 in February); customer 2 in February (50).
    @pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
    async def test_cells(self, backend: str) -> None:
        rows = [(1, 1, "2025-01-10", 100.0), (2, 2, "2025-02-20", 50.0), (3, 1, "2025-02-05", 70.0)]
        tables = [spine_orders_table(rows) if t.name == "orders" else t for t in spine_tables()]
        async with spine_engine(backend, tables=tables) as eng:
            resp = await eng.execute(SlayerQuery.model_validate({
                "time_dimensions": [spine_td(date_range=JAN_MAR)],
                "dimensions": [{"field": "date_trunc('month', min(orders.order_date, "
                                         "partition_by=orders.customer_id))", "alias": "cohort"}],
                "metrics": [_m("sum(orders.amount)", "o")],
            }))
        got = {(spine_bucket(r["time_spine.timestamp"]), spine_bucket(r["cohort"])): _num(r["o"]) for r in resp.data}
        assert got == {
            ("2025-01", "2025-01"): 100.0, ("2025-01", "2025-02"): None,
            ("2025-02", "2025-01"): 70.0, ("2025-02", "2025-02"): 50.0,
            ("2025-03", "2025-01"): None, ("2025-03", "2025-02"): None,
        }


def _buyer_datasets() -> list:
    buyer = field("buyer", DataType.INTEGER, expression="CASE WHEN id IN (1, 3) THEN 1 ELSE 2 END")
    return default_datasets(tz_orders_dataset(extra_fields=[buyer]))


class TestCohortUnderATimeZone:
    #: Buyer 1 = orders 1, 3 (10 + 30), first at 2025-01-01 03:30 UTC; buyer 2 = orders 2, 4 (20 + 40), first at
    #: 2025-01-01 06:00 UTC. New York: Dec 31 22:30 and Jan 1 01:00; Tokyo: both Jan 1.
    @pytest.mark.parametrize("zone, expected", [
        (NY, {"2024-12": 40.0, "2025-01": 60.0}),
        (TOKYO, {"2025-01": 100.0}),
    ])
    @pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
    async def test_cohort_month_in_the_query_zone(self, backend: str, zone: str, expected: dict) -> None:
        async with tz_engine(backend, datasets=_buyer_datasets()) as eng:
            resp = await eng.execute(_q(
                time_zone=zone, metrics=[_m("sum(orders.amount)")],
                time_dimensions=[{"field": "min(orders.ordered_at, partition_by=orders.buyer)",
                                  "granularity": "month", "alias": "cohort"}],
            ))
        assert _by_month(resp) == expected

    @pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
    async def test_value_picking_aggregate_keeps_its_input_zone(self, backend: str) -> None:
        stage = {"name": "s1", "population": "orders", "time_zone": "UTC", "dimensions": ["orders.buyer"],
                 "time_dimensions": [{"field": "orders.ordered_at", "granularity": "month"}],
                 "metrics": [_m("sum(orders.amount)", "rev")]}
        final = {"population": "s1", "time_zone": NY, "metrics": [_m("sum(s1.rev)")],
                 "time_dimensions": [{"field": "min(s1.ordered_at, partition_by=s1.buyer)", "granularity": "year"}]}
        async with tz_engine(backend, datasets=_buyer_datasets()) as eng:
            with pytest.raises(TimeDimensionFieldError) as info:
                await eng.execute([stage, final], dry_run=True)
        msg = str(info.value)
        assert "UTC" in msg
        assert NY in msg


class TestActiveBucketInvariant:
    async def test_main_time_key_and_transform_axes_are_row_phase_grain_members(
        self, engine, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        routed_stages: list[Any] = []
        real = stages._emit_planned

        def spy(routed: Any) -> Any:
            if isinstance(routed.env, ElaboratedStage):
                routed_stages.append(routed.prebound)
            return real(routed)

        monkeypatch.setattr(stages, "_emit_planned", spy)
        await engine.execute(_cohort(metrics=[
            _m("sum(orders.amount, window='3m')", "w"), _m("cumsum(sum(orders.amount))", "cs"),
        ]))
        assert routed_stages
        axes_seen = False
        for prebound in routed_stages:
            grain = [dm.bound.value_key for dm in prebound.grain_declared_metrics]
            assert all(k.phase == Phase.ROW for k in grain), grain
            assert prebound.main_time_key in grain
            axes = [k.time_key for dm in prebound.declared_metrics for k in walk_value_keys(dm.bound.value_key)
                    if isinstance(k, TransformKey) and k.time_key is not None]
            axes_seen = axes_seen or bool(axes)
            assert all(axis in grain for axis in axes), (axes, grain)
        assert axes_seen
