"""Expression time dimensions in every time position, executed on SQLite and DuckDB (spec: queries/time-dimensions)."""

from __future__ import annotations

from datetime import datetime
from typing import Any

import pytest

from slayer.core.errors import (
    ComputedDimensionError,
    GranularityCallError,
    TimeDimensionFieldError,
    TimeLiteralError,
)
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._dev2119_fixtures import (
    BACKENDS,
    CREATED_MONTH_COUNT,
    EFF,
    EFF_MONTH_COUNT,
    EFF_MONTH_SUM,
    EFF_NAME,
    bucket,
    by_bucket,
    engine_for,
    m,
    num,
    q,
    td,
)
from tests._time_points_fixtures import PinnedClock

KEY = f"orders.{EFF_NAME}"
CAST_DAY = "CAST(orders.created_at AS DATE)"
MONTHLY_CAST_DAY = "CAST(monthly.created_at AS DATE)"
CAST_KEY = "orders.cast_created_at_as_date"
#: Months of ``EFF`` from February: plain sum, trailing-3-month sum, change vs the previous month.
FEB_APR_SUM = {"2025-02": 50.0, "2025-03": 100.0, "2025-04": 50.0}
FEB_APR_WINDOW = {"2025-02": 60.0, "2025-03": 160.0, "2025-04": 200.0}
FEB_APR_CHANGE = {"2025-02": 40.0, "2025-03": 50.0, "2025-04": -50.0}


@pytest.fixture(params=BACKENDS)
async def engine(request):
    async with engine_for(request.param) as e:
        yield e


async def _plan_fails(engine: SlayerQueryEngine, query: Any, error: type[Exception]) -> Exception:
    with pytest.raises(error) as ei:
        await engine.execute(query, dry_run=True)
    return ei.value


def _count(**kw: Any) -> SlayerQuery:
    return q(metrics=[m("count(orders.*)")], **kw)


def _rows(resp: SlayerResponse, *, key: str) -> set[tuple]:
    """Rows as ``(bucket, values...)`` with the bucket under ``key`` normalised."""
    return {(bucket(r[key]), *(num(r[c]) for c in resp.columns if c != key)) for r in resp.data}


class TestExpressionHomes:
    async def test_coalesced_timestamp_groups_by_month(self, engine) -> None:
        resp = await engine.execute(_count(time_dimensions=[td(EFF)]))
        assert by_bucket(resp, KEY, "v") == EFF_MONTH_COUNT

    async def test_cast_text_to_date(self, engine) -> None:
        resp = await engine.execute(_count(time_dimensions=[td("CAST(orders.created_txt AS DATE)")]))
        assert by_bucket(resp, "orders.cast_created_txt_as_date", "v") == CREATED_MONTH_COUNT

    async def test_cross_model_expression_over_a_to_one_hop(self, engine) -> None:
        resp = await engine.execute(_count(time_dimensions=[td("coalesce(customers.signup_ts, orders.created_at)")]))
        got = by_bucket(resp, "coalesce_customers_signup_ts_orders_created_at", "v")
        assert got == {"2024-11": 3, "2025-02": 2, "2025-03": 1}

    async def test_stage_scope_expression(self, engine) -> None:
        inner = SlayerQuery.model_validate({
            "name": "s1", "population": "orders", "dimensions": ["orders.id", "orders.shipped_at", "orders.created_at"],
            "metrics": [{"metric": "sum(orders.amount)", "alias": "rev"}],
        })
        outer = SlayerQuery.model_validate({
            "population": "s1", "time_dimensions": [td("coalesce(s1.shipped_at, s1.created_at)")],
            "metrics": [{"metric": "sum(s1.rev)", "alias": "v"}],
        })
        resp = await engine.execute([inner, outer])
        assert by_bucket(resp, f"s1.{EFF_NAME}", "v") == EFF_MONTH_SUM


class TestExpressionTyping:
    async def test_parent_and_child_leaf_homed_on_the_child(self, engine) -> None:
        query = SlayerQuery.model_validate({
            "population": "accounts", "metrics": [{"metric": "count(accounts.*)", "alias": "v"}],
            "time_dimensions": [td("coalesce(orders.shipped_at, accounts.signup_ts)", alias="t")],
        })
        resp = await engine.execute(query)
        assert by_bucket(resp, "t", "v") == {"2025-01": 1, "2025-02": 1, "2025-03": 2, "2025-04": 1, None: 1}
        assert any(getattr(w, "kind", None) == "associated" for w in resp.warnings or [])

    async def test_non_temporal_expression_rejected(self, engine) -> None:
        msg = str(await _plan_fails(engine, _count(time_dimensions=[td("upper(orders.status)")]), TimeDimensionFieldError))
        assert "upper_status" in msg or "upper(orders.status)" in msg
        assert "STRING" in msg.upper()

    async def test_undetermined_type_names_the_cast_remedy(self, engine) -> None:
        query = _count(time_dimensions=[td("CASE WHEN orders.status = 'paid' THEN NULL END")])
        msg = str(await _plan_fails(engine, query, TimeDimensionFieldError))
        assert "CAST" in msg

    async def test_grained_aggregate_buckets(self, engine) -> None:
        # Latest created_at per status: paid Feb 25, pending Feb 10, void Mar 15.
        resp = await engine.execute(_count(time_dimensions=[td("max(orders.created_at, partition_by=orders.status)",
                                                               alias="t")]))
        assert by_bucket(resp, "t", "v") == {"2025-02": 5, "2025-03": 1}

    async def test_ungrained_aggregate_rejected(self, engine) -> None:
        query = _count(time_dimensions=[td("max(orders.created_at)", alias="t")])
        msg = str(await _plan_fails(engine, query, ComputedDimensionError))
        assert "partition_by=" in msg
        assert "'t'" in msg


class TestTimePositions:
    async def test_date_range(self, engine) -> None:
        resp = await engine.execute(_count(time_dimensions=[td(EFF, date_range=["2025-01-01", "2025-03-31"])]))
        assert by_bucket(resp, KEY, "v") == {"2025-01": 1, "2025-02": 2, "2025-03": 2}

    async def test_timestamp_expression_takes_instant_bounds(self, engine) -> None:
        resp = await engine.execute(_count(time_dimensions=[td(EFF, date_range=["2025-01-07 09:30:00", "2025-02-28"])]))
        assert by_bucket(resp, KEY, "v") == {"2025-02": 2}

    async def test_date_expression_takes_date_bounds_whole_periods(self, engine) -> None:
        resp = await engine.execute(_count(
            time_dimensions=[td(CAST_DAY, date_range=["2025-01", "2025-02"])], whole_periods_only=True,
        ))
        assert by_bucket(resp, "orders.cast_created_at_as_date", "v") == {"2025-01": 2, "2025-02": 2}

    async def test_date_expression_rejects_a_sub_day_point(self, engine) -> None:
        query = _count(time_dimensions=[td(CAST_DAY, date_range=["2025-01-05 12:00:00", "2025-02-28"])])
        await _plan_fails(engine, query, TimeLiteralError)

    @pytest.mark.parametrize("dimension, key, snap, expected", [
        (CAST_DAY, CAST_KEY, False, {"2025-01": 1, "2025-02": 2}),
        (CAST_DAY, CAST_KEY, True, {"2025-01": 2, "2025-02": 2}),
        (EFF, KEY, False, {"2025-02": 2, "2025-03": 1}),
        (EFF, KEY, True, {"2025-01": 1, "2025-02": 2}),
    ], ids=["date", "date-snapped", "timestamp", "timestamp-snapped"])
    async def test_whole_periods_snap_explicit_bounds(self, engine, dimension: str, key: str, snap: bool,
                                                      expected: dict) -> None:
        resp = await engine.execute(_count(
            time_dimensions=[td(dimension, date_range=["2025-01-15", "2025-03-10"])], whole_periods_only=snap,
        ))
        assert by_bucket(resp, key, "v") == expected

    @pytest.mark.parametrize("dimension, key, expected", [
        (CAST_DAY, CAST_KEY, {"2025-01": 2, "2025-02": 2}),
        (EFF, KEY, {"2025-01": 1, "2025-02": 2}),
    ], ids=["date", "timestamp"])
    async def test_whole_periods_snap_mirrored_filter_bounds(self, engine, dimension: str, key: str,
                                                             expected: dict) -> None:
        resp = await engine.execute(_count(
            time_dimensions=[td(dimension)], whole_periods_only=True,
            filters=[f"'2025-01-15' <= {dimension}", f"{dimension} <= '2025-03-10'"],
        ))
        assert by_bucket(resp, key, "v") == expected

    @pytest.mark.parametrize("dimension, key, expected", [
        (CAST_DAY, CAST_KEY, {"2024-12": 1, "2025-01": 2, "2025-02": 2}),
        (EFF, KEY, {"2025-01": 1, "2025-02": 2}),
    ], ids=["date", "timestamp"])
    @pytest.mark.parametrize("backend", BACKENDS)
    async def test_whole_periods_synthesized_upper_bound(self, backend: str, dimension: str, key: str,
                                                         expected: dict) -> None:
        async with engine_for(backend, clock=PinnedClock(datetime(2025, 3, 10, 12, 0, 0))) as e:
            resp = await e.execute(_count(time_dimensions=[td(dimension)], whole_periods_only=True))
        assert by_bucket(resp, key, "v") == expected

    async def test_rolling_window_and_change_over_an_expression_axis(self, engine) -> None:
        resp = await engine.execute(q(
            time_dimensions=[td(EFF, date_range=["2025-02-01", "2025-04-30"])],
            metrics=[m("sum(orders.amount)", "s"), m("sum(orders.amount, window='3m')", "w"), m("change(sum(orders.amount))", "c")],
        ))
        assert by_bucket(resp, KEY, "s") == FEB_APR_SUM
        assert by_bucket(resp, KEY, "w") == FEB_APR_WINDOW
        assert by_bucket(resp, KEY, "c") == FEB_APR_CHANGE

    @pytest.mark.parametrize("bound", [f"{EFF} >= '2025-02'", f"date_trunc('month', {EFF}) >= '2025-02-01'"])
    async def test_filter_on_the_expression_is_a_frame_bound(self, engine, bound: str) -> None:
        resp = await engine.execute(q(time_dimensions=[td(EFF)], filters=[bound],
                                      metrics=[m("sum(orders.amount, window='3m')", "w")]))
        assert by_bucket(resp, KEY, "w") == FEB_APR_WINDOW

    @pytest.mark.parametrize("measures", [
        [m("count(orders.*)", "n"), m("sum(orders.amount)", "s")],
        [m("sum(orders.amount, window='3m')", "w"), m("change(sum(orders.amount))", "c"), m("cumsum(count(orders.*))", "k")],
        [m("last(orders.amount)", "l"), m("first(orders.amount)", "f")],
    ], ids=["plain", "time-ordered", "ranked"])
    async def test_equal_to_a_column_holding_the_per_row_values(self, engine, measures: list) -> None:
        by_expr = await engine.execute(q(time_dimensions=[td(EFF)], metrics=measures))
        by_col = await engine.execute(q(time_dimensions=[td("orders.eff")], metrics=measures))
        assert _rows(by_expr, key=KEY) == _rows(by_col, key="orders.eff")


class TestStageBuckets:
    def _inner(self) -> SlayerQuery:
        return SlayerQuery.model_validate({
            "name": "s1", "population": "orders", "time_dimensions": [td(EFF)],
            "metrics": [{"metric": "sum(orders.amount)", "alias": "rev"}],
        })

    def _outer(self, granularity: str) -> SlayerQuery:
        return SlayerQuery.model_validate({
            "population": "s1", "time_dimensions": [td(f"s1.{EFF_NAME}", granularity)],
            "metrics": [{"metric": "sum(s1.rev)", "alias": "v"}],
        })

    async def test_coarser_rebucket_sums_the_monthly_sums(self, engine) -> None:
        resp = await engine.execute([self._inner(), self._outer("year")])
        assert by_bucket(resp, f"s1.{EFF_NAME}", "v", width=4) == {"2025": 210.0}

    async def test_finer_rebucket_rejected(self, engine) -> None:
        msg = str(await _plan_fails(engine, [self._inner(), self._outer("day")], TimeDimensionFieldError))
        assert "month" in msg
        assert "day" in msg


class TestPerLeafRebucketing:
    def _monthly(self, dimension: str, granularity: str) -> SlayerQuery:
        return SlayerQuery.model_validate({
            "population": "monthly", "time_dimensions": [td(dimension, granularity)],
            "metrics": [{"metric": "sum(monthly.rev)", "alias": "v"}],
        })

    async def test_cast_of_a_month_bucketed_column_at_day_rejected(self, engine) -> None:
        msg = str(await _plan_fails(engine, self._monthly(MONTHLY_CAST_DAY, "day"), TimeDimensionFieldError))
        assert "created_at" in msg
        assert "month" in msg
        assert "day" in msg

    @pytest.mark.parametrize("granularity, width, expected", [
        ("month", 7, {"2024-12": 60.0, "2025-01": 30.0, "2025-02": 70.0, "2025-03": 50.0}),
        ("year", 4, {"2024": 60.0, "2025": 150.0}),
    ])
    async def test_same_and_coarser_granularities_bind(self, engine, granularity: str, width: int,
                                                       expected: dict) -> None:
        resp = await engine.execute(self._monthly(MONTHLY_CAST_DAY, granularity))
        assert by_bucket(resp, "monthly.cast_created_at_as_date", "v", width=width) == expected

    async def test_bucketed_leaf_beside_an_unbucketed_one_binds_the_rule(self, engine) -> None:
        query = self._monthly("coalesce(monthly.created_at, monthly.refunded_at)", "day")
        msg = str(await _plan_fails(engine, query, TimeDimensionFieldError))
        assert "created_at" in msg
        assert "month" in msg


class TestNamesAndKeys:
    async def test_unnamed_expression_key(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(_count(time_dimensions=[td(EFF)]))
        assert resp.columns == [KEY, "v"]

    async def test_named_expression_key_and_main_time_dimension(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(
            time_dimensions=[td("orders.created_at"), td(EFF, alias="effective_at")], main_time_dimension="effective_at",
            metrics=[m("cumsum(count(orders.*))")],
        ))
        assert set(resp.columns) == {"orders.created_at", "effective_at", "v"}
        got = {(bucket(r["orders.created_at"]), bucket(r["effective_at"])): num(r["v"])
               for r in resp.data}
        assert got == {
            ("2024-12", "2025-03"): 1, ("2025-01", "2025-01"): 1, ("2025-01", "2025-02"): 2,
            ("2025-02", "2025-02"): 1, ("2025-02", "2025-03"): 2, ("2025-03", "2025-04"): 1,
        }

    async def test_named_column_time_dimension(self, engine: SlayerQueryEngine) -> None:
        named = await engine.execute(_count(time_dimensions=[td("orders.created_at", alias="m")]))
        assert named.columns == ["m", "v"]
        assert by_bucket(named, "m", "v") == CREATED_MONTH_COUNT

    async def test_named_time_dimension_never_carries_the_granularity_suffix(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(_count(time_dimensions=[td(EFF, alias="em"), td(EFF, "year", alias="ey")]))
        assert set(resp.columns) == {"em", "ey", "v"}

    async def test_partition_by_a_time_dimension_name(self, engine) -> None:
        resp = await engine.execute(q(
            dimensions=["orders.region"], time_dimensions=[td(EFF, alias="effective_at")],
            metrics=[m("sum(orders.amount, partition_by=effective_at)")],
        ))
        got = by_bucket(resp, "effective_at", "v", by=["orders.region"])
        assert got == {("EU", "2025-01"): 10.0, ("EU", "2025-02"): 50.0, ("EU", "2025-04"): 50.0,
                       ("US", "2025-02"): 50.0, ("US", "2025-03"): 100.0}

    async def test_two_granularities_of_one_expression(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(_count(dimensions=[f"date_trunc('month', {EFF})", f"date_trunc('year', {EFF})"]))
        assert set(resp.columns) == {f"{KEY}.month", f"{KEY}.year", "v"}
        got = {(bucket(r[f"{KEY}.month"]), bucket(r[f"{KEY}.year"], width=4)): num(r["v"]) for r in resp.data}
        assert got == {(k, "2025"): v for k, v in EFF_MONTH_COUNT.items()}

    def test_equivalent_spellings_with_differing_label_rejected_at_construction(self) -> None:
        tds = [td(EFF, label="a"), td("COALESCE(shipped_at,created_at)", label="b")]
        with pytest.raises(ValueError, match="Conflicting"):
            _count(time_dimensions=tds)

    @pytest.mark.parametrize("extra", [{}, {"label": "a"}, {"alias": "effective_at"}])
    async def test_equivalent_spellings_with_agreeing_metadata_dedupe_at_binding(self, engine: SlayerQueryEngine, extra: dict) -> None:
        once = await engine.execute(_count(time_dimensions=[td(EFF, **extra)]))
        twice = await engine.execute(_count(time_dimensions=[td(EFF, **extra),
                                                             td("COALESCE(orders.shipped_at,orders.created_at)", **extra)]))
        assert twice.columns == once.columns
        assert sorted(map(str, twice.data)) == sorted(map(str, once.data))

    async def test_main_time_dimension_by_expression_name(self, engine) -> None:
        resp = await engine.execute(q(
            dimensions=["date_trunc('month', orders.created_at)"], time_dimensions=[td(EFF, alias="effective_at")],
            main_time_dimension="effective_at", metrics=[m("cumsum(count(orders.*))")],
        ))
        got = {(bucket(r["orders.created_at"]), bucket(r["effective_at"])): num(r["v"])
               for r in resp.data}
        assert got[("2025-01", "2025-02")] == 2
        assert got[("2025-02", "2025-03")] == 2


class TestOrderKey:
    async def test_order_by_a_projected_expression_bucket(self, engine) -> None:
        resp = await engine.execute(_count(
            dimensions=[f"date_trunc('month', {EFF})"], order=[{"field": f"date_trunc('month', {EFF})", "direction": "desc"}],
        ))
        assert [bucket(r[KEY]) for r in resp.data] == ["2025-04", "2025-03", "2025-02", "2025-01"]

    async def test_order_by_an_unprojected_granularity_names_the_remedy(self, engine) -> None:
        query = _count(dimensions=[f"date_trunc('year', {EFF})"], order=[{"field": f"date_trunc('month', {EFF})"}])
        msg = str(await _plan_fails(engine, query, GranularityCallError))
        assert "month" in msg

    async def test_functional_dimension_equals_explicit_form(self, engine) -> None:
        functional = await engine.execute(_count(dimensions=[f"date_trunc('month', {EFF})"]))
        explicit = await engine.execute(_count(time_dimensions=[td(EFF)]))
        assert functional.sql == explicit.sql
        assert sorted(functional.data, key=repr) == sorted(explicit.data, key=repr)
