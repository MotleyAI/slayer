"""Filters over attached constituents execute and equal the computed-dimension route.

spec: queries/positions › A filter over attached constituents equals the computed-dimension route;
Filter conjuncts stratify by position; Position expressions type as field or measure.
Executed on SQLite and DuckDB (``exec_engine``); oracles in ``tests/_dev1997_fixtures.py``.
"""

from __future__ import annotations

from typing import Any, Dict

import pytest

from slayer.core.query import QueryMetric

from tests._dev1997_fixtures import (
    ABOVE_REGION_AVG,
    ABOVE_REGION_RANK,
    ABOVE_UNGRAINED_AVG,
    CM,
    DOUBLE_ABOVE_CUSTOMER_AVG,
    GRAND,
    KEPT_DOUBLE_ABOVE_CUSTOMER_AVG,
    KEPT_SPEND_ABOVE_REGION_TOTAL,
    KEPT_TOP_REGION,
    N,
    PART,
    REAGG,
    S,
    SHIFT,
    SPEND_ABOVE_REGION_TOTAL,
    TOP_REGION,
    WIN,
    WORKAROUND_FILTER,
    approx,
    assert_same_as_oracle,
    assert_same_as_workaround,
    cell,
    column,
    month_td,
    run,
    table,
    workaround,
)

REGION = "orders.region"
BAND35 = "CASE WHEN sum(orders.amount, partition_by=orders.city) > 35 THEN 1 ELSE 0 END"


def _r(**kw):
    return {k.replace("__", "."): v for k, v in kw.items()}


class TestTheIssueFilter:
    async def test_keeps_rows_above_their_region_average(self, exec_engine) -> None:
        got = table(await run(exec_engine, dimensions=[REGION], metrics=[N, S, GRAND], filters=[ABOVE_REGION_AVG]))
        assert got == [_r(orders__region="North", n=2, s=70.0, grand=70.0)]

    async def test_equals_the_computed_dimension_route(self, exec_engine) -> None:
        got = await assert_same_as_workaround(
            exec_engine, predicate=ABOVE_REGION_AVG, dimensions=[REGION], metrics=[N, S, GRAND],
        )
        assert got == [_r(orders__region="North", n=2, s=70.0, grand=70.0)]

    async def test_computed_dimension_route_grand_total_reads_kept_rows(self, exec_engine) -> None:
        got = table(await run(
            exec_engine, dimensions=[REGION, workaround(ABOVE_REGION_AVG)], metrics=[N, S, GRAND],
            filters=[WORKAROUND_FILTER],
        ))
        assert got == [_r(orders__region="North", above=1, n=2, s=70.0, grand=70.0)]

    async def test_ungrained_constituent_is_grained_by_the_query_dimensions(self, exec_engine) -> None:
        kw: Dict[str, Any] = dict(dimensions=[REGION], metrics=[N, S, GRAND])
        ungrained = table(await run(exec_engine, filters=[ABOVE_UNGRAINED_AVG], **kw))
        grained = table(await run(exec_engine, filters=[ABOVE_REGION_AVG], **kw))
        assert ungrained == grained == [_r(orders__region="North", n=2, s=70.0, grand=70.0)]


class TestCrossDatasetRowOperand:
    async def test_host_grand_and_cross_dataset_measures(self, exec_engine) -> None:
        kw: Dict[str, Any] = dict(dimensions=[REGION], metrics=[N, S, GRAND, CM])
        got = await assert_same_as_oracle(
            exec_engine, predicate=SPEND_ABOVE_REGION_TOTAL, kept=KEPT_SPEND_ABOVE_REGION_TOTAL, **kw,
        )
        assert {r["orders.region"]: r for r in got} == {
            "North": _r(orders__region="North", n=2, s=70.0, grand=130.0, cm=200.0),
            None: _r(orders__region=None, n=1, s=60.0, grand=130.0, cm=100.0),
        }
        assert await assert_same_as_workaround(exec_engine, predicate=SPEND_ABOVE_REGION_TOTAL, **kw) == got

    async def test_windowed_measure(self, exec_engine) -> None:
        kw: Dict[str, Any] = dict(dimensions=[REGION], time_dimensions=month_td(), metrics=[S, WIN])
        await assert_same_as_oracle(
            exec_engine, predicate=SPEND_ABOVE_REGION_TOTAL, kept=KEPT_SPEND_ABOVE_REGION_TOTAL, **kw,
        )
        await assert_same_as_workaround(exec_engine, predicate=SPEND_ABOVE_REGION_TOTAL, **kw)


class TestGrainedTransform:
    @pytest.mark.parametrize("dims", [[REGION], ["orders.city"]], ids=["by-region", "by-city"])
    async def test_issue_transform_shape(self, exec_engine, dims) -> None:
        kw: Dict[str, Any] = dict(dimensions=dims, metrics=[N, S, GRAND, CM])
        await assert_same_as_oracle(exec_engine, predicate=ABOVE_REGION_RANK, kept=range(1, 8), **kw)
        await assert_same_as_workaround(exec_engine, predicate=ABOVE_REGION_RANK, **kw)

    async def test_top_ranked_region_under_city(self, exec_engine) -> None:
        kw: Dict[str, Any] = dict(dimensions=["orders.city"], metrics=[N, S, GRAND, CM])
        got = await assert_same_as_oracle(exec_engine, predicate=TOP_REGION, kept=KEPT_TOP_REGION, **kw)
        assert column(got, "orders.city") == {"CityA", "CityB", None}
        assert column(got, "grand") == {100.0}
        assert cell(got, orders__city="CityB")["cm"] == approx(200.0)
        assert await assert_same_as_workaround(exec_engine, predicate=TOP_REGION, **kw) == got

    async def test_top_ranked_region_windowed(self, exec_engine) -> None:
        kw: Dict[str, Any] = dict(
            dimensions=["orders.city"], time_dimensions=month_td(),
            metrics=[S, QueryMetric(metric="sum(orders.amount, window='90d', partition_by=orders.city)", alias="w")],
        )
        await assert_same_as_oracle(exec_engine, predicate=TOP_REGION, kept=KEPT_TOP_REGION, **kw)
        await assert_same_as_workaround(exec_engine, predicate=TOP_REGION, **kw)


class TestFinerGrainedAggregateAlone:
    async def test_city_total_under_region(self, exec_engine) -> None:
        predicate = "sum(orders.amount, partition_by=orders.city) > 35"
        got = await assert_same_as_oracle(
            exec_engine, predicate=predicate, kept=(3, 5, 6, 7), dimensions=[REGION], metrics=[S, GRAND],
        )
        assert {r["orders.region"]: r["s"] for r in got} == {"North": 40.0, "South": 50.0, None: 60.0}
        assert column(got, "grand") == {150.0}

    async def test_computed_dimension_own_aggregate_types_as_field(self, exec_engine) -> None:
        got = table(await run(
            exec_engine, dimensions=[REGION, {"field": BAND35, "alias": "band"}], metrics=[S, GRAND],
            filters=["sum(orders.amount, partition_by=orders.city) > 35"],
        ))
        assert {(r["orders.region"], r["band"]): r["s"] for r in got} == {
            ("North", 1): 40.0, ("South", 1): 50.0, (None, 1): 60.0,
        }
        assert column(got, "grand") == {150.0}


class TestBooleanAndNull:
    async def test_aggregate_or_non_dimension_field(self, exec_engine) -> None:
        predicate = "sum(orders.amount, partition_by=orders.region) > 50 or orders.status == 'ok'"
        kw: Dict[str, Any] = dict(dimensions=[REGION, "orders.city"], metrics=[S, GRAND])
        got = await assert_same_as_oracle(exec_engine, predicate=predicate, kept=(1, 2, 3, 4, 5, 7), **kw)
        assert {(r["orders.region"], r["orders.city"]): r["s"] for r in got} == {
            ("North", "CityA"): 30.0, ("North", "CityB"): 40.0, ("North", None): 30.0,
            ("South", "CityC"): 25.0, (None, "CityD"): 60.0,
        }
        await assert_same_as_workaround(exec_engine, predicate=predicate, **kw)

    async def test_negation(self, exec_engine) -> None:
        predicate = f"NOT ({ABOVE_REGION_AVG})"
        kw: Dict[str, Any] = dict(dimensions=[REGION], metrics=[N, S, GRAND])
        got = await assert_same_as_oracle(exec_engine, predicate=predicate, kept=(1, 2, 5, 6, 7), **kw)
        assert {r["orders.region"]: (r["n"], r["s"]) for r in got} == {
            "North": (2, 30.0), "South": (2, 50.0), None: (1, 60.0),
        }
        await assert_same_as_workaround(exec_engine, predicate=predicate, **kw)

    async def test_or_with_nullable_field_drops_null(self, exec_engine) -> None:
        # Row 7: FALSE OR NULL is NULL — dropped.
        predicate = f"{ABOVE_REGION_AVG} OR orders.region = 'South'"
        kw: Dict[str, Any] = dict(dimensions=["orders.channel"], metrics=[N, S, GRAND])
        got = await assert_same_as_oracle(exec_engine, predicate=predicate, kept=(3, 4, 5, 6), **kw)
        assert {r["orders.channel"]: (r["n"], r["s"]) for r in got} == {"web": (3, 95.0), "app": (1, 25.0)}
        await assert_same_as_workaround(exec_engine, predicate=predicate, **kw)

    async def test_negated_or_with_nullable_field_drops_null(self, exec_engine) -> None:
        # Row 7: NOT (NULL OR FALSE) is NULL — dropped.
        predicate = f"NOT (orders.region = 'South' OR {ABOVE_REGION_AVG})"
        kw: Dict[str, Any] = dict(dimensions=["orders.channel"], metrics=[N, S, GRAND])
        got = await assert_same_as_oracle(exec_engine, predicate=predicate, kept=(1, 2), **kw)
        assert {r["orders.channel"]: r["s"] for r in got} == {"web": 10.0, "app": 20.0}
        await assert_same_as_workaround(exec_engine, predicate=predicate, **kw)

    async def test_is_null_constituent(self, exec_engine) -> None:
        # ok_amount is NULL on every 'hold' row, so only that status's average is NULL.
        predicate = "avg(orders.ok_amount, partition_by=orders.status) IS NULL"
        kw: Dict[str, Any] = dict(dimensions=[REGION], metrics=[N, S, GRAND])
        got = await assert_same_as_oracle(exec_engine, predicate=predicate, kept=(6,), **kw)
        assert got == [_r(orders__region="South", n=1, s=25.0, grand=25.0)]
        await assert_same_as_workaround(exec_engine, predicate=predicate, **kw)


class TestMeasurePrecedence:
    async def test_measure_legal_partitioned_filter_keeps_grand_total(self, exec_engine) -> None:
        got = table(await run(
            exec_engine, dimensions=[REGION, "orders.city"], metrics=[S, GRAND],
            filters=["sum(orders.amount, partition_by=orders.city) > 45"],
        ))
        assert {(r["orders.region"], r["orders.city"]): r["s"] for r in got} == {
            ("South", "CityC"): 50.0, (None, "CityD"): 60.0,
        }
        assert column(got, "grand") == {210.0}

    async def test_plain_aggregate_filter_keeps_grand_total(self, exec_engine) -> None:
        got = table(await run(exec_engine, dimensions=[REGION], metrics=[S, GRAND], filters=["sum(orders.amount) > 55"]))
        assert {r["orders.region"]: r["s"] for r in got} == {"North": 100.0, None: 60.0}
        assert column(got, "grand") == {210.0}


class TestMeasurePositionsReadTheKeptRows:
    """A measure-position read of a field filter's own constituent sees the kept rows, not the stratum-0 rows."""

    PART_AVG = "avg(orders.amount, partition_by=orders.region)"
    #: keeps rows 3..7; region averages over them North 35, South 25, NULL 60 (25 / 25 / 60 over every row).
    AT_LEAST_REGION_AVG = f"orders.amount >= {PART_AVG}"

    async def test_metric_filter_on_the_constituent(self, exec_engine) -> None:
        got = await assert_same_as_oracle(
            exec_engine, predicate=ABOVE_REGION_AVG, kept=(3, 4), extra=[f"{self.PART_AVG} > 30"],
            dimensions=[REGION], metrics=[N, S],
        )
        assert got == [_r(orders__region="North", n=2, s=70.0)]

    async def test_order_key_on_the_constituent(self, exec_engine) -> None:
        kw: Dict[str, Any] = dict(dimensions=[REGION], metrics=[S], order=[{"field": self.PART_AVG, "direction": "asc"}])
        got = await run(exec_engine, filters=[self.AT_LEAST_REGION_AVG], **kw)
        oracle = await run(exec_engine, filters=["orders.id IN (3, 4, 5, 6, 7)"], **kw)
        assert [r["orders.region"] for r in got.data] == [r["orders.region"] for r in oracle.data] == [
            "South", "North", None,
        ]

    async def test_joined_order_key_wrap(self, exec_engine) -> None:
        # Kept rows 3, 5, 6, 7 leave North only c2 (spend 200): ascending, South (50) < NULL (c1, 100) < North.
        kw: Dict[str, Any] = dict(
            dimensions=[REGION], metrics=[S], order=[{"field": "orders.customers.spend", "direction": "asc"}],
        )
        got = await run(exec_engine, filters=["orders.amount >= avg(orders.amount, partition_by=orders.customer_id)"],
                        **kw)
        assert [r["orders.region"] for r in got.data] == ["South", None, "North"]


class TestStratification:
    async def test_two_field_conjuncts_read_the_aggregate_free_rows(self, exec_engine) -> None:
        # Over all rows North's count is 4, so 40*4 and 30*4 pass; over the rows ABOVE_REGION_AVG keeps it is 2.
        second = "orders.amount * count(orders.id, partition_by=orders.region) > 100"
        kw: Dict[str, Any] = dict(dimensions=[REGION], metrics=[N, S, GRAND])
        forward = table(await run(exec_engine, filters=[ABOVE_REGION_AVG, second], **kw))
        backward = table(await run(exec_engine, filters=[second, ABOVE_REGION_AVG], **kw))
        assert forward == backward == [_r(orders__region="North", n=2, s=70.0, grand=70.0)]

    async def test_one_conjunct_with_constituents_at_two_grains(self, exec_engine) -> None:
        # Region avg + customer avg: row 3 (80 > 25+35) and row 7 (120 > 60+30) pass; rows 4-6 tie.
        predicate = (
            "orders.amount * 2 > avg(orders.amount, partition_by=orders.region)"
            " + avg(orders.amount, partition_by=orders.customer_id)"
        )
        kw: Dict[str, Any] = dict(dimensions=[REGION], metrics=[N, S, GRAND, CM])
        got = await assert_same_as_oracle(exec_engine, predicate=predicate, kept=(3, 7), **kw)
        assert {r["orders.region"]: r for r in got} == {
            "North": _r(orders__region="North", n=1, s=40.0, grand=100.0, cm=200.0),
            None: _r(orders__region=None, n=1, s=60.0, grand=100.0, cm=100.0),
        }
        assert await assert_same_as_workaround(exec_engine, predicate=predicate, **kw) == got

    @pytest.mark.parametrize("order", ["status-first", "status-last"])
    async def test_aggregate_free_filter_feeds_the_constituent(self, exec_engine, order) -> None:
        # Over status='ok' rows South's total is 25, so row 5 (2*25 > 25) passes; over all rows it is 50.
        filters = ["orders.status = 'ok'", "orders.amount * 2 > sum(orders.amount, partition_by=orders.region)"]
        if order == "status-last":
            filters.reverse()
        got = table(await run(exec_engine, dimensions=[REGION], metrics=[N, S, GRAND], filters=filters))
        assert {r["orders.region"]: (r["n"], r["s"]) for r in got} == {"South": (1, 25.0), None: (1, 60.0)}
        assert column(got, "grand") == {85.0}

    async def test_aggregate_free_filter_feeds_constituents_in_dimension_and_filter(self, exec_engine) -> None:
        band = "CASE WHEN sum(orders.amount, partition_by=orders.region) > 40 THEN 'hi' ELSE 'lo' END"
        got = table(await run(
            exec_engine, dimensions=[REGION, {"field": band, "alias": "band"}], metrics=[N, S],
            filters=["orders.status = 'ok'", "orders.amount * 2 > sum(orders.amount, partition_by=orders.region)"],
        ))
        assert {(r["orders.region"], r["band"]): r["s"] for r in got} == {("South", "lo"): 25.0, (None, "hi"): 60.0}

    async def test_aggregate_free_filter_reaches_every_producer(self, exec_engine) -> None:
        got = table(await run(
            exec_engine, dimensions=[REGION, "orders.city"],
            metrics=[PART, QueryMetric(metric="sum(orders.customers.spend, partition_by=[])", alias="cm")],
            filters=["orders.channel = 'app'"],
        ))
        assert {r["orders.region"]: r["part"] for r in got} == {"North": 20.0, "South": 25.0}
        assert column(got, "cm") == {150.0}
        windowed = table(await run(
            exec_engine, dimensions=[REGION], time_dimensions=month_td(), metrics=[WIN],
            filters=["orders.channel = 'app'"],
        ))
        assert {(r["orders.region"], r["orders.ordered_at"]): r["w"] for r in windowed} == {
            ("North", "2024-01"): 20.0, ("South", "2024-03"): 25.0,
        }


class TestEveryMeasureReadsTheKeptRows:
    async def test_windowed_and_cross_dataset_measures(self, exec_engine) -> None:
        got = await assert_same_as_oracle(
            exec_engine, predicate=DOUBLE_ABOVE_CUSTOMER_AVG, kept=KEPT_DOUBLE_ABOVE_CUSTOMER_AVG,
            dimensions=[REGION], time_dimensions=month_td(), metrics=[S, WIN, CM],
        )
        # Row 1 (North, Jan, 10) is dropped: the trailing window as of February reads 20 + 70.
        assert cell(got, orders__region="North", orders__ordered_at="2024-02")["w"] == approx(90.0)

    async def test_one_constituent_feeds_every_producer_kind(self, exec_engine) -> None:
        got = await assert_same_as_oracle(
            exec_engine, predicate=DOUBLE_ABOVE_CUSTOMER_AVG, kept=KEPT_DOUBLE_ABOVE_CUSTOMER_AVG,
            dimensions=[REGION], time_dimensions=month_td(), metrics=[S, PART, CM, REAGG, WIN, SHIFT],
        )
        north_feb = cell(got, orders__region="North", orders__ordered_at="2024-02")
        assert north_feb["prev"] == approx(20.0)
        assert north_feb["part"] == approx(90.0)


class TestMeasureFiltersPreserveValues:
    @pytest.mark.parametrize(("kw", "measure_filter"), [
        pytest.param(dict(dimensions=[REGION], metrics=[S, GRAND]), "sum(orders.amount) > 55", id="plain"),
        pytest.param(dict(dimensions=[REGION, "orders.city"], metrics=[S, GRAND, PART]),
                     "sum(orders.amount, partition_by=orders.region) > 55", id="partitioned"),
        pytest.param(dict(dimensions=[REGION], metrics=[S, CM, GRAND]),
                     "sum(orders.customers.spend) > 150", id="cross-dataset"),
        pytest.param(dict(dimensions=[REGION], time_dimensions=month_td(), metrics=[S, WIN]),
                     "sum(orders.amount, window='90d', partition_by=orders.region) > 50", id="windowed"),
        pytest.param(dict(dimensions=[REGION], time_dimensions=month_td(),
                          metrics=[S, QueryMetric(metric="cumsum(sum(orders.amount))", alias="cs")]),
                     "sum(orders.amount) > 26", id="cumsum"),
    ])
    async def test_surviving_cells_keep_their_values(self, exec_engine, kw, measure_filter) -> None:
        unfiltered = table(await run(exec_engine, **kw))
        filtered = table(await run(exec_engine, filters=[measure_filter], **kw))
        assert filtered
        assert len(filtered) < len(unfiltered)
        assert all(row in unfiltered for row in filtered)

    async def test_plain_dimension_filter_masks_rows(self, exec_engine) -> None:
        got = table(await run(exec_engine, dimensions=[REGION], metrics=[S, GRAND], filters=["orders.region <> 'North'"]))
        assert got == [_r(orders__region="South", s=50.0, grand=50.0)]
