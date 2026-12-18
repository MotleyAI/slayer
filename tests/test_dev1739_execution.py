"""DEV-1739 execution ground truth on SQLite AND DuckDB. Every expectation is
hand-computed from the dataset in ``tests/_dev1739_fixtures.py``."""

from __future__ import annotations

import pytest

from slayer.core.query import QueryMetric

from tests._dev1739_fixtures import (
    SlayerQuery,
    approx_sum,
    make_exec_engine,
    month_key,
    month_td,
    rows_by,
)


@pytest.fixture(params=["sqlite", "duckdb"])
async def exec_engine(request):
    async for engine in make_exec_engine(request):
        yield engine


def _q(**kw) -> SlayerQuery:
    kw.setdefault("population", "orders")
    return SlayerQuery(**kw)


REGION_TOTAL = {"North": 100.0, "South": 50.0, None: 60.0}
CITY_REV = {
    ("North", "CityA"): 30.0, ("North", "CityB"): 40.0, ("North", None): 30.0,
    ("South", "CityC"): 50.0, (None, "CityD"): 60.0,
}


class TestCoarserRepeatAndShare:
    async def test_region_total_repeats_across_cities(self, exec_engine) -> None:
        resp = await exec_engine.execute(_q(
            dimensions=["orders.region", "orders.city"],
            metrics=[
                QueryMetric(metric="sum(orders.amount)", alias="city_rev"),
                QueryMetric(metric="sum(orders.amount, partition_by=orders.region)", alias="region_rev"),
            ],
        ))
        by = rows_by(resp, "orders.region", "orders.city")
        for key, city_rev in CITY_REV.items():
            assert float(by[key]["city_rev"]) == pytest.approx(city_rev)
            assert float(by[key]["region_rev"]) == pytest.approx(
                REGION_TOTAL[key[0]]
            )

    async def test_share_of_region_sums_to_one_per_region(self, exec_engine) -> None:
        resp = await exec_engine.execute(_q(
            dimensions=["orders.region", "orders.city"],
            metrics=[
                QueryMetric(
                    metric="sum(orders.amount) / sum(orders.amount, partition_by=orders.region)",
                    alias="share",
                ),
            ],
        ))
        per_region: dict = {}
        for r in resp.data:
            per_region.setdefault(r["orders.region"], 0.0)
            per_region[r["orders.region"]] += float(r["share"])
        for total in per_region.values():
            assert total == pytest.approx(1.0)

    async def test_per_cell_share_is_city_over_region(self, exec_engine) -> None:
        resp = await exec_engine.execute(_q(
            dimensions=["orders.region", "orders.city"],
            metrics=[
                QueryMetric(
                    metric="sum(orders.amount) / sum(orders.amount, partition_by=orders.region)",
                    alias="share",
                ),
            ],
        ))
        by = rows_by(resp, "orders.region", "orders.city")
        assert len(resp.data) == len(CITY_REV)
        assert set(by) == set(CITY_REV)
        for key, city_rev in CITY_REV.items():
            assert float(by[key]["share"]) == pytest.approx(
                city_rev / REGION_TOTAL[key[0]]
            )

    async def test_share_of_total_sums_to_one(self, exec_engine) -> None:
        resp = await exec_engine.execute(_q(
            dimensions=["orders.region", "orders.city"],
            metrics=[
                QueryMetric(
                    metric="sum(orders.amount) / sum(orders.amount, partition_by=[])",
                    alias="share",
                ),
            ],
        ))
        assert approx_sum(resp, "share") == pytest.approx(1.0)


class TestNullGrainSurvival:
    async def test_null_region_group_keeps_its_total(self, exec_engine) -> None:
        resp = await exec_engine.execute(_q(
            dimensions=["orders.region", "orders.city"],
            metrics=[
                QueryMetric(metric="sum(orders.amount, partition_by=orders.region)", alias="region_rev"),
            ],
        ))
        by = rows_by(resp, "orders.region", "orders.city")
        assert (None, "CityD") in by
        assert float(by[(None, "CityD")]["region_rev"]) == pytest.approx(60.0)


class TestCardinalityAndSiblingInvariance:
    async def test_adding_partition_measure_changes_nothing_else(self, exec_engine) -> None:
        base = await exec_engine.execute(_q(
            dimensions=["orders.region", "orders.city"],
            metrics=[QueryMetric(metric="sum(orders.amount)", alias="city_rev")],
        ))
        widened = await exec_engine.execute(_q(
            dimensions=["orders.region", "orders.city"],
            metrics=[
                QueryMetric(metric="sum(orders.amount)", alias="city_rev"),
                QueryMetric(metric="sum(orders.amount, partition_by=orders.region)", alias="region_rev"),
            ],
        ))
        assert len(widened.data) == len(base.data)
        b = rows_by(base, "orders.region", "orders.city")
        w = rows_by(widened, "orders.region", "orders.city")
        for key in b:
            assert float(w[key]["city_rev"]) == pytest.approx(
                float(b[key]["city_rev"])
            )


class TestFullTotalUnderHavingAndPagination:
    async def test_having_does_not_shrink_parent_total(self, exec_engine) -> None:
        resp = await exec_engine.execute(_q(
            dimensions=["orders.region", "orders.city"],
            filters=["sum(orders.amount) > 30"],
            metrics=[
                QueryMetric(metric="sum(orders.amount)", alias="city_rev"),
                QueryMetric(metric="sum(orders.amount, partition_by=orders.region)", alias="region_rev"),
            ],
        ))
        by = rows_by(resp, "orders.region", "orders.city")
        assert ("North", "CityA") not in by  # 30, removed by HAVING
        assert float(by[("North", "CityB")]["region_rev"]) == pytest.approx(100.0)

    async def test_pagination_does_not_shrink_parent_total(self, exec_engine) -> None:
        resp = await exec_engine.execute(_q(
            dimensions=["orders.region", "orders.city"],
            order=[{"field": "city_rev", "direction": "asc"}],
            limit=1, offset=1,
            metrics=[
                QueryMetric(metric="sum(orders.amount)", alias="city_rev"),
                QueryMetric(metric="sum(orders.amount, partition_by=orders.region)", alias="region_rev"),
            ],
        ))
        assert len(resp.data) == 1
        row = resp.data[0]
        assert float(row["region_rev"]) == pytest.approx(
            REGION_TOTAL[row["orders.region"]]
        )


class TestFilteredAggregateShare:
    async def test_filter_applies_inside_partition_cte(self, exec_engine) -> None:
        resp = await exec_engine.execute(_q(
            dimensions=["orders.region", "orders.city"],
            metrics=[
                QueryMetric(metric="sum(orders.ok_amount)", alias="city_ok"),
                QueryMetric(metric="sum(orders.ok_amount, partition_by=orders.region)", alias="region_ok"),
            ],
        ))
        by = rows_by(resp, "orders.region", "orders.city")
        assert float(by[("South", "CityC")]["region_ok"]) == pytest.approx(25.0)
        assert float(by[("North", "CityB")]["region_ok"]) == pytest.approx(100.0)
        assert float(by[(None, "CityD")]["region_ok"]) == pytest.approx(60.0)


class TestRowLevelFilterAppliesToTotal:
    async def test_row_filter_shrinks_partition_total(self, exec_engine) -> None:
        resp = await exec_engine.execute(_q(
            dimensions=["orders.region", "orders.city"],
            filters=["orders.status == 'ok'"],
            metrics=[
                QueryMetric(metric="sum(orders.amount, partition_by=orders.region)", alias="region_rev"),
            ],
        ))
        by = rows_by(resp, "orders.region", "orders.city")
        assert float(by[("North", "CityB")]["region_rev"]) == pytest.approx(100.0)
        assert float(by[("South", "CityC")]["region_rev"]) == pytest.approx(25.0)
        assert float(by[(None, "CityD")]["region_rev"]) == pytest.approx(60.0)


class TestGrandTotal:
    async def test_empty_partition_is_grand_total(self, exec_engine) -> None:
        resp = await exec_engine.execute(_q(
            dimensions=["orders.region", "orders.city"],
            metrics=[
                QueryMetric(metric="sum(orders.amount, partition_by=[])", alias="grand"),
            ],
        ))
        for r in resp.data:
            assert float(r["grand"]) == pytest.approx(210.0)


class TestZeroSurvivingGrandTotal:
    async def test_empty_input_grand_total_keeps_rows(self, exec_engine) -> None:
        resp = await exec_engine.execute(_q(
            dimensions=["orders.region", "orders.city"],
            metrics=[
                QueryMetric(metric="sum(orders.amount)", alias="city_rev"),
                QueryMetric(metric="sum(orders.nomatch, partition_by=[])", alias="nsum"),
                QueryMetric(metric="count(orders.nomatch, partition_by=[])", alias="ncount"),
            ],
        ))
        assert len(resp.data) == len(CITY_REV)
        by = rows_by(resp, "orders.region", "orders.city")
        for key, city_rev in CITY_REV.items():
            assert float(by[key]["city_rev"]) == pytest.approx(city_rev)
            assert by[key]["nsum"] is None
            assert int(by[key]["ncount"]) == 0


class TestTimeDimensionPartition:
    async def test_partition_by_month_bucket(self, exec_engine) -> None:
        resp = await exec_engine.execute(_q(
            dimensions=["orders.region"],
            time_dimensions=month_td(),
            metrics=[
                QueryMetric(metric="sum(orders.amount)", alias="cell"),
                QueryMetric(
                    metric="sum(orders.amount, partition_by=orders.ordered_at)", alias="month_total",
                ),
            ],
        ))
        month_total = {"2024-01": 55.0, "2024-02": 70.0, "2024-03": 85.0}
        for r in resp.data:
            mk = month_key(r["orders.ordered_at"])
            assert float(r["month_total"]) == pytest.approx(month_total[mk])
        by = {
            (r["orders.region"], month_key(r["orders.ordered_at"])): r
            for r in resp.data
        }
        assert float(by[(None, "2024-03")]["month_total"]) == pytest.approx(85.0)


class TestStarCountPartition:
    async def test_star_count_repeats_region_count(self, exec_engine) -> None:
        resp = await exec_engine.execute(_q(
            dimensions=["orders.region", "orders.city"],
            metrics=[
                QueryMetric(metric="count(orders.*, partition_by=orders.region)", alias="region_n"),
            ],
        ))
        by = rows_by(resp, "orders.region", "orders.city")
        assert int(by[("North", "CityA")]["region_n"]) == 4
        assert int(by[("South", "CityC")]["region_n"]) == 2
        assert int(by[(None, "CityD")]["region_n"]) == 1


class TestMultiKeyPartition:
    async def test_partition_by_region_and_channel(self, exec_engine) -> None:
        resp = await exec_engine.execute(_q(
            dimensions=["orders.region", "orders.channel", "orders.city"],
            metrics=[
                QueryMetric(
                    metric="sum(orders.amount, partition_by=[orders.region, orders.channel])", alias="rc",
                ),
            ],
        ))
        expect = {
            ("North", "web"): 80.0, ("North", "app"): 20.0,
            ("South", "web"): 25.0, ("South", "app"): 25.0, (None, "web"): 60.0,
        }
        for r in resp.data:
            key = (r["orders.region"], r["orders.channel"])
            assert float(r["rc"]) == pytest.approx(expect[key])


class TestDegeneratePartition:
    async def test_full_grain_partition_equals_plain(self, exec_engine) -> None:
        resp = await exec_engine.execute(_q(
            dimensions=["orders.region", "orders.city"],
            metrics=[
                QueryMetric(metric="sum(orders.amount)", alias="plain"),
                QueryMetric(
                    metric="sum(orders.amount, partition_by=[orders.region, orders.city])", alias="deg",
                ),
            ],
        ))
        for r in resp.data:
            assert float(r["deg"]) == pytest.approx(float(r["plain"]))


class TestCrossModelNarrowedGrain:
    async def test_grand_total_over_target(self, exec_engine) -> None:
        resp = await exec_engine.execute(_q(
            dimensions=["customers.tier"],
            metrics=[
                QueryMetric(metric="sum(customers.spend)", alias="sp"),
                QueryMetric(metric="sum(customers.spend, partition_by=[])", alias="total"),
                QueryMetric(
                    metric="sum(customers.spend) / sum(customers.spend, partition_by=[])",
                    alias="share",
                ),
            ],
        ))
        by = rows_by(resp, "customers.tier")
        assert float(by[("gold",)]["sp"]) == pytest.approx(150.0)
        assert float(by[("silver",)]["sp"]) == pytest.approx(200.0)
        for r in resp.data:
            assert float(r["total"]) == pytest.approx(350.0)
        assert approx_sum(resp, "share") == pytest.approx(1.0)

    async def test_degenerate_equals_plain(self, exec_engine) -> None:
        resp = await exec_engine.execute(_q(
            dimensions=["customers.tier"],
            metrics=[
                QueryMetric(metric="sum(customers.spend)", alias="sp"),
                QueryMetric(
                    metric="sum(customers.spend, partition_by=customers.tier)",
                    alias="deg",
                ),
            ],
        ))
        for r in resp.data:
            assert float(r["deg"]) == pytest.approx(float(r["sp"]))

    async def test_rerooted_grand_total(self, exec_engine) -> None:
        resp = await exec_engine.execute(_q(
            dimensions=["customers.regions.name"],
            metrics=[
                QueryMetric(metric="sum(customers.spend)", alias="sp"),
                QueryMetric(metric="sum(customers.spend, partition_by=[])", alias="total"),
            ],
        ))
        by = rows_by(resp, "customers.regions.name")
        assert float(by[("RegN",)]["sp"]) == pytest.approx(300.0)
        assert float(by[("RegS",)]["sp"]) == pytest.approx(50.0)
        for r in resp.data:
            assert float(r["total"]) == pytest.approx(350.0)

    async def test_rerooted_partition_key_narrows_grain(self, exec_engine) -> None:
        resp = await exec_engine.execute(_q(
            dimensions=["customers.regions.name", "customers.tier"],
            metrics=[
                QueryMetric(metric="sum(customers.spend)", alias="sp"),
                QueryMetric(
                    metric="sum(customers.spend, partition_by=customers.regions.name)",
                    alias="region_sp",
                ),
            ],
        ))
        region_total = {"RegN": 300.0, "RegS": 50.0}
        for r in resp.data:
            assert float(r["region_sp"]) == pytest.approx(
                region_total[r["customers.regions.name"]]
            )


class TestCrossModelFilterRouting:
    async def test_host_local_filter_semi_joins_into_target_total(self, exec_engine) -> None:
        """DEV-1840: the host filter restricts the total to customers with at
        least one North order (c1+c2 spend = 300), not the unfiltered 350."""
        resp = await exec_engine.execute(_q(
            dimensions=["customers.tier"],
            filters=["orders.region == 'North'"],
            metrics=[
                QueryMetric(metric="sum(customers.spend, partition_by=[])", alias="total"),
            ],
        ))
        assert len(resp.data) == 2
        for r in resp.data:
            assert float(r["total"]) == pytest.approx(300.0)

    async def test_target_reachable_filter_applies_to_total(self, exec_engine) -> None:
        resp = await exec_engine.execute(_q(
            dimensions=["customers.regions.name"],
            filters=["customers.tier == 'gold'"],
            metrics=[
                QueryMetric(metric="sum(customers.spend)", alias="sp"),
                QueryMetric(metric="sum(customers.spend, partition_by=[])", alias="total"),
            ],
        ))
        by = rows_by(resp, "customers.regions.name")
        assert float(by[("RegN",)]["sp"]) == pytest.approx(100.0)
        assert float(by[("RegS",)]["sp"]) == pytest.approx(50.0)
        for r in resp.data:
            assert float(r["total"]) == pytest.approx(150.0)
