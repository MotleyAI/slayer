"""The instant an interval hop binds, carried along a join path (spec: queries/carried-instants).

Seeds: ``tests/_conditioned_fixtures.py``.
"""

from __future__ import annotations

from typing import Any

import pytest

from slayer.core.enums import DataType
from slayer.core.errors import SlayerError
from slayer.storage.yaml_storage import YAMLStorage

from tests._conditioned_fixtures import (
    BACKENDS,
    PLAN,
    PLAN_BEFORE_NAME_REVENUE,
    PLAN_NAME_REVENUE,
    PRICE_AT,
    REGION_AT,
    REGION_AT_SALE_REVENUE,
    REVENUE,
    TIER_AT_SALE,
    TIER_AT_SALE_REVENUE,
    _f,
    all_datasets,
    dataset as _dataset,
    engine,
    norm,
    orders_dataset,
    plan_history_dataset,
    q,
    refusal,
    rel,
    revenue_by,
    rows,
    tier_at_sale,
    tier_history_dataset,
    to_customer,
)

YEAR = {"field": "orders.order_date", "granularity": "year"}
MONTH = {"field": "orders.order_date", "granularity": "month"}


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


def _year_tier(resp: Any, value: str) -> dict[tuple[Any, Any], Any]:
    out = {}
    for row in resp.data:
        key = (norm(row["orders.order_date"])[:4], row["orders.tier_at_sale.tier"])
        assert key not in out, resp.data
        out[key] = norm(row[value])
    return out


# --------------------------------------------------------------------------- #
# as_of() reads the nearest earlier instant on the path
# --------------------------------------------------------------------------- #
class TestCarried:
    async def test_two_versioned_hops_at_the_orders_time(self, backend: str) -> None:
        async with engine(backend) as eng:
            assert await revenue_by(eng, "orders.plan_at_sale.plan.name") == PLAN_NAME_REVENUE

    async def test_an_unversioned_dataset_in_the_middle(self, backend: str) -> None:
        async with engine(backend) as eng:
            assert await revenue_by(eng, "orders.tier_at_sale.holder.region_at.region") == REGION_AT_SALE_REVENUE

    async def test_a_transformed_instant(self, backend: str) -> None:
        async with engine(backend) as eng:
            assert await revenue_by(eng, "orders.plan_at_sale.plan_before.name") == PLAN_BEFORE_NAME_REVENUE

    async def test_a_hop_after_a_transformed_instant_reads_the_shifted_instant(self, backend: str) -> None:
        async with engine(backend) as eng:
            shifted = await revenue_by(eng, "orders.plan_at_sale.plan_before.price_at.price")
            unshifted = await revenue_by(eng, "orders.plan_at_sale.plan.price_at.price")
        assert shifted == {10.0: 190.0, 30.0: 500.0, None: 60.0}
        assert unshifted == {10.0: 140.0, 12.0: 50.0, 30.0: 500.0, None: 60.0}

    async def test_a_constant_carried(self, backend: str) -> None:
        async with engine(backend) as eng:
            assert await revenue_by(eng, "orders.tier_now.holder.region_at.region") == {
                "US": 600.0, "EU": 90.0, None: 60.0}

    async def test_an_instant_spelled_bare_and_qualified_is_carried(self, backend: str) -> None:
        mixed = ("order_date >= tier_at_sale.valid_from and (tier_at_sale.valid_to is null or "
                 "orders.order_date < tier_at_sale.valid_to)")
        regions = [{}, {}]
        for i, condition in enumerate((TIER_AT_SALE, mixed)):
            datasets = all_datasets(
                orders=orders_dataset(relationships=[tier_at_sale(condition=condition), to_customer()]),
                tier_history=tier_history_dataset(relationships=[
                    rel("region_history", pairs=[("customer_id", "customer_id")], condition=REGION_AT,
                        name="region_at")]))
            async with engine(backend, datasets) as eng:
                regions[i] = await revenue_by(eng, "orders.tier_at_sale.region_at.region")
        assert regions[1] == regions[0]
        assert regions[0], regions

    async def test_as_of_inside_a_larger_expression(self, backend: str) -> None:
        widened = rel("plans", pairs=[("plan_id", "plan_id")], name="plan", condition=(
            "coalesce(as_of(), date '1900-01-01') >= plan.valid_from and "
            "(plan.valid_to is null or coalesce(as_of(), date '1900-01-01') < plan.valid_to)"))
        datasets = all_datasets(plan_history=plan_history_dataset(relationships=[widened]))
        async with engine(backend, datasets) as eng:
            assert await revenue_by(eng, "orders.plan_at_sale.plan.name") == PLAN_NAME_REVENUE


# --------------------------------------------------------------------------- #
# A path with no instant is refused
# --------------------------------------------------------------------------- #
class TestNoInstant:
    @pytest.mark.parametrize(("dimension", "relationship", "population"), [
        ("plan_history.plan.name", "plan", "plan_history"),
        ("orders.customer.region_at.region", "region_at", None),
        ("tier_history.tier_at_sale.customer.region_at.region", "region_at", "tier_history"),
    ], ids=["the versioned dataset is the root", "reached by a plain hop", "reached against an interval hop"])
    async def test_a_path_with_no_instant_is_refused_naming_the_relationship(
            self, backend: str, dimension: str, relationship: str, population: str | None) -> None:
        async with engine(backend) as eng:
            query = q(dimensions=[dimension], **({"population": population} if population else {}))
            with pytest.raises(SlayerError) as raised:
                await eng.execute(query)
        text = refusal(raised.value)
        assert relationship in text, text
        assert "instant" in text, text

    async def test_a_filter_on_a_path_with_no_instant_is_refused(self, backend: str) -> None:
        async with engine(backend) as eng:
            query = q(metrics=[REVENUE], filters=["orders.customer.region_at.region = 'EU'"])
            with pytest.raises(SlayerError) as raised:
                await eng.execute(query)
        assert "region_at" in refusal(raised.value)

    async def test_a_plain_relationship_reads_all_versions(self, backend: str) -> None:
        versions = rel("plans", pairs=[("plan_id", "plan_id")], name="plan_versions")
        history = plan_history_dataset(relationships=[rel("plans", pairs=[("plan_id", "plan_id")], condition=PLAN,
                                                          name="plan"), versions])
        async with engine(backend, all_datasets(plan_history=history)) as eng:
            assert await revenue_by(eng, "orders.plan_at_sale.plan_versions.name") == {
                "Basic": 190.0, "Basic+": 190.0, "Pro": 500.0, None: 60.0}

    async def test_as_of_outside_a_relationship_condition_is_refused(self, tmp_path) -> None:
        bad = orders_dataset(relationships=[], fields=[_f("as_of_day", DataType.DATE, expression="as_of()")])
        storage = YAMLStorage(base_dir=str(tmp_path))
        with pytest.raises(ValueError) as raised:
            await storage.save_dataset(bad)
        text = refusal(raised.value)
        assert "as_of" in text, text
        assert "as_of_day" in text, text

    async def test_as_of_in_a_query_is_refused(self, backend: str) -> None:
        async with engine(backend) as eng:
            query = q(metrics=[REVENUE], filters=["as_of() > orders.order_date"])
            with pytest.raises(SlayerError) as raised:
                await eng.execute(query)
        assert "as_of" in refusal(raised.value)


# --------------------------------------------------------------------------- #
# The instant is a value of the row
# --------------------------------------------------------------------------- #
class TestRowValue:
    async def test_grouping_by_month(self, backend: str) -> None:
        async with engine(backend) as eng:
            resp = await eng.execute(q(time_dimensions=[{"field": "orders.order_date", "granularity": "month"}],
                                       dimensions=["orders.tier_at_sale.tier"], metrics=[REVENUE]))
        assert rows(resp, "orders.order_date", "orders.tier_at_sale.tier", "revenue") == sorted([
            ("2024-01-01", None, 40.0), ("2024-06-01", "silver", 100.0), ("2024-07-01", "bronze", 50.0),
            ("2024-07-01", None, 60.0), ("2025-01-01", "gold", 200.0), ("2025-03-01", "gold", 300.0)], key=repr)

    async def test_grouping_by_year_reads_each_orders_own_date(self, backend: str) -> None:
        async with engine(backend) as eng:
            resp = await eng.execute(q(time_dimensions=[YEAR], dimensions=["orders.tier_at_sale.tier"],
                                       metrics=[REVENUE]))
        assert _year_tier(resp, "revenue") == {
            ("2024", "silver"): 100.0, ("2024", "bronze"): 50.0, ("2024", None): 100.0, ("2025", "gold"): 500.0}

    async def test_a_shifted_measure(self, backend: str) -> None:
        # Customer 8 is silver from June 2024, so July's silver cell has a June silver predecessor.
        tiers = [(7, "silver", "2023-01-01", "2025-01-01"), (7, "gold", "2025-01-01", None),
                 (8, "silver", "2024-06-01", None)]
        async with engine(backend, tier_rows=tiers) as eng:
            resp = await eng.execute(q(time_dimensions=[MONTH], dimensions=["orders.tier_at_sale.tier"], metrics=[
                REVENUE, {"metric": "time_shift(sum(orders.amount), -1)", "alias": "prior"}]))
        assert rows(resp, "orders.order_date", "orders.tier_at_sale.tier", "revenue", "prior") == [
            ("2024-01-01", None, 40.0, None), ("2024-06-01", "silver", 100.0, None),
            ("2024-07-01", "silver", 50.0, 100.0), ("2024-07-01", None, 60.0, None),
            ("2025-01-01", "gold", 200.0, None), ("2025-03-01", "gold", 300.0, None)]

    async def test_a_time_filter(self, backend: str) -> None:
        async with engine(backend) as eng:
            unfiltered = await eng.execute(q(dimensions=["orders.id", "orders.tier_at_sale.tier"]))
            filtered = await eng.execute(q(dimensions=["orders.id", "orders.tier_at_sale.tier"],
                                           filters=["orders.order_date >= '2025-01-01'"]))
        kept = rows(filtered, "orders.id", "orders.tier_at_sale.tier")
        assert kept == [(2.0, "gold"), (3.0, "gold")]
        assert set(kept) <= set(rows(unfiltered, "orders.id", "orders.tier_at_sale.tier"))

    async def test_spine_dimensions(self, backend: str) -> None:
        spine = {"field": "time_spine.timestamp", "granularity": "year", "date_range": ["2024-01-01", "2025-12-31"]}
        async with engine(backend) as eng:
            resp = await eng.execute(q(time_dimensions=[spine], dimensions=["orders.tier_at_sale.tier"],
                                       metrics=[REVENUE]))
        got = {(norm(r["time_spine.timestamp"])[:4], r["orders.tier_at_sale.tier"]): norm(r["revenue"])
               for r in resp.data if r["revenue"] is not None}
        assert got == {("2024", "silver"): 100.0, ("2024", "bronze"): 50.0, ("2024", None): 100.0,
                       ("2025", "gold"): 500.0}

    async def test_the_spine_never_binds_an_instant(self, backend: str) -> None:
        async with engine(backend) as eng:
            query = q(population="plan_history",
                      time_dimensions=[{"field": "time_spine.timestamp", "granularity": "year",
                                        "date_range": ["2024-01-01", "2025-12-31"]}],
                      dimensions=["plan_history.plan.name"])
            with pytest.raises(SlayerError) as raised:
                await eng.execute(query)
        assert "plan" in refusal(raised.value)

    async def test_the_same_versions_with_and_without_a_time_dimension(self, backend: str) -> None:
        async with engine(backend) as eng:
            plain = await revenue_by(eng, "orders.tier_at_sale.tier")
            bucketed = await eng.execute(q(time_dimensions=[YEAR], dimensions=["orders.tier_at_sale.tier"],
                                           metrics=[REVENUE]))
        totals: dict[Any, float] = {}
        for row in bucketed.data:
            totals[row["orders.tier_at_sale.tier"]] = totals.get(row["orders.tier_at_sale.tier"], 0.0) + row["revenue"]
        assert plain == TIER_AT_SALE_REVENUE == totals



# --------------------------------------------------------------------------- #
# Every join of a hop carries the instant: semi-joins, dataset filters and windows, beside a path's joins
# --------------------------------------------------------------------------- #
class TestCarriedOffThePath:
    async def test_a_filter_through_a_fanning_semi_join(self, backend: str) -> None:
        async with engine(backend) as eng:
            resp = await eng.execute(q(population="customers", dimensions=["customers.name"],
                                       metrics=[{"metric": "count(customers.*)", "alias": "n"}],
                                       filters=["customers.orders.plan_at_sale.plan.name = 'Pro'"]))
        assert rows(resp, "customers.name", "n") == [("Ann", 1.0)]

    @pytest.mark.parametrize(("filter_", "expected"), [
        ("orders.plan_at_sale.plan.name = 'Basic+'", [("P1", 50.0)]),
        ("orders.plan_at_sale.plan.price_at.price > 10", [("P1", 50.0), ("P2", 500.0)]),
    ], ids=["fanning hop", "below a fanning hop"])
    async def test_a_semi_join_below_an_interval_hop_the_outer_query_joins(
        self, backend: str, filter_: str, expected: list[tuple[str, float]],
    ) -> None:
        """``plans`` has no range key, so ``plan`` fans out: its semi-join reads the order's instant from the outer
        query, which joins ``plan_at_sale`` for the dimension."""
        plans = _dataset("plans", [_f("plan_id"), _f("name"), _f("valid_from", DataType.DATE),
                                   _f("valid_to", DataType.DATE)], primary_key=["plan_id", "valid_from"],
                         relationships=[rel("plan_prices", pairs=[("plan_id", "plan_id")], condition=PRICE_AT,
                                            name="price_at")])
        async with engine(backend, all_datasets(plans=plans)) as eng:
            resp = await eng.execute(q(dimensions=["orders.plan_at_sale.plan_id"], metrics=[REVENUE],
                                       filters=[filter_]))
        assert rows(resp, "orders.plan_at_sale.plan_id", "revenue") == expected

    async def test_a_dataset_filter(self, backend: str) -> None:
        datasets = all_datasets(orders=orders_dataset(filters=["plan_at_sale.plan.name = 'Pro'"]))
        async with engine(backend, datasets) as eng:
            resp = await eng.execute(q(dimensions=["orders.id"], metrics=[REVENUE]))
        assert rows(resp, "orders.id", "revenue") == [(2.0, 200.0), (3.0, 300.0)]

    @pytest.mark.parametrize("read", ["plan_at_sale.plan.name", "tier_asof.tier"])
    async def test_a_windowed_field(self, backend: str, read: str) -> None:
        shifted = _f("shifted", expression=f"lag({read}) over (order by id)")
        async with engine(backend, all_datasets(orders=orders_dataset(fields=[shifted]))) as eng:
            plain = await eng.execute(q(dimensions=["orders.id", f"orders.{read}"]))
            windowed = await eng.execute(q(dimensions=["orders.id", "orders.shifted"]))
        values = [v for _, v in rows(plain, "orders.id", f"orders.{read}")]
        assert [v for _, v in rows(windowed, "orders.id", "orders.shifted")] == [None, *values[:-1]]
