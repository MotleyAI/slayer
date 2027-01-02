"""An aggregation's source anchor reads the query references in its grain and filters; its home reaches them back
along the source's path (spec: queries/references › The anchor is reached by its only to-one path; A reference whose
meaning changed announces it). Seed: ``tests/_dev2618_fixtures.py``."""

from __future__ import annotations

from typing import Any

import pytest

from slayer.core.enums import JoinType
from slayer.core.errors import UnresolvableDimensionRelationshipError
from slayer.core.models import SlayerDataset
from slayer.core.relationship_walker import OrientedRelationship
from slayer.core.warnings import ReadPathChangedWarning
from slayer.engine.population import home_reading
from slayer.engine.query_engine import SlayerQueryEngine

from tests._dev1737_fixtures import seed_backend
from tests._dev2015_fixtures import bucket_key
from tests._dev2212_fixtures import kinds, rows, table
from tests._dev2277_fixtures import execute_recording, future_warnings
from tests._dev2618_fixtures import (
    BACKENDS,
    path_notices,
    plans_query,
    scheduled_notices,
    subscription_engine,
    tpch_engine,
)
from tests._engine_helpers import seeded_exec_engine
from tests.test_dev2212_home_routing import DATASETS as REGIONS_DATASETS, TABLES as REGIONS_TABLES

SEGMENT = "customer.market_segment"
ROOTED_SEGMENT = "lineitem.orders.customer.market_segment"
YEAR_1997 = ["orders.order_date >= DATE '1997-01-01'", "orders.order_date <= DATE '1997-12-31'"]
ROOTED_YEAR_1997 = [f"lineitem.{f}" for f in YEAR_1997]
#: O3 is filtered away, so its line L5 lands in the NULL segment.
ORDERS_FILTERED = rows(("AUTOMOBILE", 2), ("BUILDING", 3), (None, 1))


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


@pytest.fixture
async def engine(backend: str):
    async with tpch_engine(backend) as eng:
        yield eng


def _query(population: str, dimension: str, metric: str, **extra: Any) -> dict[str, Any]:
    return {"population": population, "dimensions": [{"field": dimension, "alias": "d"}],
            "metrics": [{"metric": metric, "alias": "n"}], **extra}


async def _pair(engine: SlayerQueryEngine, short: dict[str, Any], rooted: dict[str, Any]) -> list[tuple]:
    """The rows of ``short``, asserted equal to those of its root-anchored spelling ``rooted``."""
    got = table(await engine.execute(short), "d", "n")
    assert got == table(await engine.execute(rooted), "d", "n")
    return got


# --------------------------------------------------------------------------- #
# The source anchor reads grain and filters
# --------------------------------------------------------------------------- #
async def test_a_joined_datasets_aggregate_reads_the_dimension_through_its_source_anchor(engine) -> None:
    metric = "count_distinct(lineitem.part.brand)"
    got = await _pair(engine, _query("lineitem", SEGMENT, metric), _query("lineitem", ROOTED_SEGMENT, metric))
    assert got == rows(("AUTOMOBILE", 2), ("BUILDING", 4))


async def test_a_joined_datasets_aggregate_reads_the_filters_through_its_source_anchor(engine) -> None:
    metric = "count_distinct(lineitem.part.brand)"
    got = await _pair(engine, _query("lineitem", SEGMENT, metric, filter=YEAR_1997),
                      _query("lineitem", ROOTED_SEGMENT, metric, filter=ROOTED_YEAR_1997))
    assert got == rows(("AUTOMOBILE", 2), ("BUILDING", 3))


async def test_a_sum_over_a_joined_dataset_reads_through_its_source_anchor(engine) -> None:
    metric = "sum(lineitem.part.retail_price)"
    got = await _pair(engine, _query("lineitem", SEGMENT, metric), _query("lineitem", ROOTED_SEGMENT, metric))
    assert got == rows(("AUTOMOBILE", 60), ("BUILDING", 100))


async def test_a_partitioned_aggregate_dimension_reads_its_grain_through_the_source_anchor(engine) -> None:
    metric = "count_distinct(lineitem.part.brand)"
    got = await _pair(engine, _query("lineitem", f"sum(lineitem.quantity, partition_by=[{SEGMENT}])", metric),
                      _query("lineitem", f"sum(lineitem.quantity, partition_by=[{ROOTED_SEGMENT}])", metric))
    assert got == rows((4, 2), (11, 4))


async def test_a_home_on_a_sibling_branch_cancels_the_shared_prefix(engine) -> None:
    resp = await engine.execute(_query("orders", "orders.lineitem.supplier.name",
                                       "count_distinct(orders.lineitem.part.brand)"))
    same_line = await engine.execute(_query("lineitem", "lineitem.supplier.name", "count_distinct(lineitem.part.brand)"))
    assert table(resp, "d", "n") == table(same_line, "d", "n") == rows(("sup1", 2), ("sup2", 2), ("sup3", 2))


async def test_a_source_anchored_away_from_the_population_names_its_source_spelled_from_the_population(
        engine) -> None:
    query = _query("lineitem", SEGMENT, "count_distinct(part.brand)")
    with pytest.raises(UnresolvableDimensionRelationshipError) as raised:
        await engine.execute(query)
    message = str(raised.value)
    assert "lineitem.part.brand" in message
    assert "part.lineitem" not in message
    assert "part.partsupp" not in message
    resp = await engine.execute(_query("lineitem", SEGMENT, "count_distinct(lineitem.part.brand)"))
    assert table(resp, "d", "n") == rows(("AUTOMOBILE", 2), ("BUILDING", 4))


async def test_an_orders_filter_applies_alike_to_the_short_and_rooted_spellings(backend: str) -> None:
    metric = "count_distinct(lineitem.part.brand)"
    async with tpch_engine(backend, filters={"orders": ["order_date >= DATE '1997-01-01'"]}) as eng:
        got = await _pair(eng, _query("lineitem", SEGMENT, metric), _query("lineitem", ROOTED_SEGMENT, metric))
    assert got == ORDERS_FILTERED


async def test_a_lineitem_filter_applies_alike_to_the_short_and_rooted_spellings(backend: str) -> None:
    metric = "count_distinct(orders.lineitem.part.brand)"
    async with tpch_engine(backend, filters={"lineitem": ["quantity < 5"]}) as eng:
        got = await _pair(eng, _query("orders", SEGMENT, metric),
                          _query("orders", "orders.customer.market_segment", metric))
    assert got == rows(("AUTOMOBILE", 2), ("BUILDING", 3))


async def test_a_saved_metrics_frame_reads_through_its_own_anchor(engine) -> None:
    resp = await engine.execute({"population": "lineitem", "dimensions": [{"field": SEGMENT, "alias": "d"}],
                                 "metrics": [{"metric": "lineitem.brand_count", "alias": "n"}]})
    assert table(resp, "d", "n") == rows(("AUTOMOBILE", 2), ("BUILDING", 4))


async def test_a_source_anchored_at_a_non_population_dataset_reads_through_that_anchor(engine) -> None:
    resp = await engine.execute(_query("orders", SEGMENT, "count_distinct(lineitem.part.brand)"))
    assert table(resp, "d", "n") == rows(("AUTOMOBILE", 2), ("BUILDING", 4))


async def test_a_time_dimension_still_reaches_the_spine_over_the_homes_nearest_axis(backend: str) -> None:
    query = {"time_dimensions": [{"field": "time_spine.timestamp", "granularity": "year",
                                  "date_range": ["1996-01-01", "1997-12-31"]}],
             "metrics": [{"metric": "count_distinct(lineitem.part.brand)", "alias": "n"}]}
    async with tpch_engine(backend, dated_parts=True) as eng:
        resp = await eng.execute(query)
    # Each brand counts under its part's own `introduced` year, never under an order's year.
    assert {bucket_key(r["time_spine.timestamp"], width=4): r["n"] for r in resp.data} == {"1996": 3, "1997": 1}


# --------------------------------------------------------------------------- #
# A shared prefix that fans backwards
# --------------------------------------------------------------------------- #
PLANS_PATHS = ["statuses.subscriptions.plans", "subscriptions.plans", "plans"]
#: Rows by product with and without c2, whose core plan and charge no status row reaches.
BY_PRODUCT = {False: rows(("addon", -40, 40), ("core", -60, 60)), True: rows(("addon", -40, 40), ("core", -67, 67))}


def _by_product(plans: str, **extra: Any) -> dict[str, Any]:
    return plans_query(plans, dimensions=[{"field": f"{plans}.product", "alias": "d"}], **extra)


@pytest.mark.parametrize("unreached", [False, True], ids=["every plan reached", "a plan no status reaches"])
@pytest.mark.parametrize("plans", PLANS_PATHS)
async def test_a_shared_prefix_that_fans_backwards_cancels(backend: str, plans: str, unreached: bool) -> None:
    async with subscription_engine(backend, unreached=unreached) as eng:
        resp = await eng.execute(_by_product(plans))
    assert table(resp, "d", "cancelled", "value") == BY_PRODUCT[unreached]
    assert kinds(resp, "associated") == []


@pytest.mark.parametrize("unreached", [False, True], ids=["every plan reached", "a plan no status reaches"])
async def test_a_fanning_shared_prefix_executes_under_the_error_mode(backend: str, unreached: bool) -> None:
    async with subscription_engine(backend, unreached=unreached) as eng:
        resp = await eng.execute(_by_product(PLANS_PATHS[0], to_many_handling="error"))
    assert table(resp, "d", "cancelled", "value") == BY_PRODUCT[unreached]


@pytest.mark.parametrize("plans", PLANS_PATHS[:2])
async def test_a_filter_through_the_cancelled_prefix_equals_the_grouped_cell(backend: str, plans: str) -> None:
    async with subscription_engine(backend) as eng:
        grouped = await eng.execute(_by_product(plans))
        filtered = await eng.execute(plans_query(plans, filters=[f"{plans}.product = 'core'"]))
    assert ("core", -67.0, 67.0) in table(grouped, "d", "cancelled", "value")
    assert table(filtered, "cancelled", "value") == rows((-67, 67))


# --------------------------------------------------------------------------- #
# The meaning-change notice
# --------------------------------------------------------------------------- #
OWN_ROUTE = _query("orders", "nation.name", "count_distinct(orders.lineitem.supplier.supp_key)")
NEW_OWN_ROUTE = ("supplier", "lineitem", "orders", "customer", "nation")
OLD_OWN_ROUTE = ("supplier", "nation")
BACK_READ = _query("orders", "orders.lineitem.supplier.name", "count_distinct(orders.lineitem.part.brand)")
NEW_BACK_READ = ("part", "lineitem", "supplier")
OLD_BACK_READ = ("part", "lineitem", "orders", "lineitem", "supplier")


def _read_path_changes(resp: Any) -> list[tuple[str, str, str]]:
    return [(w.reference, w.path, w.former_path) for w in resp.warnings or []
            if isinstance(w, ReadPathChangedWarning)]


async def test_a_homes_former_own_route_is_announced(engine) -> None:
    resp, caught = await execute_recording(engine, OWN_ROUTE)
    assert table(resp, "d", "n") == rows(("BRAZIL", 3), ("FRANCE", 2), ("GERMANY", 1))
    assert len(path_notices(resp, "nation.name", NEW_OWN_ROUTE, OLD_OWN_ROUTE)) == 1
    assert _read_path_changes(resp) == [
        ("nation.name", "supplier ← lineitem ← orders → customer → nation", "supplier → nation")]
    assert future_warnings(caught) == []


async def test_a_homes_former_full_back_read_is_announced(engine) -> None:
    resp, caught = await execute_recording(engine, BACK_READ)
    assert table(resp, "d", "n") == rows(("sup1", 2), ("sup2", 2), ("sup3", 2))
    assert len(path_notices(resp, "orders.lineitem.supplier.name", NEW_BACK_READ, OLD_BACK_READ)) == 1
    assert _read_path_changes(resp) == [("orders.lineitem.supplier.name", "part ← lineitem → supplier",
                                         "part ← lineitem ← orders → lineitem → supplier")]
    assert future_warnings(caught) == []


async def test_a_named_stage_reading_alike_keeps_the_populations_notice(engine) -> None:
    stage = {**OWN_ROUTE, "name": "by_customer", "population": "customer"}
    resp = await engine.execute([stage, OWN_ROUTE])
    assert len(path_notices(resp, "nation.name", NEW_OWN_ROUTE, OLD_OWN_ROUTE)) == 1


def test_paths_over_parallel_relationships_render_apart() -> None:
    def edge(name: str, *, back: bool = False) -> OrientedRelationship:
        ends = ("customers", "orders") if back else ("orders", "customers")
        return OrientedRelationship(source_dataset=ends[0], to=ends[1], column_pairs=[(f"{name}_id", "id")],
                                    join_type=JoinType.LEFT, cardinality=None, name=name, declaring_dataset="orders")
    orders = SlayerDataset(name="orders", source="orders", data_source="ds")
    customers = SlayerDataset(name="customers", source="customers", data_source="ds")
    assert home_reading._path_text(orders, [edge("buyer")], back=0) == "orders → customers (buyer)"
    assert home_reading._path_text(orders, [edge("payer")], back=0) == "orders → customers (payer)"
    assert home_reading._path_text(customers, [edge("buyer", back=True)], back=1) == "customers ← orders (buyer)"


async def test_a_reference_read_several_times_is_announced_once(engine) -> None:
    resp = await engine.execute({**OWN_ROUTE, "filter": ["nation.name <> 'ITALY'"]})
    assert len(path_notices(resp, "nation.name", NEW_OWN_ROUTE, OLD_OWN_ROUTE)) == 1


async def test_a_home_reading_the_same_path_is_silent(backend: str) -> None:
    async with seeded_exec_engine(dialect=backend, seed=lambda p: seed_backend(backend, p, REGIONS_TABLES),
                                  datasets=REGIONS_DATASETS) as (eng, _):
        for population in ({}, {"population": "regions"}):
            resp = await eng.execute({**population, "dimensions": ["regions.name"],
                                      "metrics": ["orders.total_revenue"]})
            assert scheduled_notices(resp) == []


async def test_a_back_read_along_the_former_path_is_silent(engine) -> None:
    # The home `part` reads `lineitem.orders.customer` back over `part ← lineitem`, as it always did.
    resp = await engine.execute(_query("lineitem", ROOTED_SEGMENT, "count_distinct(lineitem.part.brand)"))
    assert table(resp, "d", "n") == rows(("AUTOMOBILE", 2), ("BUILDING", 4))
    assert scheduled_notices(resp) == []


async def test_a_written_route_whose_former_and_new_paths_are_one_path_is_silent(engine) -> None:
    resp = await engine.execute(_query("lineitem", "lineitem.partsupp.supplier.name",
                                       "count_distinct(lineitem.partsupp.part.brand)"))
    assert scheduled_notices(resp) == []


async def test_a_stored_query_is_silent(engine) -> None:
    await engine.create_dataset_from_query(query=OWN_ROUTE, name="nation_suppliers")
    resp = await engine.execute({"population": "nation_suppliers",
                                 "dimensions": [{"field": "nation_suppliers.d", "alias": "d"}],
                                 "metrics": [{"metric": "sum(nation_suppliers.n)", "alias": "n"}]})
    assert table(resp, "d", "n") == rows(("BRAZIL", 3), ("FRANCE", 2), ("GERMANY", 1))
    assert scheduled_notices(resp) == []
    by_name = await engine.execute("nation_suppliers")
    assert table(by_name, "d", "n") == rows(("BRAZIL", 3), ("FRANCE", 2), ("GERMANY", 1))
    assert scheduled_notices(by_name) == []
