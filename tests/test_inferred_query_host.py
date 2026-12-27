"""An inferred query's host is read from its dimensions and the datasets it names, never from its metrics (spec:
queries/population › An inferred query does not depend on which dataset hosts it).

Seeds: Appendix B (``tests/_dev2212_fixtures.py``), its parallel variant and the routing seed
(``tests/_inferred_host_fixtures.py``), and the linkage seed (``tests/_linkage_seed.py``).
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from typing import Any

import pytest

from slayer.core.errors import PartitionKeyError, UnresolvableDimensionRelationshipError
from slayer.core.query import SlayerQuery

from tests._dev2212_fixtures import BACKENDS, kinds, rows, run, seed_engine, table
from tests._inferred_host_fixtures import (
    Planning, observing, parallel_engine, payer_engine, result_rows, routing_engine,
)
from tests._linkage_seed import OID, OS, SID, linkage_engine

R, REV, RET = "customers.region", "orders.total_revenue", "returns.total_returns"
COUNT_CUSTOMER = {"metric": "count(orders.customer.*)", "alias": "n"}
COUNT_REGIONS = {"metric": "count(regions.*)", "alias": "n"}
COUNT_CUSTOMERS = {"metric": "count(customers.*)", "alias": "c"}
#: Reached from ``regions`` along ``customers`` and along ``managers ← orders``; from ``orders`` along one path.
VIA_CUSTOMERS = "customers.regions.name"
#: A sibling stage over the unrelated ``tickets``, and the identity it is hosted under.
ISL = {"name": "isl", "population": "tickets", "dimensions": [{"field": "upper(tickets.ticket_id)", "alias": "code"}]}
TOP = {"metric": "max(isl.code)", "alias": "top"}
SIBLING = "__slayer_stage_isl"


@pytest.fixture
def planning(monkeypatch: pytest.MonkeyPatch) -> Iterator[Planning]:
    with observing(monkeypatch) as seen:
        yield seen


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


class TestTheHostIsMetricFree:
    METRICS: dict[str, list[Any]] = {
        "own_home": ["customers.customer_count"],
        "joined_home": [REV],
        "two_homes": [REV, RET],
        "re_aggregation": [{"metric": "avg(sum(orders.amount, partition_by=[customers.customer_id]))", "alias": "a"}],
        "transform": [REV, {"metric": f"rank({REV}, direction='desc')", "alias": "r"}],
    }

    @pytest.mark.parametrize("metrics", list(METRICS))
    @pytest.mark.parametrize(("dimension", "host"), [(R, "customers"), ("orders.status", "orders")])
    async def test_a_dimension_list_has_one_host_under_every_metric_list(
            self, planning: Planning, backend: str, dimension: str, host: str, metrics: str) -> None:
        async with seed_engine(backend) as eng:
            await run(eng, dimensions=[dimension], metrics=self.METRICS[metrics])
        assert planning.host() == host

    @pytest.mark.parametrize(("metrics", "host"), [
        ([REV], "orders"),
        (["tickets.ticket_count", REV], "tickets"),
        ([RET, REV], "returns"),
        ([REV, "tickets.ticket_count"], "orders"),
    ], ids=["one_home", "tickets_first", "returns_first", "orders_first"])
    async def test_no_dimensions_host_at_the_first_dataset_a_metric_names(
            self, planning: Planning, backend: str, metrics: list[str], host: str) -> None:
        async with seed_engine(backend) as eng:
            await run(eng, metrics=metrics)
        assert planning.host() == host

    @pytest.mark.parametrize(("root", "host"), [
        ({"metrics": [TOP]}, SIBLING),
        ({"metrics": [TOP, REV]}, "orders"),
        ({"metrics": [TOP], "filters": ["orders.amount > 60"]}, "orders"),
    ], ids=["sibling_only", "stored_after_a_sibling", "stored_in_a_filter"])
    async def test_no_dimensions_host_at_a_stored_dataset_before_a_sibling(
            self, planning: Planning, backend: str, root: dict[str, Any], host: str) -> None:
        async with seed_engine(backend) as eng:
            await eng.execute([SlayerQuery.model_validate(ISL), SlayerQuery.model_validate(root)])
        assert planning.host() == host

    @pytest.mark.parametrize("dimensions", [[OID, SID], [SID, OID]])
    async def test_a_linkage_is_hosted_at_its_reader(self, planning: Planning, backend: str,
                                                     dimensions: list[str]) -> None:
        # The reader, orders, is not the linkage's first dataset in name order (items).
        async with linkage_engine(backend) as eng:
            await run(eng, dimensions=dimensions, metrics=[{"metric": OS, "alias": "v"}])
        assert planning.host() == "orders"


class TestAReferenceThroughTheHome:
    async def test_a_dimension_through_the_home_is_read_off_its_row(self, backend: str) -> None:
        # The home's cells are its own rows' values; no cell is the anchor's alone (a customer with no order).
        async with seed_engine(backend, orphan=True) as eng:
            resp = await run(eng, dimensions=["customers.orders.status"],
                             metrics=[{"metric": "sum(customers.orders.amount)", "alias": "s"}])
        assert table(resp, "customers.orders.status", "s") == rows(("completed", 150), ("open", 570))
        assert resp.row_sources == ["orders"]


class TestParallelRelationships:
    async def test_a_measure_homed_across_one_of_two_parallel_relationships(self, backend: str) -> None:
        async with parallel_engine(backend) as eng:
            resp = await run(eng, dimensions=["orders.order_id"], metrics=[COUNT_CUSTOMER])
        assert table(resp, "orders.order_id", "n") == rows(
            ("O1", 1), ("O2", 1), ("O3", 1), ("O4", 1), (None, 1))
        assert (resp.population, resp.row_sources) == ("orders", ["customers"])

    async def test_the_same_measure_grouped_by_another_field_of_the_anchor(self, backend: str) -> None:
        async with parallel_engine(backend) as eng:
            resp = await run(eng, dimensions=["orders.status"], metrics=[COUNT_CUSTOMER])
        assert table(resp, "orders.status", "n") == rows(("completed", 2), ("open", 2), (None, 1))

    async def test_a_named_population_keeps_its_own_rows(self, backend: str) -> None:
        async with parallel_engine(backend) as eng:
            resp = await run(eng, population="orders", dimensions=["orders.order_id"], metrics=[COUNT_CUSTOMER])
        assert table(resp, "orders.order_id", "n") == rows(("O1", 1), ("O2", 1), ("O3", 1), ("O4", 1), ("O5", 0))

    async def test_adding_a_metric_never_changes_how_a_dimension_resolves(self, backend: str) -> None:
        async with parallel_engine(backend) as eng:
            alone = await run(eng, dimensions=["orders.order_id"], metrics=[REV])
            both = await run(eng, dimensions=["orders.order_id"], metrics=[REV, COUNT_CUSTOMER])
        revenue = [("O1", 100), ("O2", 200), ("O3", 50), ("O4", 300), ("O5", 70)]
        assert table(alone, "orders.order_id", REV) == rows(*revenue)
        assert table(both, "orders.order_id", REV, "n") == rows(
            *((o, v, 0 if o == "O5" else 1) for o, v in revenue), (None, None, 1))
        assert both.row_sources == ["customers", "orders"]

    async def test_a_warning_names_the_dimension_as_written(self, backend: str) -> None:
        async with parallel_engine(backend) as eng:
            resp = await run(eng, dimensions=["orders.order_id"], metrics=[COUNT_CUSTOMER])
        assert [w.dimensions for w in kinds(resp, "associated")] == [["orders.order_id"]]


def _refusal(reference: str, *paths: str) -> str:
    """Today's ambiguity refusal of ``reference`` from ``regions``, naming each of its ``paths``."""
    return (rf"Cannot resolve dimension '{re.escape(reference)}': not a valid relationship path from 'regions'\."
            rf".*spell the path: {', '.join(re.escape(repr(p)) for p in paths)}")


AMOUNT = _refusal("orders.amount", "regions.managers.orders.amount", "regions.customers.orders.amount")
ROW_AMOUNT = _refusal("orders.row_amount", "regions.managers.orders.row_amount", "regions.customers.orders.row_amount")
NAME = _refusal(VIA_CUSTOMERS, "regions.customers.regions.name", "regions.managers.orders.customers.regions.name")
CUSTOMER_ID = _refusal("orders.customer_id", "regions.managers.orders.customer_id",
                       "regions.customers.orders.customer_id")
FILL_ID = _refusal("customers.customer_id", "regions.customers.customer_id",
                   "regions.managers.orders.customers.customer_id")


class TestTheRoutingSeed:
    async def test_a_filter_the_anchor_cannot_route_restricts_the_home(self, backend: str) -> None:
        async with routing_engine(backend) as eng:
            resp = await run(eng, dimensions=["regions.name"], metrics=[REV], filters=["orders.amount > 60"])
        assert table(resp, "regions.name", REV) == rows(("North", 100), ("South", 300))

    async def test_the_same_filter_is_refused_when_the_anchors_rows_are_read(self, backend: str) -> None:
        async with routing_engine(backend) as eng:
            with pytest.raises(UnresolvableDimensionRelationshipError, match=AMOUNT):
                await run(eng, dimensions=["regions.name"], metrics=[COUNT_REGIONS], filters=["orders.amount > 60"])


#: position → (the query's other keys beside ``regions.name`` and its metrics, the metrics beside the anchor's
#: revenue, the rows with ``regions.name`` first, the refusal once ``regions``' rows are read).
POSITIONS: dict[str, tuple[dict[str, Any], list[Any], list[tuple], str]] = {
    # passes today: the stage is re-hosted at orders
    "field_filter": ({"filters": ["orders.amount > 60"]}, [], [("North", 100), ("South", 300)], AMOUNT),
    # passes today: the stage is re-hosted at orders
    "order_key": ({"order": [{"field": VIA_CUSTOMERS}]}, [], [("North", 150), ("South", 300)], NAME),
    # passes today: the stage is re-hosted at orders
    "row_window_key": ({"filters": ["ROW_NUMBER() OVER (PARTITION BY orders.customer_id "
                                    "ORDER BY orders.amount DESC) = 1"]}, [], [("North", 150), ("South", 300)],
                       CUSTOMER_ID),
    # fails today: the bind under regions refuses it before the stage is re-hosted
    "query_window_key": ({}, [{"metric": f"RANK() OVER (PARTITION BY {VIA_CUSTOMERS} ORDER BY sum(orders.amount) "
                                         "DESC)", "alias": "w"}], [("North", 150, 1), ("South", 300, 1)], NAME),
    # passes today: the stage is re-hosted at orders
    "ranking_key": ({"filters": [f"RANK() OVER (ORDER BY {VIA_CUSTOMERS}) = 1"]}, [], [("North", 150)], NAME),
    # passes today: the stage is re-hosted at orders; a row-valued saved metric reads its field through the route
    "saved_row_metric_filter": ({"extensions": [{"dataset": "orders", "metrics": [{"name": "row_amount",
                                                                                   "expression": "amount"}]}],
                                 "filters": ["orders.row_amount > 60"]}, [], [("North", 100), ("South", 300)],
                                ROW_AMOUNT),
}
#: fails today: the bind under regions refuses the fill values before the stage is re-hosted
FILL = {"metric": "avg(coalesce(sum(orders.amount, partition_by=plus(fill(orders.customer_id, "
                  "customers.customer_id))), 0))", "alias": "f"}


class TestADeferredRoutingError:
    @pytest.mark.parametrize("position", list(POSITIONS))
    async def test_a_reference_the_anchor_cannot_route_is_read_at_the_home(self, backend: str,
                                                                          position: str) -> None:
        extra, metrics, expected, _ = POSITIONS[position]
        async with routing_engine(backend) as eng:
            resp = await run(eng, dimensions=["regions.name"], metrics=[REV, *metrics], **extra)
        keys = ["regions.name", REV, *(m["alias"] for m in metrics)]
        assert table(resp, *keys) == rows(*expected)
        if "order" in extra:
            assert [r["regions.name"] for r in resp.data] == [e[0] for e in expected]

    @pytest.mark.parametrize("position", list(POSITIONS))
    async def test_it_is_refused_once_the_anchors_rows_are_read(self, backend: str, position: str) -> None:
        extra, metrics, _, refusal = POSITIONS[position]
        async with routing_engine(backend) as eng:
            with pytest.raises(UnresolvableDimensionRelationshipError, match=refusal):
                await run(eng, dimensions=["regions.name"], metrics=[COUNT_REGIONS, REV, *metrics], **extra)

    async def test_fill_values_the_anchor_cannot_route_are_read_at_the_home(self, backend: str) -> None:
        async with routing_engine(backend) as eng:
            resp = await run(eng, dimensions=["regions.name"], metrics=[FILL])
        assert table(resp, "regions.name", "f") == rows(("North", 50), ("South", 100))

    async def test_fill_values_are_refused_once_the_anchors_rows_are_read(self, backend: str) -> None:
        async with routing_engine(backend) as eng:
            with pytest.raises(UnresolvableDimensionRelationshipError, match=FILL_ID):
                await run(eng, dimensions=["regions.name"], metrics=[COUNT_REGIONS, FILL])

    async def test_a_computed_dimensions_reference_anchors_the_query(self, backend: str) -> None:
        # Its dataset joins the dimension anchor, so the anchor reaches it by one path.
        async with routing_engine(backend) as eng:
            resp = await run(eng, dimensions=["regions.region_id", {"field": f"upper({VIA_CUSTOMERS})", "alias": "u"}],
                             metrics=[REV])
        assert table(resp, "regions.region_id", "u", REV) == rows(("r1", "NORTH", 150), ("r2", "SOUTH", 300))
        assert resp.population == "customers"


#: Anchored at ``customers``; from ``orders`` the host's route and the written route meet at a revisit.
PAYER = "customers.orders.payer_id"
SUM_AMOUNT = {"metric": "sum(orders.amount)", "alias": "s"}
#: position → the query, hosted at ``orders`` and homed there.
JUNCTIONS: dict[str, dict[str, Any]] = {
    "filter": {"metrics": [SUM_AMOUNT], "filters": [f"{PAYER} = 1"]},
    "filter_beside_a_grain": {"dimensions": ["orders.order_id"], "metrics": [{"metric": "count(orders.*)",
                                                                               "alias": "n"}],
                              "filters": [f"{PAYER} = 1"]},
    "partition_key": {"dimensions": ["orders.order_id"],
                      "metrics": [{"metric": f"sum(orders.amount, partition_by=[{PAYER}])", "alias": "p"}]},
    "filter_spelled_as_a_metric_source": {"dimensions": ["orders.payer_id"],
                                          "metrics": [{"metric": "sum(customers.orders.amount)", "alias": "s"}],
                                          "filters": ["customers.orders.amount > 10"]},
}


#: position → its rows, each reference read from ``orders`` as written.
JUNCTION_ROWS: dict[str, list[tuple]] = {
    "filter": [(57.0,)],
    "filter_beside_a_grain": [(10.0, 1.0), (13.0, 1.0)],
    "filter_spelled_as_a_metric_source": [(1.0, 50.0), (2.0, 170.0), (4.0, None)],
}


class TestAJunctionCycle:
    @pytest.mark.parametrize("position", list(JUNCTION_ROWS))
    async def test_a_written_route_meeting_the_hosts_route_runs(self, backend: str, position: str) -> None:
        async with payer_engine(backend) as eng:
            resp = await run(eng, **JUNCTIONS[position])
        assert result_rows(resp) == JUNCTION_ROWS[position]

    async def test_a_partition_key_over_the_route_is_not_determined_by_the_grain(self, backend: str) -> None:
        async with payer_engine(backend) as eng:
            with pytest.raises(PartitionKeyError):
                await run(eng, **JUNCTIONS["partition_key"])

    async def test_a_dimensionless_filter_reads_the_same_under_every_metric_list(self, backend: str) -> None:
        # With count(customers.*) first the host is customers, where the filter binds.
        async with payer_engine(backend) as eng:
            alone = await run(eng, **JUNCTIONS["filter"])
            beside = await run(eng, metrics=[COUNT_CUSTOMERS, SUM_AMOUNT], filters=[f"{PAYER} = 1"])
        assert table(alone, "s") == table(beside, "s")
