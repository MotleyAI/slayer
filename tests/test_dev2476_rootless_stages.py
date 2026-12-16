"""A root-less query whose items anchor at sibling stages is inferred over those stages.

Spec: queries/population › Inference fails closed (Sibling-anchored stage refs).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from slayer.core.errors import PopulationErrorReason, PopulationInferenceError
from slayer.engine.stage_ordering import USER_STAGE_PREFIX
from tests._dev1866_fixtures import make_chain_exec_engine
from tests._dev2476_fixtures import (
    BACKENDS, FLIGHT_CARRIER, dim, extended, flights_engine, link, metric, rows_of, run, table,
)

pytestmark = pytest.mark.parametrize("backend", BACKENDS)

STAGES: list[dict[str, Any]] = [
    {"name": "carriers", "population": "CARRIER", "dimensions": [dim("CARRIER.code", "k0")]},
    {"name": "names", "population": "CARRIER", "dimensions": [dim("CARRIER.code", "k0"), dim("CARRIER.name", "v")]},
    {"name": "operated", "population": "FLIGHT",
     "dimensions": [dim("FLIGHT.id", "k0"), dim("FLIGHT.carrier_code", "r0")]},
]
LINKS = [extended("carriers", link("names", ["k0"], ["k0"], cardinality="many_to_one")),
         extended("operated", link("carriers", ["r0"], ["k0"], cardinality="many_to_one"))]
BY_NAME = {"dimensions": [dim("names.v", "name")], "metrics": [metric("count(operated.r0)", "n")], "extensions": LINKS}
OVER_DATASETS = {"dimensions": [dim("CARRIER.name", "name")], "metrics": [metric("count(FLIGHT.carrier_code)", "n")],
                 "extensions": [extended("FLIGHT", FLIGHT_CARRIER)]}


async def test_sibling_anchored_stage_refs(tmp_path: Path, backend: str) -> None:
    """Spec scenario: Sibling-anchored stage refs."""
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, [*STAGES, BY_NAME]) == await rows_of(engine, OVER_DATASETS) == [
            ("American", 4), ("Delta", 2)]
        response = await run(engine, [*STAGES, BY_NAME])
    assert (response.population, response.population_inferred) == ("names", True)


async def test_dimensions_alone_anchor_at_the_stage(tmp_path: Path, backend: str) -> None:
    query = {"dimensions": [dim("carriers.k0", "code"), dim("names.v", "name")], "extensions": LINKS}
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, [*STAGES, query]) == [("AA", "American"), ("DL", "Delta"), ("UA", "United")]


async def test_a_root_less_non_final_stage(tmp_path: Path, backend: str) -> None:
    final = {"population": "per_name", "metrics": [metric("max(per_name.n)", "most")]}
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, [*STAGES, {**BY_NAME, "name": "per_name"}, final]) == [(4,)]


async def test_a_stage_no_item_anchors_at_is_never_a_candidate(tmp_path: Path, backend: str) -> None:
    """The stage reaches both datasets in one hop each, as close as ``FLIGHT``; the anchor stays a dataset."""
    visits = {"name": "visits", "population": "FLIGHT",
              "dimensions": [dim("FLIGHT.carrier_code", "carrier"), dim("FLIGHT.route_id", "route")]}
    query = {"dimensions": [dim("CARRIER.name", "name"), dim("ROUTE.name", "route")], "extensions": [
        extended("visits", link("CARRIER", ["carrier"], ["code"], cardinality="many_to_one"),
                 link("ROUTE", ["route"], ["id"], cardinality="many_to_one")),
        extended("FLIGHT", FLIGHT_CARRIER, link("ROUTE", ["route_id"], ["id"], cardinality="many_to_one"))]}
    async with flights_engine(backend, tmp_path) as engine:
        assert (await run(engine, [visits, query])).population == "FLIGHT"


async def test_a_stage_reached_by_the_edge_it_inherits_anchors_the_rows(backend: str) -> None:
    """A sibling stage passing ``customer_id`` through inherits ``orders → customers``, so it determines both
    dimensions; ``id`` in its grain keeps that edge many-to-one."""
    stage = {"name": "s1", "population": "orders", "dimensions": ["orders.customer_id", "orders.id"],
             "metrics": [metric("sum(orders.amount)", "total")]}
    dimensions = ["s1.customer_id", "customers.region"]
    async for engine in make_chain_exec_engine(backend):
        inferred = await run(engine, [stage, {"dimensions": dimensions}], data_source=None)
        named = await run(engine, [stage, {"population": "s1", "dimensions": dimensions}], data_source=None)
        assert (inferred.population, inferred.population_inferred) == ("s1", True)
        assert table(inferred.data) == table(named.data) != []


async def test_a_sibling_grouped_by_an_edges_key_ties_with_its_target(backend: str) -> None:
    """Spec scenario: A sibling grouped by an edge's key ties with its target."""
    stage = {"name": "s1", "population": "orders", "dimensions": ["orders.customer_id"],
             "metrics": [metric("sum(orders.amount)", "total")]}
    dimensions = ["s1.customer_id", "customers.region"]
    async for engine in make_chain_exec_engine(backend):
        with pytest.raises(PopulationInferenceError) as refused:
            await run(engine, [stage, {"dimensions": dimensions}], data_source=None)
        assert refused.value.reason is PopulationErrorReason.TIE
        assert sorted(c.removeprefix(USER_STAGE_PREFIX) for c in refused.value.candidates) == ["customers", "s1"]
        named = await run(engine, [stage, {"population": "s1", "dimensions": dimensions}], data_source=None)
        assert table(named.data) != []


async def test_a_product_names_the_stage_as_written(backend: str) -> None:
    stage = {"name": "s1", "population": "orders", "dimensions": ["orders.status"]}
    async for engine in make_chain_exec_engine(backend):
        response = await run(engine, [stage, {"dimensions": ["s1.status", "regions.name"]}], data_source=None)
        assert "s1" in (response.population or "")
        assert "__slayer" not in (response.population or "")


async def test_a_root_less_stage_over_a_sibling_names_its_columns_as_a_written_one_does(
        tmp_path: Path, backend: str) -> None:
    first = {"name": "first", "population": "FLIGHT", "dimensions": ["FLIGHT.carrier_code"]}
    second = {"name": "second", "dimensions": ["first.carrier_code"]}
    reader = {"population": "second", "dimensions": ["second.carrier_code"]}
    async with flights_engine(backend, tmp_path) as engine:
        inferred = await rows_of(engine, [first, second, reader])
        assert inferred == await rows_of(engine, [first, {**second, "population": "first"}, reader])
