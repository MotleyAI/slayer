"""A root-less query whose items anchor at sibling stages is inferred over those stages.

Spec: queries/population › Inference fails closed (Sibling-anchored stage refs).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from tests._dev2476_fixtures import BACKENDS, FLIGHT_CARRIER, dim, extended, flights_engine, link, metric, rows_of, run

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
