"""The query shapes a concept query is rewritten into, hand-written over the flights datasets: they pass on today's
engine, so the rewrite needs no new engine capability."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from tests._dev2476_fixtures import (
    AIRPORT_DEPARTURE_DELAY, BACKENDS, dim, extended, flights_engine, link, metric, rows_of,
)

pytestmark = pytest.mark.parametrize("backend", BACKENDS)

#: Every airport code a route names, each once: a union wrapped in an ordinary stage.
CODES: list[dict[str, Any]] = [
    {"name": "origins", "population": "ROUTE", "dimensions": [dim("ROUTE.orig_airport_code", "code")]},
    {"name": "destinations", "population": "ROUTE", "dimensions": [dim("ROUTE.dest_airport_code", "code")]},
    {"name": "either", "operation": "union", "inputs": ["origins", "destinations"]},
    {"name": "codes", "population": "either", "dimensions": [dim("either.code", "code")]},
]
#: Distinct flights and distinct (flight, delay) pairs.
FLIGHT_STAGES: list[dict[str, Any]] = [
    {"name": "c_flight", "population": "FLIGHT", "dimensions": [dim("FLIGHT.id", "k0")],
     "filter": ["(FLIGHT.id) IS NOT NULL"]},
    {"name": "l_delay", "population": "FLIGHT", "dimensions": [dim("FLIGHT.id", "k0"), dim("FLIGHT.dep_delay", "v")],
     "filter": ["(FLIGHT.id) IS NOT NULL", "(FLIGHT.dep_delay) IS NOT NULL"]},
]
TO_DELAY = extended("c_flight", link("l_delay", ["k0"], ["k0"], cardinality="many_to_one"))


async def test_a_union_stage_is_the_source_of_a_relationship(tmp_path: Path, backend: str) -> None:
    query = [*CODES, {"population": "codes", "dimensions": [dim("codes.code", "code"), dim("AIRPORT.city_nm", "city")],
                      "extensions": [extended("codes", link("AIRPORT", ["code"], ["code"],
                                                            cardinality="many_to_one"))]}]
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, query, "code", "city") == [
            ("ATL", "Atlanta"), ("BOS", "Boston"), ("DCA", "Arlington"), ("ZZZ", None)]


async def test_a_union_stage_is_the_target_of_a_relationship(tmp_path: Path, backend: str) -> None:
    query = [*CODES, {"population": "AIRPORT", "dimensions": [dim("AIRPORT.code", "code"), dim("codes.code", "on_route")],
                      "extensions": [extended("AIRPORT", link("codes", ["code"], ["code"],
                                                              cardinality="many_to_one"))]}]
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, query, "code", "on_route") == [
            ("ATL", "ATL"), ("BOS", "BOS"), ("DCA", "DCA"), ("SEA", None)]


async def test_a_negated_existence_test_across_a_to_many_relationship(tmp_path: Path, backend: str) -> None:
    query = {"population": "ROUTE", "dimensions": [dim("ROUTE.id", "route")], "filter": ["FLIGHT.id IS NULL"],
             "extensions": [extended("ROUTE", link("FLIGHT", ["id"], ["route_id"]))]}
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, query, "route") == [("R4",)]


async def test_an_untrusted_to_one_link_reads_as_a_dimension(tmp_path: Path, backend: str) -> None:
    query = [*FLIGHT_STAGES, {"population": "c_flight", "dimensions": [dim("c_flight.k0", "id"), dim("l_delay.v", "d")],
                              "extensions": [TO_DELAY]}]
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, query, "id", "d") == [
            ("F1", 5.0), ("F2", 15.0), ("F3", None), ("F4", 30.0), ("F5", 40.0), ("F6", 25.0)]


async def test_an_untrusted_to_one_link_reads_inside_aggregates(tmp_path: Path, backend: str) -> None:
    query = [*FLIGHT_STAGES, {
        "population": "c_flight", "extensions": [TO_DELAY],
        "metrics": [metric("count(c_flight.*)", "flights"), metric("count(l_delay.v)", "n"), metric("sum(l_delay.v)", "s"),
                    metric("avg(l_delay.v)", "a")]}]
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, query, "flights", "n", "s", "a") == [(6, 5, 115.0, 23.0)]


async def test_a_stage_aggregate_is_read_through_a_link(tmp_path: Path, backend: str) -> None:
    """An aggregate rule's shape: a stage grouped by the role's identifier, joined to the role's objects."""
    hops = [extended("FLIGHT", link("ROUTE", ["route_id"], ["id"], cardinality="many_to_one"))]
    query = [
        {"name": "c_airport", "population": "AIRPORT", "dimensions": [dim("AIRPORT.code", "k0")]},
        {"name": "l_rule", "population": "FLIGHT", "dimensions": [dim("ROUTE.orig_airport_code", "k0")],
         "metrics": [metric("avg(FLIGHT.dep_delay)", "v")], "extensions": hops},
        {"population": "c_airport", "dimensions": [dim("c_airport.k0", "code"), dim("l_rule.v", "d")],
         "extensions": [extended("c_airport", link("l_rule", ["k0"], ["k0"], cardinality="many_to_one"))]},
    ]
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, query, "code", "d") == [
            ("ATL", AIRPORT_DEPARTURE_DELAY["ATL"]), ("BOS", None), ("DCA", AIRPORT_DEPARTURE_DELAY["DCA"]),
            ("SEA", None)]
