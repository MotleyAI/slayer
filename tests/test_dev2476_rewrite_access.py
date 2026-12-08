"""A concept query is rewritten into an ordinary query, and reads only what its caller may see.

Spec: ontologies/concept-queries › A concept query is rewritten into an ordinary query; A concept query reads only
what its caller may see.

Contract: ``slayer.ontology.rewrite.rewrite_concept_queries(entries, *, use)`` takes a query list's entries and the
caller's ``StoredUse`` and returns the entries the engine plans.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from slayer.core.policy import ColumnFilterRuleset, SessionPolicy
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.base import StorageBackend
from tests._dev2474_fixtures import FLIGHTS_DS, example, hide, load, view
from tests._dev2476_fixtures import (
    BACKENDS, FLIGHT_CARRIER, concept_error, concept_query, dim, extended, flights_engine, link, metric, read_names,
    rewritten, rows_of, run,
)

N = metric("count(Flight.*)", "n")
BY_CARRIER = concept_query(dimensions=[dim("Flight.operated_by.name", "name")], metrics=[N])
HIDDEN = ("AIRCRAFT", "serial_nr", "nr_seats")
CONCEPTS = [c["concept"] for c in load(example("flights.ontology.yaml"))["ontology"]]


# --------------------------------------------------------------------------- #
# The rewrite
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("query", [
    BY_CARRIER,
    concept_query(dimensions=[dim("Airport.code", "code"), dim("Airport.average_departure_delay", "d")]),
    concept_query(population="Route", dimensions=[dim("Route.id", "route")],
                  metrics=[metric("count(Route.Flight.id)", "n")]),
], ids=["a path", "a derived relationship", "a reverse hop"])
async def test_the_rewritten_entries_read_only_datasets_and_stages(tmp_path: Path, query: dict[str, Any]) -> None:
    async with flights_engine("duckdb", tmp_path) as engine:
        use = await engine.storage.ontology_use(FLIGHTS_DS)
        datasets = set(await engine.storage.list_datasets(FLIGHTS_DS))
        entries = rewritten([query], use)
        direct = await rows_of(engine, query)
        assert await rows_of(engine, entries) == direct
    stages = {e.name for e in entries if e.name}
    assert len(entries) > 1
    assert all(getattr(e, "ontology", None) is None for e in entries)
    for entry in entries:
        assert read_names(entry) <= datasets | stages | {"time_spine"}, entry
    taken = {d.lower() for d in datasets} | {c.lower() for c in CONCEPTS}
    assert not {s.lower() for s in stages} & taken


async def test_an_ordinary_entry_is_left_as_written(tmp_path: Path) -> None:
    ordinary = {"name": "per_route", "population": "FLIGHT", "dimensions": [dim("FLIGHT.route_id", "route")],
                "metrics": [metric("count(FLIGHT.*)", "n")]}
    final = concept_query(population="per_route", metrics=[metric("max(per_route.n)", "most")])
    async with flights_engine("duckdb", tmp_path) as engine:
        entries = rewritten([ordinary, final], await engine.storage.ontology_use(FLIGHTS_DS))
        assert await rows_of(engine, [ordinary, final]) == [(3,)]
    assert entries[0] == SlayerQuery.model_validate(ordinary)


async def test_generated_stage_names_avoid_user_stages(tmp_path: Path) -> None:
    async with flights_engine("duckdb", tmp_path) as engine:
        use = await engine.storage.ontology_use(FLIGHTS_DS)
        generated = {e.name for e in rewritten([BY_CARRIER], use) if e.name}
        taken = sorted(generated)[0]
        user = {"name": taken, "population": "CARRIER", "dimensions": [dim("CARRIER.code", "code")]}
        entries = rewritten([user, BY_CARRIER], use)
        assert await rows_of(engine, [user, BY_CARRIER]) == [("American", 4), ("Delta", 2)]
    assert [e.name for e in entries].count(taken) == 1


@pytest.mark.parametrize("backend", BACKENDS)
async def test_row_level_security_applies(tmp_path: Path, backend: str) -> None:
    """Spec scenario: Row-level security applies."""
    policy = SessionPolicy(ruleset=ColumnFilterRuleset(column="carrier_code", value="DL", on_unapplicable="pass"))
    async with flights_engine(backend, tmp_path, engine_kwargs={"policy": policy}) as engine:
        assert await rows_of(engine, concept_query(metrics=[N])) == [(2,)]
        assert await rows_of(engine, {"population": "FLIGHT", "metrics": [metric("count(FLIGHT.*)", "n")]}) == [(2,)]


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_root_less_concept_query(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A root-less concept query."""
    query = concept_query(dimensions=[dim("Carrier.name", "name")],
                          metrics=[metric("count(Flight.operated_by.code)", "n")])
    hand = {"dimensions": [dim("CARRIER.name", "name")], "metrics": [metric("count(FLIGHT.carrier_code)", "n")],
            "extensions": [extended("FLIGHT", FLIGHT_CARRIER)]}
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, query) == await rows_of(engine, hand) == [("American", 4), ("Delta", 2)]
        assert (await run(engine, query)).population_inferred is True


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_forward_reference(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A forward reference."""
    early = concept_query(name="early", population="late", dimensions=[dim("late.code", "code")],
                          filter=["late.code <> 'UA'"])
    late = {"name": "late", "population": "CARRIER", "dimensions": [dim("CARRIER.code", "code")]}
    final = {"population": "early", "dimensions": [dim("early.code", "code")]}
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, [early, late, final]) == [("AA",), ("DL",)]


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_query_local_relationship_from_a_stage_to_a_concept(tmp_path: Path, backend: str) -> None:
    stage = concept_query(name="per_carrier", population="Flight", dimensions=[dim("Flight.operated_by.code", "code")],
                          metrics=[N])
    final = concept_query(population="per_carrier", dimensions=[dim("Carrier.name", "name"), dim("per_carrier.n", "n")],
                          extensions=[extended("per_carrier", link("Carrier", ["code"], ["code"],
                                                                   cardinality="many_to_one"))])
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, [stage, final]) == [("American", 4), ("Delta", 2)]


async def test_dry_run_and_explain_show_the_rewritten_query(tmp_path: Path) -> None:
    async with flights_engine("duckdb", tmp_path) as engine:
        dry = await run(engine, BY_CARRIER, dry_run=True)
        explained = await run(engine, BY_CARRIER, explain=True)
    assert dry.data == []
    assert "FLIGHTS" in (dry.sql or "")
    assert "CARRIERS" in (dry.sql or "")
    assert explained.data or explained.sql


# --------------------------------------------------------------------------- #
# Access
# --------------------------------------------------------------------------- #
async def caller_of(storage: StorageBackend, *tags: str) -> SlayerQueryEngine:
    return SlayerQueryEngine(storage=view(storage, *tags))


def said(response: Any) -> str:
    return " ".join([response.sql or "", str(response.data), *(w.model_dump_json() for w in response.warnings)])


async def test_a_hidden_datasets_concept(tmp_path: Path) -> None:
    """Spec scenario: A hidden dataset's concept."""
    async with flights_engine("duckdb", tmp_path) as engine:
        await hide(engine.storage, "AIRCRAFT", data_source=FLIGHTS_DS)
        caller = await caller_of(engine.storage)
        try:
            with concept_error("not_mapped", "Aircraft", absent=HIDDEN):
                await run(caller, concept_query(dimensions=["Aircraft.tailnum"]))
            with concept_error("not_mapped", "Manufacturer", absent=HIDDEN):
                await run(caller, concept_query(metrics=[metric("count(Manufacturer.*)", "n")]))
            with concept_error("not_mapped", "Aircraft", absent=HIDDEN):
                await run(caller, concept_query(dimensions=["Flight.aircraft.tailnum"], metrics=[N]))
        finally:
            await caller.aclose()
        cleared = await caller_of(engine.storage, "secret")
        try:
            assert len(await rows_of(cleared, concept_query(dimensions=[dim("Aircraft.tailnum", "tail")]))) == 7
        finally:
            await cleared.aclose()


async def test_the_visible_part_still_answers(tmp_path: Path) -> None:
    """Spec scenario: The visible part still answers."""
    async with flights_engine("duckdb", tmp_path) as engine:
        await hide(engine.storage, "AIRCRAFT", data_source=FLIGHTS_DS)
        caller = await caller_of(engine.storage)
        try:
            assert await rows_of(caller, BY_CARRIER) == [("American", 4), ("Delta", 2)]
            outputs = [await run(caller, BY_CARRIER), await run(caller, BY_CARRIER, dry_run=True),
                       await run(caller, BY_CARRIER, explain=True)]
        finally:
            await caller.aclose()
    assert not [text for text in map(said, outputs) if any(h in text for h in HIDDEN)]


async def test_the_rewrite_reads_the_callers_view_only(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async with flights_engine("duckdb", tmp_path) as engine:
        await hide(engine.storage, "AIRCRAFT", data_source=FLIGHTS_DS)
        filtered = view(engine.storage)
        use = await filtered.ontology_use(FLIGHTS_DS)

        async def no_text(*_: Any, **__: Any) -> str:
            raise AssertionError("the rewrite read a mapping text")

        monkeypatch.setattr(type(engine.storage), "get_ontology_mapping_text", no_text)
        entries = rewritten([BY_CARRIER], use)
    assert entries
    assert "AIRCRAFT" not in " ".join(e.model_dump_json() for e in entries)
