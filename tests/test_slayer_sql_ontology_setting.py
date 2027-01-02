"""A concept query as a SLayer SQL statement: the trailing setting ``ontology``, on its own.

Spec: lang/extensions › Trailing settings set a query's settings (The ontology setting; A concept and a dataset in one
statement). ontologies/concept-queries › Stored queries, refinement and conformances (A statement and back; A concept
statement written by hand; A dataset is not visible in a concept statement).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from slayer.core.errors import SlayerError
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2474_fixtures import FLIGHTS
from tests._dev2476_fixtures import (
    BACKENDS, PEOPLE_DS, ROUTE_DEPARTURE_DELAY, concept_query, dim, documents_engine, flights_engine, metric, people,
    rows_of, table,
)
from tests._slayer_sql_fixtures import converted, parse_statement, seal_database
from tests._slayer_sql_fixtures import run as run_sql
from tests._slayer_sql_roundtrip import to_slayer_sql

SETTING = "WITH (ontology = 'Flights')"
SELECT_BY_CARRIER = "SELECT Carrier.name, AGG(count(Flight.*)) AS n"
#: The concept query of ``A concept query on every surface``.
BY_CARRIER = concept_query(dimensions=[dim("Flight.operated_by.name", "name")],
                           metrics=[metric("count(Flight.*)", "n")])
BY_CARRIER_ROWS = [("American", 4), ("Delta", 2)]
BY_CITY = ("SELECT Flight.route.departure.city.name AS city, COUNT(*) AS n FROM Flight GROUP BY 1 "
           "WITH (ontology = 'Flights')")
PER_ROUTE = ("WITH per_route AS (SELECT Route.id AS route, avg(Flight.departure_delay) AS d GROUP BY 1 "
             "WITH (ontology = 'Flights')) SELECT max(per_route.d) AS worst FROM per_route")
PEOPLE_SETTING = "WITH (ontology = 'People')"
#: ``PERSONS`` is a dataset of the datasource and no concept of ``People``.
HIDDEN_DATASET = {
    "in FROM": f"SELECT PERSONS.nr AS nr FROM PERSONS {PEOPLE_SETTING}",
    "as the head of a name": f"SELECT Person.nr AS nr FROM Person WHERE PERSONS.earns > 1 {PEOPLE_SETTING}",
    "as the head of a name, no FROM": f"SELECT PERSONS.nr AS nr {PEOPLE_SETTING}",
}


async def _statement_rows(engine: SlayerQueryEngine, text: str) -> list[tuple[Any, ...]]:
    return table((await run_sql(engine, text)).data)


def _setting_keys(text: str) -> list[list[str]]:
    """The keys of each trailing ``WITH (…)`` of ``text``: its CTE bodies', then the outermost query's."""
    statement = parse_statement(text)
    queries = [*(cte.query for cte in getattr(statement, "ctes", ())), statement]
    return [[entry.key.name for entry in query.settings.entries] for query in queries if query.settings is not None]


# --------------------------------------------------------------------------- #
# lang/extensions › The ontology setting
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("source", [" FROM Carrier", ""], ids=["with FROM", "without FROM"])
async def test_the_ontology_setting_alone(tmp_path: Path, backend: str, source: str) -> None:
    """Spec scenario: The ontology setting."""
    text = f"{SELECT_BY_CARRIER}{source} GROUP BY 1 {SETTING}"
    async with flights_engine(backend, tmp_path) as engine:
        [query] = await converted(engine, text)
        assert query["ontology"] == FLIGHTS
        assert query.get("population") == ("Carrier" if source else None)
        want = await rows_of(engine, query)
        assert want
        assert await _statement_rows(engine, text) == want


async def test_a_concept_cte_beside_a_dataset_query(tmp_path: Path) -> None:
    """Spec scenario: A concept and a dataset in one statement."""
    stages = [concept_query(name="per_route", dimensions=[dim("Route.id", "route")],
                            metrics=[metric("avg(Flight.departure_delay)", "d")]),
              {"population": "per_route", "metrics": [metric("max(per_route.d)", "worst")]}]
    async with flights_engine("duckdb", tmp_path) as engine:
        stage, final = await converted(engine, PER_ROUTE)
        assert stage["ontology"] == FLIGHTS
        assert "ontology" not in final
        assert await _statement_rows(engine, PER_ROUTE) == await rows_of(engine, stages) == [
            (max(ROUTE_DEPARTURE_DELAY.values()),)]


# --------------------------------------------------------------------------- #
# ontologies/concept-queries › Stored queries, refinement and conformances
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_printed_concept_query_carries_the_ontology_alone(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A statement and back."""
    text = to_slayer_sql(BY_CARRIER)
    assert _setting_keys(text) == [["ontology"]], text
    assert "ontology = 'Flights'" in text
    async with flights_engine(backend, tmp_path) as engine:
        assert await _statement_rows(engine, text) == await rows_of(engine, BY_CARRIER) == BY_CARRIER_ROWS


async def test_a_printed_concept_stage_list_carries_the_ontology_alone(tmp_path: Path) -> None:
    stages: list[Any] = [{**BY_CARRIER, "name": "per_carrier"},
                         {"population": "per_carrier", "metrics": [metric("max(per_carrier.n)", "most")]}]
    text = to_slayer_sql(stages)
    assert _setting_keys(text) == [["ontology"]], text
    async with flights_engine("duckdb", tmp_path) as engine:
        assert await _statement_rows(engine, text) == [(4,)]


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_concept_statement_written_by_hand(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A concept statement written by hand."""
    query = concept_query(dimensions=[dim("Flight.route.departure.city.name", "city")],
                          metrics=[metric("count(Flight.*)", "n")])
    async with flights_engine(backend, tmp_path) as engine:
        assert await _statement_rows(engine, BY_CITY) == await rows_of(engine, query) == [
            ("Arlington", 3), ("Atlanta", 3)]


@pytest.mark.parametrize("place", sorted(HIDDEN_DATASET))
async def test_a_dataset_is_not_visible_in_a_concept_statement(tmp_path: Path, place: str) -> None:
    """Spec scenario: A dataset is not visible in a concept statement."""
    async with documents_engine(people(), "duckdb", tmp_path) as engine:
        assert await rows_of(engine, {"population": "PERSONS", "dimensions": ["PERSONS.nr"]},
                             data_source=PEOPLE_DS) == [(1,), (2,), (3,), (4,)]
        assert table((await run_sql(engine, f"SELECT Person.nr AS nr FROM Person {PEOPLE_SETTING}")).data) == [
            (1,), (2,), (3,), (4,)]
        with pytest.MonkeyPatch.context() as patch:
            seal_database(patch)
            with pytest.raises(SlayerError) as raised:
                await run_sql(engine, HIDDEN_DATASET[place])
    assert "PERSONS" in str(raised.value), raised.value


async def test_the_setting_still_takes_text_only(tmp_path: Path) -> None:
    async with flights_engine("duckdb", tmp_path) as engine:
        with pytest.raises(SlayerError, match="ontology"):
            await run_sql(engine, f"{SELECT_BY_CARRIER} FROM Carrier GROUP BY 1 WITH (ontology = TRUE)")
