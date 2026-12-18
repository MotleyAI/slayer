"""Concept queries on every surface, stored, refined, under Layer 3 and as SLayer SQL.

Spec: ontologies/concept-queries › A query names an ontology (A concept query on every surface); Stored queries,
refinement and conformances. lang/extensions › Trailing settings set a query's settings (The ontology setting).
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.client.slayer_client import SlayerClient
from slayer.core.query import QueryRefinement, SlayerQuery
from slayer.mcp.server import create_mcp_server
from tests._cli_inprocess import run_cli_in_process
from tests._dataset_access_fixtures import mcp_text
from tests._dev2217_fixtures import strict_error
from tests._dev2243_fixtures import STORAGES
from tests._dev2474_fixtures import FLIGHTS, FLIGHTS_DS
from tests._dev2476_fixtures import (
    AIRPORT_DEPARTURE_DELAY, BACKENDS, PEOPLE, PEOPLE_DS, concept_query, dim, documents_engine, flights_engine, metric,
    people, rows_of, run, table,
)
from tests._slayer_sql_fixtures import BASE_ERROR, converted, refused, result_rows
from tests._slayer_sql_fixtures import run as run_sql
from tests._slayer_sql_roundtrip import round_trip_problem, to_slayer_sql

BY_CARRIER = concept_query(dimensions=[dim("Flight.operated_by.name", "name")],
                           metrics=[metric("count(Flight.*)", "n")])
BY_CARRIER_ROWS = [("American", 4), ("Delta", 2)]
DELAYS = concept_query(dimensions=[dim("Airport.code", "code"), dim("Airport.average_departure_delay", "d")])
STATEMENT = ("SELECT Carrier.name, count(Flight.*) AS n FROM Carrier GROUP BY 1 "
             "WITH (ontology = 'Flights', native_names = TRUE)")
#: A root-less stage over a concept stage; ``Person`` is mapped from ``PERSONS``, so only the rewrite reads it.
INCOMES = [{"name": "p", "ontology": PEOPLE, "dimensions": [dim("Person.nr", "nr"), dim("Person.earns", "income")]},
           {"dimensions": ["p.nr", "p.income"]}]
INCOME_ROWS = [(1, 4000.0), (2, 8000.0), (3, 9000.0), (4, 50000.0)]


# --------------------------------------------------------------------------- #
# Every surface
# --------------------------------------------------------------------------- #
def test_the_field_is_on_the_query_object() -> None:
    assert SlayerQuery.model_validate(BY_CARRIER).model_dump(exclude_none=True)["ontology"] == FLIGHTS
    assert "ontology" in SlayerQuery.model_json_schema()["properties"]
    assert SlayerQuery.model_validate({"population": "FLIGHT"}).model_dump(exclude_none=True).get("ontology") is None


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_concept_query_on_every_surface(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A concept query on every surface."""
    async with flights_engine(backend, tmp_path) as engine:
        storage = engine.storage
        assert await rows_of(engine, BY_CARRIER) == BY_CARRIER_ROWS
        assert table((await SlayerClient(storage=storage).query(BY_CARRIER)).data) == BY_CARRIER_ROWS
        rest = TestClient(create_app(storage=storage)).post("/query", json=BY_CARRIER)
        assert rest.status_code == 200, rest.text
        assert table(rest.json()["data"]) == BY_CARRIER_ROWS
        decoded = json.loads(await mcp_text(storage, "query", query=BY_CARRIER, format="json"))
        assert table(decoded["data"] if isinstance(decoded, dict) else decoded) == BY_CARRIER_ROWS
    cli = run_cli_in_process(["query", json.dumps(BY_CARRIER), "--format", "json", "--storage",
                              str(tmp_path / "store")])
    assert cli.returncode == 0, cli.stderr
    printed = json.loads(cli.stdout)
    assert table(printed["data"] if isinstance(printed, dict) else printed) == BY_CARRIER_ROWS


async def test_a_rest_query_list(tmp_path: Path) -> None:
    final = {"population": "per_carrier", "metrics": [metric("max(per_carrier.n)", "most")]}
    stages = [{**BY_CARRIER, "name": "per_carrier"}, final]
    async with flights_engine("duckdb", tmp_path) as engine:
        rest = TestClient(create_app(storage=engine.storage)).post("/query", json={"queries": stages})
        assert rest.status_code == 200, rest.text
        assert table(rest.json()["data"]) == [(4,)]


async def test_the_mcp_query_tool_describes_the_field(tmp_path: Path) -> None:
    async with flights_engine("duckdb", tmp_path) as engine:
        server: Any = create_mcp_server(storage=engine.storage)
        try:
            [tool] = [t for t in await server.list_tools() if t.name == "query"]
        finally:
            await server._slayer_engine.aclose()
    assert "ontology" in tool.model_dump_json()


# --------------------------------------------------------------------------- #
# Stored queries and refinement
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_a_stored_concept_query(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A stored concept query."""
    async with flights_engine("duckdb", tmp_path, kind=kind) as engine:
        await engine.create_dataset_from_query(DELAYS, name="delays")
        stored = await engine.storage.get_dataset("delays", data_source=FLIGHTS_DS)
        assert stored is not None
        [written] = [q.model_dump(mode="json", exclude_none=True) for q in stored.source_queries or []]
        assert written["ontology"] == FLIGHTS
        assert [d["field"] for d in written["dimensions"]] == ["Airport.code", "Airport.average_departure_delay"]
        assert "population" not in written or written["population"] == "Airport"
        worst = {"population": "delays", "metrics": [metric("max(delays.d)", "worst")]}
        assert await rows_of(engine, worst) == [(max(AIRPORT_DEPARTURE_DELAY.values()),)]
        assert await rows_of(engine, "delays", "code", "d") == [("ATL", 15.0), ("BOS", None), ("DCA", 35.0),
                                                              ("SEA", None)]


async def test_a_stored_concept_stage(tmp_path: Path) -> None:
    stages = [{**BY_CARRIER, "name": "per_carrier"},
              {"population": "per_carrier", "metrics": [metric("max(per_carrier.n)", "most")]}]
    async with flights_engine("duckdb", tmp_path) as engine:
        await engine.create_dataset_from_query(stages, name="busiest")
        assert await rows_of(engine, "busiest") == [(4,)]


async def test_a_stored_concept_query_is_validated_when_saved(tmp_path: Path) -> None:
    async with flights_engine("duckdb", tmp_path) as engine:
        broken = concept_query(dimensions=["Flight.rout"])
        with pytest.raises(Exception, match="rout"):
            await engine.create_dataset_from_query(broken, name="broken")
        assert await engine.storage.get_dataset("broken", data_source=FLIGHTS_DS) is None


async def test_a_refinement_of_a_saved_concept_query(tmp_path: Path) -> None:
    """Spec scenario: A refinement of a saved concept query."""
    async with flights_engine("duckdb", tmp_path) as engine:
        await engine.create_dataset_from_query(DELAYS, name="delays")
        refined = await run(engine, "delays", refine={"filter": "Airport.city.name = 'Atlanta'"})
    assert table(refined.data, "code", "d") == [("ATL", 15.0)]


async def test_a_stored_list_with_a_root_less_stage_over_a_concept_stage(tmp_path: Path) -> None:
    async with documents_engine(people(), "duckdb", tmp_path) as engine:
        await engine.create_dataset_from_query(INCOMES, name="incomes")
        assert await rows_of(engine, "incomes", data_source=PEOPLE_DS) == INCOME_ROWS


async def test_a_list_holding_a_concept_query_is_stored_unpinned(tmp_path: Path) -> None:
    async with documents_engine(people(), "duckdb", tmp_path) as engine:
        await engine.create_dataset_from_query(INCOMES, name="incomes")
        stored = await engine.storage.get_dataset("incomes", data_source=PEOPLE_DS)
    assert stored is not None
    assert stored.source_queries is not None
    last = stored.source_queries[-1]
    assert isinstance(last, SlayerQuery)
    assert last.population is None


async def test_a_refinement_of_a_root_less_stage_over_a_concept_stage(tmp_path: Path) -> None:
    async with documents_engine(people(), "duckdb", tmp_path) as engine:
        await engine.create_dataset_from_query(INCOMES, name="incomes")
        refined = await rows_of(engine, "incomes", data_source=PEOPLE_DS, refine={"filter": "p.nr > 2"})
    assert refined == INCOME_ROWS[2:]


async def test_a_stored_concept_query_has_its_column_types_probed(tmp_path: Path) -> None:
    query = {"ontology": PEOPLE, "dimensions": [dim("Person.nr", "nr")],
             "metrics": [metric("sum(Person.earns)", "income")]}
    async with documents_engine(people(), "duckdb", tmp_path) as engine:
        await engine.create_dataset_from_query(query, name="incomes")
        types = await engine.get_result_column_types("incomes", data_source=PEOPLE_DS)
    assert sorted(types) == ["income", "nr"]


def test_a_refinement_cannot_set_the_ontology() -> None:
    """Spec scenario: A refinement cannot set the ontology."""
    with pytest.raises(ValueError, match="ontology"):
        QueryRefinement.model_validate({"ontology": FLIGHTS, "filters": "Airport.code = 'ATL'"})


async def test_layer_3_refuses_the_field(tmp_path: Path) -> None:
    """Spec scenario: Layer 3 refuses the field."""
    async with flights_engine("duckdb", tmp_path) as engine:
        await strict_error(engine, {"ontology": FLIGHTS, "metrics": ["Flight.id"]}, "E_INVALID_QUERY",
                           data_source=FLIGHTS_DS)


# --------------------------------------------------------------------------- #
# SLayer SQL
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_statement_and_back(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A statement and back."""
    async with flights_engine(backend, tmp_path) as engine:
        text = to_slayer_sql(BY_CARRIER)
        assert "ontology = 'Flights'" in text
        assert "native_names = TRUE" in text
        assert sorted(result_rows(await run_sql(engine, text))) == BY_CARRIER_ROWS
        assert await round_trip_problem(engine, BY_CARRIER, data_source=FLIGHTS_DS) is None


async def test_a_concept_stage_list_round_trips(tmp_path: Path) -> None:
    stages: list[SlayerQuery | dict[str, Any]] = [{**BY_CARRIER, "name": "per_carrier"},
              {"population": "per_carrier", "metrics": [metric("max(per_carrier.n)", "most")]}]
    async with flights_engine("duckdb", tmp_path) as engine:
        text = to_slayer_sql(stages)
        assert text.count("ontology = 'Flights'") == 1
        assert result_rows(await run_sql(engine, text)) == [(4,)]
        assert await round_trip_problem(engine, stages, data_source=FLIGHTS_DS) is None


async def test_the_ontology_setting(tmp_path: Path) -> None:
    """Spec scenario: The ontology setting (lang/extensions)."""
    async with flights_engine("duckdb", tmp_path) as engine:
        [query] = await converted(engine, STATEMENT)
        assert (query["ontology"], query["population"]) == (FLIGHTS, "Carrier")
        without = STATEMENT.replace(", native_names = TRUE", "")
        assert "ontology" in str(await refused(engine, without, BASE_ERROR))
        wrong_type = STATEMENT.replace("'Flights'", "TRUE")
        assert "ontology" in str(await refused(engine, wrong_type, BASE_ERROR))


async def test_the_ontology_setting_in_a_cte(tmp_path: Path) -> None:
    text = ("WITH per_carrier AS (SELECT Flight.operated_by.name AS name, count(Flight.*) AS n FROM Flight GROUP BY 1 "
            "WITH (ontology = 'Flights', native_names = TRUE)) "
            "SELECT max(per_carrier.n) AS most FROM per_carrier WITH (native_names = TRUE)")
    async with flights_engine("duckdb", tmp_path) as engine:
        stage, final = await converted(engine, text)
        assert stage["ontology"] == FLIGHTS
        assert "ontology" not in final
        assert result_rows(await run_sql(engine, text)) == [(4,)]


async def test_layer_2_refuses_the_setting(tmp_path: Path) -> None:
    async with flights_engine("duckdb", tmp_path) as engine:
        await refused(engine, STATEMENT, BASE_ERROR, conformance="ossie-l2")
