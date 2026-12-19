"""Spec: lang/surfaces › REST runs a statement at POST /sql; Positional values cross JSON as scalars or typed values;
The Python client runs a statement."""

from __future__ import annotations

import asyncio
import datetime
import inspect
import json
from collections.abc import Iterator
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.client.slayer_client import SlayerClient
from slayer.core.errors import OssieL2RefusalError, SchemaDriftError
from slayer.engine.query_engine import SlayerQueryEngine
from tests._graphql_fixtures import build_unreachable
from tests._ossie_l3_binding_fixtures import routed
from tests._slayer_sql_fixtures import seal_database
from tests._slayer_sql_surfaces import (
    BARE, BY_DEPT, COUNT, HIRED_AFTER, PARAMETERS_AND_VARIABLES, PAYROLL, SCOTT_DS, TYPED_DATE, VARIABLE_FORMS, VARIABLES,
    assert_one_deprecation, names_ossie, open_store, scott_store, spy_statements,
)

PLUS_TWO = datetime.timezone(datetime.timedelta(hours=2))


@pytest.fixture(scope="module")
def scott_base(tmp_path_factory: pytest.TempPathFactory) -> Path:
    base = tmp_path_factory.mktemp("rest_scott")
    asyncio.run(scott_store(base))
    return base


@pytest.fixture
def rest(scott_base: Path) -> Iterator[TestClient]:
    with TestClient(create_app(storage=open_store(scott_base))) as client:
        yield client


def _rows(body: dict[str, Any]) -> list[tuple[Any, ...]]:
    return [tuple(float(row[c]) if c != "deptno" else row[c] for c in body["columns"]) for row in body["data"]]


# --------------------------------------------------------------------------- #
# POST /sql
# --------------------------------------------------------------------------- #
def test_a_statement_runs(rest: TestClient) -> None:
    response = rest.post("/sql", json={"sql": BY_DEPT})
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["columns"] == ["deptno", "s"]
    assert _rows(body) == [(d, float(s)) for d, s in PAYROLL]
    assert body.get("sql") is None


@pytest.mark.parametrize(("text", "variables"), VARIABLE_FORMS)
def test_parameters_variables_a_datasource_and_a_dry_run(rest: TestClient, monkeypatch: pytest.MonkeyPatch, text: str,
                                                          variables: dict[str, Any]) -> None:
    body = {"sql": text, "parameters": [10], "variables": variables, "data_source": SCOTT_DS}
    answered = rest.post("/sql", json=body)
    assert answered.status_code == 200, answered.text
    assert answered.json()["data"] == [{"n": 2}]
    assert answered.json().get("sql") is None
    seal_database(monkeypatch)
    dry = rest.post("/sql", json={**body, "dry_run": True})
    assert dry.status_code == 200, dry.text
    assert dry.json()["sql"]
    assert dry.json()["data"] == []


def test_explain_returns_the_plan(rest: TestClient) -> None:
    response = rest.post("/sql", json={"sql": COUNT, "explain": True})
    assert response.status_code == 200, response.text
    assert response.json()["sql"]
    assert response.json()["data"]


def test_the_statement_runs_through_the_engine_entry_point(rest: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    calls = spy_statements(monkeypatch)
    response = rest.post("/sql", json={"sql": PARAMETERS_AND_VARIABLES, "parameters": [10], "variables": VARIABLES,
                                       "data_source": SCOTT_DS})
    assert response.status_code == 200, response.text
    assert len(calls) == 1
    call = calls[0]
    assert call["text"] == PARAMETERS_AND_VARIABLES
    assert (list(call["parameters"]), call["data_source"]) == ([10], SCOTT_DS)
    assert (call.get("variables") or {}) == VARIABLES


def test_the_strict_conformance(rest: TestClient) -> None:
    for value in ("ossie", "ossie-l2"):
        response = rest.post("/sql", params={"conformance": value}, json={"sql": BARE})
        assert response.status_code == 400, (value, response.text)
        assert response.json()["error"] == "OssieL2RefusalError"
    layer3 = rest.post("/sql", params={"conformance": "ossie-l3"}, json={"sql": BARE})
    assert layer3.status_code == 400
    assert "slayer" in layer3.text
    assert names_ossie(layer3.text.replace("ossie-l3", ""))


def test_the_deprecated_conformance_answers_with_a_warning(rest: TestClient) -> None:
    old = rest.post("/sql", params={"conformance": "ossie-l2"}, json={"sql": BY_DEPT})
    new = rest.post("/sql", params={"conformance": "ossie"}, json={"sql": BY_DEPT})
    assert old.status_code == 200, old.text
    assert old.json()["data"] == new.json()["data"]
    assert_one_deprecation(old.json()["warnings"], old="ossie-l2")


def test_an_unknown_conformance_names_slayer_and_ossie(rest: TestClient) -> None:
    response = rest.post("/sql", params={"conformance": "strict"}, json={"sql": COUNT})
    assert response.status_code == 400
    assert "slayer" in response.text
    assert names_ossie(response.text)


def test_the_body_is_closed(rest: TestClient) -> None:
    beside = rest.post("/sql", json={"sql": "SELECT 1 AS n", "query": {"population": "emp"}})
    assert beside.status_code == 422
    assert "query" in beside.text
    native = rest.post("/sql", json={"metrics": ["emp.emp_count"]})
    assert native.status_code == 422
    assert "sql" in native.text
    assert "metrics" in native.text


def test_post_query_keeps_taking_native_queries_only(rest: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    calls = spy_statements(monkeypatch)
    response = rest.post("/query", json={"sql": COUNT})
    assert 400 <= response.status_code < 500
    assert calls == []


def test_a_database_failure(tmp_path: Path) -> None:
    with TestClient(create_app(storage=build_unreachable(tmp_path))) as client:
        response = client.post("/sql", json={"sql": "SELECT AGG(revenue) AS r FROM orders"})
    assert response.status_code == 502, response.text
    assert response.json() == {"detail": {"error": "database_error", "kind": "unavailable"}}


def test_schema_drift_keeps_its_422_body(rest: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    async def _drifted(self: SlayerQueryEngine, *args: Any, **kwargs: Any) -> Any:
        raise SchemaDriftError(datasets=["emp"], to_delete=[], original=RuntimeError("boom"))

    monkeypatch.setattr(SlayerQueryEngine, "execute", _drifted)
    response = rest.post("/sql", json={"sql": COUNT})
    assert response.status_code == 422
    assert response.json()["detail"]["error"] == "schema_drift"


# --------------------------------------------------------------------------- #
# Positional values in the JSON form
# --------------------------------------------------------------------------- #
def test_a_typed_date_and_a_text_date(rest: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    calls = spy_statements(monkeypatch)
    for value in (TYPED_DATE, "1981-06-01"):
        response = rest.post("/sql", json={"sql": HIRED_AFTER, "parameters": [value]})
        assert response.status_code == 200, response.text
        assert response.json()["data"] == [{"n": 9}]
    assert [list(c["parameters"]) for c in calls] == [[datetime.date(1981, 6, 1)], ["1981-06-01"]]


def test_a_typed_value_keeps_its_type(rest: TestClient) -> None:
    response = rest.post("/sql", json={"sql": "SELECT $1 AS d, $2 AS x", "parameters": [
        TYPED_DATE, {"type": "decimal", "value": "12345678901234.5678"}]})
    assert response.status_code == 200, response.text
    [row] = json.loads(response.text, parse_float=Decimal)["data"]
    assert str(row["d"]).startswith("1981-06-01")
    assert "12345678901234.5678" in response.text
    assert row["x"] == Decimal("12345678901234.5678")


def test_zoned_values(rest: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    calls = spy_statements(monkeypatch)
    text = "SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE hiredate >= $1"
    zoned = rest.post("/sql", json={"sql": text, "parameters": [
        {"type": "timestamptz", "value": "1981-06-01T10:00:00+02:00"}], "dry_run": True})
    assert zoned.status_code == 200, zoned.text
    [value] = calls[0]["parameters"]
    assert value == datetime.datetime(1981, 6, 1, 10, 0, tzinfo=PLUS_TWO)
    assert value.utcoffset() == datetime.timedelta(hours=2)
    time = rest.post("/sql", json={"sql": text, "parameters": [{"type": "time", "value": "10:00:00+02:00"}]})
    assert time.status_code == 422
    assert "parameter 1" in time.text.lower()


@pytest.mark.parametrize("value", [
    pytest.param({"type": "interval", "value": "1 day"}, id="another type"),
    pytest.param({"type": "date"}, id="no value"),
    pytest.param({"type": "date", "value": "1981-06-01", "zone": "UTC"}, id="an extra key"),
    pytest.param({"type": "date", "value": "June"}, id="an unreadable value"),
    pytest.param([1, 2], id="a list"),
])
def test_malformed_typed_values(rest: TestClient, monkeypatch: pytest.MonkeyPatch, value: Any) -> None:
    calls = spy_statements(monkeypatch)
    seal_database(monkeypatch)
    response = rest.post("/sql", json={"sql": HIRED_AFTER, "parameters": [value]})
    assert response.status_code == 422, response.text
    assert "parameter 1" in response.text.lower()
    assert calls == []



def test_a_non_finite_json_number_is_answered_422_naming_its_position(rest: TestClient,
                                                                       monkeypatch: pytest.MonkeyPatch) -> None:
    calls = spy_statements(monkeypatch)
    seal_database(monkeypatch)
    body = json.dumps({"sql": HIRED_AFTER, "parameters": ["__inf__"]}).replace('"__inf__"', "1e400")
    response = rest.post("/sql", content=body, headers={"content-type": "application/json"})
    assert response.status_code == 422, response.text
    assert "parameter 1" in response.text.lower()
    assert calls == []

# --------------------------------------------------------------------------- #
# The Python client
# --------------------------------------------------------------------------- #
CLIENT_TEXT = "SELECT AGG(emp_count) AS n, $1 AS d FROM scott_model.emp WHERE hiredate > $1"
JUNE = datetime.date(1981, 6, 1)


def test_the_client_signature() -> None:
    for name in ("execute_slayer_sql", "execute_slayer_sql_sync"):
        parameters = inspect.signature(getattr(SlayerClient, name)).parameters
        assert list(parameters) == ["self", "text", "variables", "parameters", "dry_run", "explain", "data_source",
                                    "conformance"]
        assert {p: parameters[p].default for p in list(parameters)[2:]} == {
            "variables": None, "parameters": None, "dry_run": False, "explain": False, "data_source": None,
            "conformance": "slayer"}
        assert all(parameters[p].kind is inspect.Parameter.KEYWORD_ONLY for p in list(parameters)[3:])


def _as_date(value: Any) -> datetime.date:
    return value if isinstance(value, datetime.date) else datetime.date.fromisoformat(str(value)[:10])


async def test_local_and_remote_agree(scott_base: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    storage = open_store(scott_base)
    routed(monkeypatch, create_app(storage=storage))
    responses = []
    for client in (SlayerClient(storage=storage), SlayerClient(url="http://testserver")):
        responses.append(await client.execute_slayer_sql(CLIENT_TEXT, parameters=[JUNE]))
        responses.append(await asyncio.to_thread(client.execute_slayer_sql_sync, CLIENT_TEXT, parameters=[JUNE]))
    for response in responses:
        [row] = response.data
        assert row["n"] == 9
        assert _as_date(row["d"]) == JUNE
        assert response.columns == ["n", "d"]
        assert response.warnings == responses[0].warnings
    local = responses[0].data[0]["d"]
    assert isinstance(local, datetime.date)


async def test_the_remote_client_writes_typed_values(scott_base: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    routed(monkeypatch, create_app(storage=open_store(scott_base)))
    calls = spy_statements(monkeypatch)
    client = SlayerClient(url="http://testserver")
    values = [JUNE, datetime.time(10, 0), datetime.datetime(1981, 6, 1, 10, 0),
              datetime.datetime(1981, 6, 1, 10, 0, tzinfo=PLUS_TWO), Decimal("12345678901234.5678"), "1981-06-01"]
    text = "SELECT " + ", ".join(f"${i} AS c{i}" for i in range(1, len(values) + 1))
    await client.execute_slayer_sql(text, parameters=values, dry_run=True)
    await asyncio.to_thread(client.execute_slayer_sql_sync, text, parameters=values, dry_run=True)
    for call in calls:
        assert list(call["parameters"]) == values
        assert [type(v) for v in call["parameters"]] == [type(v) for v in values]


@pytest.mark.parametrize(("text", "variables"), VARIABLE_FORMS)
async def test_the_client_passes_every_argument(scott_base: Path, monkeypatch: pytest.MonkeyPatch, text: str,
                                                variables: dict[str, Any]) -> None:
    storage = open_store(scott_base)
    routed(monkeypatch, create_app(storage=storage))
    for client in (SlayerClient(storage=storage), SlayerClient(url="http://testserver")):
        response = await client.execute_slayer_sql(text, variables, parameters=[10], data_source=SCOTT_DS)
        assert response.data == [{"n": 2}]
        dry = await client.execute_slayer_sql(COUNT, dry_run=True)
        assert dry.sql
        assert dry.data == []
        assert (await client.execute_slayer_sql(COUNT, explain=True)).data


async def test_the_client_takes_the_conformance(scott_base: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    storage = open_store(scott_base)
    routed(monkeypatch, create_app(storage=storage))
    for client in (SlayerClient(storage=storage), SlayerClient(url="http://testserver")):
        with pytest.raises(OssieL2RefusalError):
            await client.execute_slayer_sql(BARE, conformance="ossie")
        with pytest.raises(OssieL2RefusalError):
            await asyncio.to_thread(client.execute_slayer_sql_sync, BARE, conformance="ossie")
        old = await client.execute_slayer_sql(BY_DEPT, conformance="ossie-l2")
        assert_one_deprecation(old.warnings, old="ossie-l2")
