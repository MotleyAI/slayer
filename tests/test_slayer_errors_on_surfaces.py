"""Spec: results/errors › REST answers a SLayer error with its class; The remote client raises a SLayer error as its
class; MCP and the CLI report a SLayer error by its class.

``encode_error`` / ``decode_error`` in ``slayer.core.errors`` are the one encoder and decoder of REST's error body.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient
from mcp.server.mcpserver.exceptions import ToolError

from slayer.api.server import create_app
from slayer.client.slayer_client import SlayerClient
from slayer.core import errors
from slayer.core.errors import (
    MeasureTypeError, OssieQueryError, SchemaDriftError, SlayerError, SlayerSqlSyntaxError, UnrelatedDatasetError,
)
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.mcp.server import create_mcp_server
from tests._cli_inprocess import run_cli_in_process
from tests._ossie_l3_binding_fixtures import retail_store, routed
from tests._slayer_sql_fixtures import run, scott_engine
from tests._slayer_sql_suggestion_fixtures import shop_engine
from tests._slayer_sql_surfaces import MEASURE_MISUSE, open_store, scott_store, store_dir

TOP = "SELECT emp.deptno, AGG(emp.top_sal) AS t FROM scott_model.emp GROUP BY 1 ORDER BY 1"
#: Each SLayer SQL error class → (a statement raising it, its keyword arguments).
RAISING: dict[str, tuple[str, dict[str, Any]]] = {
    "SlayerSqlSyntaxError": ("SELECT FROM WHERE", {}),
    "SlayerSqlParameterError": ("SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE deptno = $1",
                                {"parameters": [10, 20]}),
    "SlayerSqlRelationError": ("SELECT 1 AS x FROM nosuch", {}),
    "SlayerSqlColumnError": ("SELECT nosuch FROM scott_model.emp", {}),
    "MeasureTypeError": (MEASURE_MISUSE, {}),
    "OssieL2RefusalError": ("SELECT deptno, sum_sal FROM scott_model.emp GROUP BY deptno", {"conformance": "ossie"}),
    "SlayerSqlOptionError": (f"WITH EXTEND emp (METRIC top_sal WITH (nosuch = 'x')) {TOP}", {}),
    "SlayerSqlValueError": ("WITH EXTEND emp (METRIC top_sal WITH (expression = (nonportable_dialects = "
                            f"[(dialect = 'OSSIE_SQL_2026', expression = 'max(sal)')]))) {TOP}", {}),
    "UnsupportedSlayerSqlError": ("SELECT AGG(emp.emp_count) AS n", {"conformance": "ossie"}),
    "SetOperationError": ("SELECT deptno FROM scott_model.dept UNION SELECT dname FROM scott_model.dept", {}),
    "GroupingSetError": ("SELECT GROUPING(sal) FROM scott_model.emp GROUP BY ROLLUP (deptno)", {}),
    "SubqueryShapeError": ("SELECT ename, (SELECT deptno, job FROM scott_model.emp WHERE empno = 7839) AS k "
                           "FROM scott_model.emp", {}),
    "SubqueryCardinalityError": ("SELECT ename, (SELECT x.ename FROM scott_model.emp x WHERE x.deptno = e.deptno) "
                                 "AS other FROM scott_model.emp e", {}),
}
#: SLayer SQL errors carrying a guess, over the shop store: id → (statement, class, attributes it must carry).
SUGGESTING: dict[str, tuple[str, str, dict[str, Any]]] = {
    "relation": ("SELECT 1 AS x FROM ordrs", "SlayerSqlRelationError", {"suggestion": "Did you mean 'orders'?"}),
    "column": ("SELECT SUM(order_totl) FROM orders", "SlayerSqlColumnError",
               {"suggestion": "Did you mean 'order_total'?"}),
    "keyword relation": ("SELECT 1 AS x FROM order", "SlayerSqlSyntaxError",
                         {"suggestion": "Did you mean 'orders'?", "relation_word": "order"}),
}
UNREACHED = {"population": "emp", "dimensions": ["salgrade.grade"], "metrics": ["emp.emp_count"]}


def encode(error: BaseException) -> dict[str, Any]:
    return getattr(errors, "encode_error")(error)


def decode(body: dict[str, Any]) -> SlayerError:
    return getattr(errors, "decode_error")(body)


def public(error: BaseException) -> dict[str, Any]:
    return {k: v for k, v in vars(error).items() if not k.startswith("_")}


@pytest.fixture(scope="module")
def scott_base(tmp_path_factory: pytest.TempPathFactory) -> Path:
    base = tmp_path_factory.mktemp("errors_scott")
    asyncio.run(scott_store(base))
    return base


@pytest.fixture
def rest(scott_base: Path) -> Iterator[TestClient]:
    with TestClient(create_app(storage=open_store(scott_base))) as client:
        yield client


async def _local_error(base: Path, text: str, **kwargs: Any) -> BaseException:
    client = SlayerClient(storage=open_store(base))
    with pytest.raises(SlayerError) as raised:
        await client.execute_slayer_sql(text, **kwargs)
    return raised.value


# --------------------------------------------------------------------------- #
# The one encoder and decoder
# --------------------------------------------------------------------------- #
@pytest.fixture(scope="module")
def raised_errors(tmp_path_factory: pytest.TempPathFactory) -> dict[str, BaseException]:
    async def collect() -> dict[str, BaseException]:
        out: dict[str, BaseException] = {}
        async with scott_engine("duckdb", tmp_path_factory.mktemp("errors_engine")) as engine:
            for name, (text, kwargs) in RAISING.items():
                try:
                    await run(engine, text, **kwargs)
                except SlayerError as error:
                    out[name] = error
        return out

    return asyncio.run(collect())


@pytest.mark.parametrize("name", sorted(RAISING))
def test_every_slayer_sql_error_round_trips_through_the_codec(raised_errors: dict[str, BaseException],
                                                              name: str) -> None:
    error = raised_errors[name]
    assert type(error).__name__ == name
    body = json.loads(json.dumps(encode(error)))
    assert body["error"] == name
    assert body["detail"] == str(error)
    back = decode(body)
    assert type(back) is type(error)
    assert str(back) == str(error)
    assert public(back) == public(error)


@pytest.fixture(scope="module")
def shop_base(tmp_path_factory: pytest.TempPathFactory) -> Path:
    base = tmp_path_factory.mktemp("errors_shop")

    async def build() -> None:
        async with shop_engine("duckdb", base):
            pass

    asyncio.run(build())
    return base


@pytest.mark.parametrize("case", sorted(SUGGESTING))
async def test_a_guess_round_trips_through_the_codec(shop_base: Path, case: str) -> None:
    text, name, carried = SUGGESTING[case]
    error = await _local_error(shop_base, text)
    assert type(error).__name__ == name
    assert {k: getattr(error, k, None) for k in carried} == carried
    body = json.loads(json.dumps(encode(error)))
    back = decode(body)
    assert type(back) is type(error)
    assert str(back) == str(error)
    assert public(back) == public(error)


@pytest.mark.parametrize("case", sorted(SUGGESTING))
async def test_a_guess_round_trips_over_http(shop_base: Path, monkeypatch: pytest.MonkeyPatch, case: str) -> None:
    text, name, carried = SUGGESTING[case]
    local = await _local_error(shop_base, text)
    routed(monkeypatch, create_app(storage=open_store(shop_base)))
    client = SlayerClient(url="http://testserver")
    with pytest.raises(SlayerError) as remote:
        await client.execute_slayer_sql(text)
    assert type(remote.value).__name__ == name
    assert {k: getattr(remote.value, k, None) for k in carried} == carried
    assert public(remote.value) == public(local)


def test_an_attribute_the_codec_cannot_write_goes_as_its_text() -> None:
    error = SlayerError("boom")
    error.thing = object()  # type: ignore[attr-defined]
    body = json.loads(json.dumps(encode(error)))
    assert isinstance(body["attributes"]["thing"], str)


def test_the_cause_and_traceback_are_never_sent() -> None:
    try:
        try:
            raise RuntimeError("secret-pw")
        except RuntimeError as cause:
            raise MeasureTypeError(construct="sal", clause="SELECT", reason="r", hint="h") from cause
    except MeasureTypeError as error:
        text = json.dumps(encode(error))
    assert "secret-pw" not in text
    assert "Traceback" not in text


def test_an_unknown_class_decodes_as_a_slayer_error() -> None:
    back = decode({"detail": "it failed", "error": "NoSuchError", "attributes": {}})
    assert type(back) is SlayerError
    assert str(back) == "it failed"


def test_only_slayers_own_classes_are_looked_up() -> None:
    back = decode({"detail": "it failed", "error": "KeyboardInterrupt", "attributes": {}})
    assert type(back) is SlayerError


def test_a_private_class_decodes_as_a_slayer_error() -> None:
    back = decode({"detail": "it failed", "error": "_ConstructError", "attributes": {}})
    assert type(back) is SlayerError


@pytest.mark.parametrize("attributes", [["x"], "x", 3], ids=["list", "text", "number"])
def test_malformed_attributes_still_decode_the_class(attributes: Any) -> None:
    back = decode({"detail": "it failed", "error": "MeasureTypeError", "attributes": attributes})
    assert type(back) is MeasureTypeError
    assert str(back) == "it failed"


# --------------------------------------------------------------------------- #
# REST
# --------------------------------------------------------------------------- #
def test_a_statement_error(rest: TestClient) -> None:
    measure = rest.post("/sql", json={"sql": MEASURE_MISUSE})
    assert measure.status_code == 400
    body = measure.json()
    assert body["error"] == "MeasureTypeError"
    assert (body["attributes"]["construct"], body["attributes"]["clause"]) == ("sal", "SELECT")
    assert body["detail"].startswith("MeasureTypeError: ")
    syntax = rest.post("/sql", json={"sql": "SELECT FROM WHERE"})
    assert syntax.status_code == 400
    assert syntax.json()["error"] == "SlayerSqlSyntaxError"
    assert syntax.json()["attributes"]["position"] == 7
    assert syntax.json()["detail"].startswith("SlayerSqlSyntaxError: ")


async def test_the_rest_detail_is_the_errors_message(scott_base: Path, rest: TestClient) -> None:
    local = await _local_error(scott_base, MEASURE_MISUSE)
    assert rest.post("/sql", json={"sql": MEASURE_MISUSE}).json()["detail"] == str(local)


async def test_a_native_query_error(scott_base: Path, rest: TestClient) -> None:
    async with scott_engine("duckdb", scott_base / "native") as engine:
        with pytest.raises(UnrelatedDatasetError) as raised:
            await engine.execute(UNREACHED)
    response = rest.post("/query", json=UNREACHED)
    assert response.status_code == 400
    assert response.json()["detail"] == str(raised.value)
    assert response.json()["error"] == "UnrelatedDatasetError"
    assert response.json()["attributes"]["summary"] == raised.value.summary


def test_shaped_bodies_are_kept(tmp_path: Path, rest: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    with TestClient(create_app(storage=asyncio.run(retail_store(tmp_path)))) as client:
        strict = client.post("/query", params={"conformance": "ossie"}, json={"metrics": ["orders.no_such_metric"]})
    assert strict.status_code == 400
    assert strict.json()["detail"]["code"] == "E_NAME_NOT_FOUND"
    unknown = rest.post("/query", json={"population": "emp", "metrics": ["emp.emp_count"], "no_such_key": 1})
    assert unknown.status_code == 422
    assert "no_such_key" in unknown.text

    async def _drifted(self: SlayerQueryEngine, *args: Any, **kwargs: Any) -> Any:
        raise SchemaDriftError(datasets=["emp"], to_delete=[], original=RuntimeError("boom"))

    monkeypatch.setattr(SlayerQueryEngine, "execute", _drifted)
    drift = rest.post("/query", json={"population": "emp", "metrics": ["emp.emp_count"]})
    assert drift.status_code == 422
    assert drift.json()["detail"]["error"] == "schema_drift"


def test_a_request_error_raised_before_the_engine_takes_the_slayer_error_body(rest: TestClient) -> None:
    response = rest.post("/query", json={"population": "emp", "metrics": ["emp.emp_count"],
                                         "refine": {"dimensions": ["emp.job"]}})
    assert response.status_code == 400, response.text
    assert response.json()["error"] == "QueryInputError"
    assert "'refine' requires 'name'" in response.json()["detail"]


# --------------------------------------------------------------------------- #
# The remote client
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("name", sorted(RAISING))
async def test_every_slayer_sql_error_round_trips(scott_base: Path, monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    text, kwargs = RAISING[name]
    local = await _local_error(scott_base, text, **kwargs)
    routed(monkeypatch, create_app(storage=open_store(scott_base)))
    client = SlayerClient(url="http://testserver")
    with pytest.raises(SlayerError) as remote:
        await client.execute_slayer_sql(text, **kwargs)
    with pytest.raises(SlayerError) as remote_sync:
        await asyncio.to_thread(client.execute_slayer_sql_sync, text, **kwargs)
    for error in (remote.value, remote_sync.value):
        assert type(error) is type(local), error
        assert type(error).__name__ == name
        assert str(error) == str(local)
        assert public(error) == public(local)


async def test_a_typed_error_over_http(scott_base: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    local = await _local_error(scott_base, MEASURE_MISUSE)
    routed(monkeypatch, create_app(storage=open_store(scott_base)))
    client = SlayerClient(url="http://testserver")
    with pytest.raises(MeasureTypeError) as remote:
        await client.execute_slayer_sql(MEASURE_MISUSE)
    assert public(remote.value) == public(local)


def test_an_unknown_class(monkeypatch: pytest.MonkeyPatch) -> None:
    def answer(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(400, json={"detail": "it failed", "error": "NoSuchError", "attributes": {}})

    transport = httpx.MockTransport(answer)
    real = httpx.Client
    monkeypatch.setattr(httpx, "Client", lambda *_a, **_k: real(transport=transport, base_url="http://testserver"))
    client = SlayerClient(url="http://testserver")
    with pytest.raises(SlayerError) as raised:
        client.execute_slayer_sql_sync("SELECT 1 AS n")
    assert type(raised.value) is SlayerError
    assert str(raised.value) == "it failed"


async def test_a_native_query_error_over_http(scott_base: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    local = SlayerClient(storage=open_store(scott_base))
    with pytest.raises(UnrelatedDatasetError) as here:
        await local.query(UNREACHED)
    routed(monkeypatch, create_app(storage=open_store(scott_base)))
    remote = SlayerClient(url="http://testserver")
    with pytest.raises(UnrelatedDatasetError) as there:
        await remote.query(UNREACHED)
    with pytest.raises(UnrelatedDatasetError):
        await asyncio.to_thread(remote.query_sync, UNREACHED)
    assert str(there.value) == str(here.value)


async def test_a_strict_refusal_is_still_an_ossie_query_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    routed(monkeypatch, create_app(storage=await retail_store(tmp_path)))
    client = SlayerClient(url="http://testserver")
    with pytest.raises(OssieQueryError) as raised:
        await client.query({"metrics": ["orders.no_such_metric"]}, conformance="ossie")
    assert raised.value.code == "E_NAME_NOT_FOUND"


# --------------------------------------------------------------------------- #
# MCP and the CLI
# --------------------------------------------------------------------------- #
async def test_a_statement_error_on_mcp_and_the_cli(scott_base: Path) -> None:
    server = create_mcp_server(storage=open_store(scott_base), _seed_help=False)
    with pytest.raises(ToolError) as raised:
        await server.call_tool(name="query", arguments={"sql": MEASURE_MISUSE})
    assert str(raised.value).removeprefix("Error executing tool query: ").startswith("MeasureTypeError: ")
    result = await asyncio.to_thread(run_cli_in_process, ["query", "--sql", MEASURE_MISUSE,
                                                          "--storage", str(store_dir(scott_base))])
    assert result.returncode == 1
    lines = result.stderr.splitlines()
    assert len(lines) == 1, result.stderr
    assert lines[0].startswith("Error: MeasureTypeError: ")


async def test_a_native_query_error_on_mcp_and_the_cli(scott_base: Path) -> None:
    server = create_mcp_server(storage=open_store(scott_base), _seed_help=False)
    with pytest.raises(ToolError) as raised:
        await server.call_tool(name="query", arguments={"query": UNREACHED})
    assert str(raised.value).removeprefix("Error executing tool query: ").startswith("UnrelatedDatasetError: ")
    result = await asyncio.to_thread(run_cli_in_process, ["query", json.dumps(UNREACHED),
                                                          "--storage", str(store_dir(scott_base))])
    assert result.returncode == 1
    assert result.stderr.splitlines()[0].startswith("Error: UnrelatedDatasetError: ")


def test_syntax_errors_keep_their_class_on_the_client(scott_base: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    routed(monkeypatch, create_app(storage=open_store(scott_base)))
    client = SlayerClient(url="http://testserver")
    with pytest.raises(SlayerSqlSyntaxError) as raised:
        client.execute_slayer_sql_sync("SELECT FROM WHERE")
    assert raised.value.position == 7
