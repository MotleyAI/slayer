"""The conformance values ``slayer`` and ``ossie``, the deprecated ``ossie-l3`` / ``ossie-l2``, on every surface.

Spec: queries/ossie-l3-binding › The conformance is chosen beside the query (An unknown conformance is refused, The
deprecated spelling); lang/entry-point › The engine runs a SLayer SQL statement (The deprecated spelling, An unknown
conformance, The native entry point does not take ossie-l2).
"""

from __future__ import annotations

import asyncio
import importlib
import json
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from mcp.server.mcpserver.exceptions import ToolError

from slayer.api.server import create_app
from slayer.client.slayer_client import SlayerClient
from slayer.core import enums
from slayer.core.errors import OssieL2RefusalError, OssieQueryError, SlayerError, SlayerSqlSyntaxError
from slayer.mcp.server import create_mcp_server
from tests._cli_inprocess import run_cli_in_process
from tests._engine_helpers import owned_query_engine
from tests._mcp_results import text_blocks
from tests._ossie_l3_binding_fixtures import retail_store, routed
from tests._slayer_sql_fixtures import assert_rows, run, scott_engine, seal_database
from tests._slayer_sql_surfaces import BARE, BY_DEPT, PAYROLL, assert_one_deprecation, deprecations, names_ossie

OSSIE = "ossie"
NATIVE_OLD = "ossie-l3"
STATEMENT_OLD = "ossie-l2"
MISSING = {"metrics": ["orders.no_such_metric"]}
REVENUE = {"metrics": ["orders.total_revenue"]}
UNREADABLE = {"no_such_part": 1}
METHODS = ["query", "sql", "explain"]


def _names_both(error: BaseException) -> None:
    text = str(error)
    assert "slayer" in text, text
    assert names_ossie(text), text


def test_one_conformance_enum_holds_slayer_and_ossie() -> None:
    assert {c.value for c in enums.Conformance} == {"slayer", OSSIE}


@pytest.mark.parametrize("removed", [
    pytest.param(lambda: enums.Conformance.OSSIE_L3, id="Conformance.OSSIE_L3"),
    pytest.param(lambda: enums.Conformance.OSSIE_L2, id="Conformance.OSSIE_L2"),
    pytest.param(lambda: enums.Conformance(NATIVE_OLD), id="Conformance('ossie-l3')"),
    pytest.param(lambda: enums.Conformance(STATEMENT_OLD), id="Conformance('ossie-l2')"),
    pytest.param(lambda: importlib.import_module("slayer.core.enums").SqlConformance, id="SqlConformance"),
])
def test_a_removed_conformance_name_says_what_replaces_it(removed: Callable[[], object]) -> None:
    with pytest.raises((AttributeError, ValueError, ImportError), match=r"was removed: use Conformance\.OSSIE"):
        removed()


def test_importing_sql_conformance_says_what_replaces_it() -> None:
    with pytest.raises(ImportError, match=r"SqlConformance was removed: use Conformance\.OSSIE"):
        exec("from slayer.core.enums import SqlConformance", {})


# --------------------------------------------------------------------------- #
# The engine: native queries
# --------------------------------------------------------------------------- #
async def test_ossie_selects_the_strict_binding_for_a_native_query(tmp_path: Path) -> None:
    async with owned_query_engine(storage=await retail_store(tmp_path)) as engine:
        with pytest.raises(OssieQueryError) as raised:
            await engine.execute(MISSING, conformance=OSSIE)
    assert raised.value.code == "E_NAME_NOT_FOUND"


async def test_the_deprecated_native_spelling_on_the_engine(tmp_path: Path) -> None:
    """The deprecated spelling: ``ossie-l3`` runs under ``ossie`` with one deprecation warning."""
    async with owned_query_engine(storage=await retail_store(tmp_path)) as engine:
        with pytest.raises(OssieQueryError) as raised:
            await engine.execute(MISSING, conformance=NATIVE_OLD)
        old = await engine.execute(REVENUE, conformance=NATIVE_OLD)
        new = await engine.execute(REVENUE, conformance=OSSIE)
    assert raised.value.code == "E_NAME_NOT_FOUND"
    assert (old.columns, old.data) == (new.columns, new.data)
    assert not deprecations(new.warnings)
    assert_one_deprecation(old.warnings, old=NATIVE_OLD)


@pytest.mark.parametrize("value", ["strict", STATEMENT_OLD, "OSSIE-L4", ""])
async def test_an_unknown_conformance_is_refused_on_the_engine(tmp_path: Path, value: str) -> None:
    """An unknown conformance is refused, ``ossie-l2`` included, before the query is read."""
    async with owned_query_engine(storage=await retail_store(tmp_path)) as engine:
        with pytest.raises(SlayerError) as raised:
            await engine.execute(UNREADABLE, conformance=value)
    assert not isinstance(raised.value, OssieQueryError)
    _names_both(raised.value)


# --------------------------------------------------------------------------- #
# The engine: statements
# --------------------------------------------------------------------------- #
@pytest.fixture(scope="module")
def scott_base(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return tmp_path_factory.mktemp("scott_conformance")


async def test_ossie_reads_a_statement_as_layer_2_only(scott_base: Path) -> None:
    async with scott_engine("duckdb", scott_base / "ossie") as engine:
        with pytest.raises(OssieL2RefusalError):
            await run(engine, BARE, conformance=OSSIE)
        assert_rows(await run(engine, BY_DEPT, conformance=OSSIE), PAYROLL, backend="duckdb")


async def test_the_deprecated_statement_spelling_on_the_engine(scott_base: Path) -> None:
    """The deprecated spelling: ``ossie-l2`` returns what ``ossie`` returns, with one deprecation warning."""
    async with scott_engine("duckdb", scott_base / "old") as engine:
        old = await run(engine, BY_DEPT, conformance=STATEMENT_OLD)
        new = await run(engine, BY_DEPT, conformance=OSSIE)
        with pytest.raises(OssieL2RefusalError):
            await run(engine, BARE, conformance=STATEMENT_OLD)
    assert (old.columns, old.data) == (new.columns, new.data)
    assert not deprecations(new.warnings)
    assert_one_deprecation(old.warnings, old=STATEMENT_OLD)


@pytest.mark.parametrize("value", [NATIVE_OLD, "strict"])
async def test_an_unknown_statement_conformance_names_slayer_and_ossie(scott_base: Path, value: str) -> None:
    """An unknown conformance: refused naming ``slayer`` and ``ossie``, and the statement is not read."""
    async with scott_engine("duckdb", scott_base / f"unknown_{value}") as engine:
        with pytest.MonkeyPatch.context() as patch:
            seal_database(patch)
            with pytest.raises(SlayerError) as raised:
                await engine.execute_slayer_sql("not a statement", conformance=value)
    assert not isinstance(raised.value, SlayerSqlSyntaxError)
    _names_both(raised.value)


async def test_the_native_entry_point_does_not_take_ossie_l2(scott_base: Path) -> None:
    async with scott_engine("duckdb", scott_base / "native") as engine:
        with pytest.raises(SlayerError) as raised:
            await engine.execute({"population": "emp", "metrics": ["AGG(emp.emp_count)"]}, conformance=STATEMENT_OLD)
    _names_both(raised.value)


# --------------------------------------------------------------------------- #
# The clients and REST
# --------------------------------------------------------------------------- #
@pytest.fixture
def rest(tmp_path: Path) -> Iterator[TestClient]:
    with TestClient(create_app(storage=asyncio.run(retail_store(tmp_path)))) as client:
        yield client


def test_rest_takes_ossie_in_the_url(rest: TestClient) -> None:
    response = rest.post("/query", params={"conformance": OSSIE}, json=MISSING)
    assert response.status_code == 400
    assert response.json()["detail"]["code"] == "E_NAME_NOT_FOUND"


def test_the_deprecated_spelling_on_rest(rest: TestClient) -> None:
    refused = rest.post("/query", params={"conformance": NATIVE_OLD}, json=MISSING)
    assert refused.status_code == 400
    assert refused.json()["detail"]["code"] == "E_NAME_NOT_FOUND"
    answered = rest.post("/query", params={"conformance": NATIVE_OLD}, json=REVENUE)
    assert answered.status_code == 200, answered.text
    assert answered.json()["data"] == rest.post("/query", params={"conformance": OSSIE}, json=REVENUE).json()["data"]
    assert_one_deprecation(answered.json()["warnings"], old=NATIVE_OLD)


def test_rest_refuses_ossie_l2_for_a_native_query(rest: TestClient) -> None:
    response = rest.post("/query", params={"conformance": STATEMENT_OLD}, json={"metrics": 123})
    assert response.status_code == 400
    assert "slayer" in response.text
    assert names_ossie(response.text.replace(STATEMENT_OLD, ""))


async def _client_refusal(client: SlayerClient, *, conformance: str) -> None:
    with pytest.raises(OssieQueryError) as raised:
        await client.query(MISSING, conformance=conformance)
    assert raised.value.code == "E_NAME_NOT_FOUND"
    with pytest.raises(OssieQueryError) as raised_sync:
        await asyncio.to_thread(client.query_sync, MISSING, conformance=conformance)
    assert raised_sync.value.code == "E_NAME_NOT_FOUND"


async def test_the_deprecated_spelling_on_the_embedded_client(tmp_path: Path) -> None:
    client = SlayerClient(storage=await retail_store(tmp_path))
    await _client_refusal(client, conformance=OSSIE)
    await _client_refusal(client, conformance=NATIVE_OLD)
    assert_one_deprecation((await client.query(REVENUE, conformance=NATIVE_OLD)).warnings, old=NATIVE_OLD)
    sync = await asyncio.to_thread(client.query_sync, REVENUE, conformance=NATIVE_OLD)
    assert_one_deprecation(sync.warnings, old=NATIVE_OLD)


async def test_the_deprecated_spelling_on_the_remote_client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    routed(monkeypatch, create_app(storage=await retail_store(tmp_path)))
    client = SlayerClient(url="http://testserver")
    await _client_refusal(client, conformance=OSSIE)
    await _client_refusal(client, conformance=NATIVE_OLD)
    assert_one_deprecation((await client.query(REVENUE, conformance=NATIVE_OLD)).warnings, old=NATIVE_OLD)
    sync = await asyncio.to_thread(client.query_sync, REVENUE, conformance=NATIVE_OLD)
    assert_one_deprecation(sync.warnings, old=NATIVE_OLD)


@pytest.mark.parametrize("method", METHODS)
async def test_the_embedded_client_refuses_ossie_l2(tmp_path: Path, method: str) -> None:
    client = SlayerClient(storage=await retail_store(tmp_path))
    run, run_sync = getattr(client, method), getattr(client, f"{method}_sync")
    with pytest.raises(SlayerError) as raised:
        await run(UNREADABLE, conformance=STATEMENT_OLD)
    with pytest.raises(SlayerError) as raised_sync:
        await asyncio.to_thread(run_sync, UNREADABLE, conformance=STATEMENT_OLD)
    for error in (raised.value, raised_sync.value):
        assert not isinstance(error, OssieQueryError)
        _names_both(error)


@pytest.mark.parametrize("method", METHODS)
async def test_the_remote_client_refuses_ossie_l2(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                  method: str) -> None:
    routed(monkeypatch, create_app(storage=await retail_store(tmp_path)))
    client = SlayerClient(url="http://testserver")
    run, run_sync = getattr(client, method), getattr(client, f"{method}_sync")
    with pytest.raises(SlayerError) as raised:
        await run(UNREADABLE, conformance=STATEMENT_OLD)
    with pytest.raises(SlayerError) as raised_sync:
        await asyncio.to_thread(run_sync, UNREADABLE, conformance=STATEMENT_OLD)
    for error in (raised.value, raised_sync.value):
        assert not isinstance(error, OssieQueryError)
        _names_both(error)


@pytest.mark.parametrize("method", METHODS)
async def test_the_clients_take_ossie(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, method: str) -> None:
    storage = await retail_store(tmp_path)
    routed(monkeypatch, create_app(storage=storage))
    for client in (SlayerClient(storage=storage), SlayerClient(url="http://testserver")):
        run = getattr(client, method)
        assert await run(REVENUE, conformance=OSSIE)
        with pytest.raises(OssieQueryError):
            await run({"metrics": ["orders.total_revenue"], "limit": 10}, conformance=OSSIE)


# --------------------------------------------------------------------------- #
# MCP and the CLI
# --------------------------------------------------------------------------- #
async def test_the_deprecated_spelling_on_mcp(tmp_path: Path) -> None:
    server = create_mcp_server(storage=await retail_store(tmp_path), _seed_help=False)
    with pytest.raises(ToolError) as raised:
        await server.call_tool(name="query", arguments={"query": MISSING, "conformance": NATIVE_OLD})
    assert str(raised.value).removeprefix("Error executing tool query: ").startswith("OssieQueryError: E_NAME_NOT_FOUND")
    result = await server.call_tool(name="query", arguments={"query": REVENUE, "conformance": NATIVE_OLD,
                                                             "format": "json"})
    payload = json.loads(text_blocks(result)[0].text)
    assert isinstance(payload, dict), payload
    assert_one_deprecation(payload["warnings"], old=NATIVE_OLD)


def test_the_deprecated_spelling_on_the_cli(tmp_path: Path) -> None:
    asyncio.run(retail_store(tmp_path))
    result = run_cli_in_process(["query", json.dumps(MISSING), "--storage", str(tmp_path / "store"),
                                 "--conformance", NATIVE_OLD])
    assert result.returncode != 0
    lines = result.stderr.splitlines()
    assert sum(line.startswith("OssieQueryError: E_NAME_NOT_FOUND") for line in lines) == 1, result.stderr
    deprecated = [line for line in lines if "deprecat" in line.lower()]
    assert len(deprecated) == 1, result.stderr
    assert names_ossie(deprecated[0].replace(NATIVE_OLD, ""))
