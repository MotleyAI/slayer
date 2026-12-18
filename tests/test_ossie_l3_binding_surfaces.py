"""The new codes, the result binding and per-column formats on every surface of the strict binding.

Spec: queries/ossie-l3-binding › The conformance is chosen beside the query › Every surface takes the result binding,
A result binding needs the strict conformance; Strict refusals are one typed error on every surface › The new codes
reach every surface; Strict results carry their columns in order; Unsupported queries are declined; mcp/query-tool ›
Single polymorphic query argument; cli/commands › slayer query takes a conformance.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable, Coroutine
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from mcp.server.mcpserver.exceptions import ToolError

from slayer.api.server import create_app
from slayer.client.slayer_client import SlayerClient
from slayer.core.errors import UnknownConformanceError
from slayer.core.format import NumberFormatType
from slayer.mcp.server import create_mcp_server
from slayer.storage.base import StorageBackend
from tests._cli_inprocess import run_cli_in_process
from tests._dev2217_fixtures import STRICT, ossie_query_error
from tests._engine_helpers import owned_query_engine
from tests._mcp_results import text_blocks
from tests._ossie_l3_binding_fixtures import (
    DECLINED, SAME_NAME, SQL_BINDING, TWO_AMOUNTS, declined_store, formatted_store, json_columns_and_rows,
    retail_store, routed, table_lines,
)

E27 = {"metrics": ["orders.total_revenue"], "filters": ["orders.amount > 100", "customers.region = 'EAST'"]}
E29 = {"dimensions": [{"field": "customers.region", "alias": "region"}],
       "metrics": ["orders.total_amount", {"metric": "returns.total_amount", "alias": "region"}]}
#: (store, query, code): each new code on its store.
NEW_CODES = [
    pytest.param(retail_store, E27, "E_DEFERRED_MULTIPLE_FILTERS", id="deferred"),
    pytest.param(declined_store, DECLINED, "E_UNSUPPORTED_QUERY", id="declined"),
    pytest.param(retail_store, E29, "E_NAME_COLLISION", id="collision"),
]
SQL_NAMES = ["region", "total_amount", "total_amount"]
JSON_NAMES = ["customers.region", "orders.total_amount", "returns.total_amount"]
SAME_NAME_ROWS = [["EAST", 350, 25], ["NORTH", None, 10], ["WEST", 300, None]]
UNREADABLE = {"no_such_part": 1}
Store = Callable[[Path], Coroutine[Any, Any, StorageBackend]]


def _numeric(rows: list[list[Any]]) -> list[list[Any]]:
    """Rows with numbers as floats, sorted."""
    return sorted(([v if v is None or isinstance(v, str) else float(v) for v in r] for r in rows), key=repr)


SAME_NAME_FLOATS = _numeric(SAME_NAME_ROWS)


# --------------------------------------------------------------------------- #
# The new codes on every surface
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("store", "query", "code"), NEW_CODES)
async def test_the_new_codes_reach_the_engine(tmp_path: Path, store: Store, query: Any, code: str) -> None:
    async with owned_query_engine(storage=await store(tmp_path)) as engine:
        with pytest.raises(ossie_query_error()) as raised:
            await engine.execute(query, conformance=STRICT)
    assert raised.value.code == code


@pytest.mark.parametrize(("store", "query", "code"), NEW_CODES)
async def test_the_new_codes_reach_the_embedded_client(tmp_path: Path, store: Store, query: Any, code: str) -> None:
    client = SlayerClient(storage=await store(tmp_path))
    with pytest.raises(ossie_query_error()) as raised:
        await client.query(query, conformance=STRICT)
    assert raised.value.code == code
    with pytest.raises(ossie_query_error()) as raised_sync:
        await asyncio.to_thread(client.query_sync, query, conformance=STRICT)
    assert raised_sync.value.code == code


@pytest.mark.parametrize(("store", "query", "code"), NEW_CODES)
async def test_the_new_codes_reach_rest_and_the_remote_client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                              store: Store, query: Any, code: str) -> None:
    app = create_app(storage=await store(tmp_path))
    with TestClient(app) as rest:
        response = rest.post("/query", params={"conformance": STRICT}, json=query)
    assert response.status_code == 400
    assert response.json()["detail"]["code"] == code
    routed(monkeypatch, app)
    client = SlayerClient(url="http://testserver")
    with pytest.raises(ossie_query_error()) as raised:
        await client.query(query, conformance=STRICT)
    assert raised.value.code == code
    with pytest.raises(ossie_query_error()) as raised_sync:
        await asyncio.to_thread(client.query_sync, query, conformance=STRICT)
    assert raised_sync.value.code == code


@pytest.mark.parametrize(("store", "query", "code"), NEW_CODES)
async def test_the_new_codes_reach_mcp(tmp_path: Path, store: Store, query: Any, code: str) -> None:
    server = create_mcp_server(storage=await store(tmp_path), _seed_help=False)
    with pytest.raises(ToolError) as raised:
        await server.call_tool(name="query", arguments={"query": query, "conformance": STRICT})
    assert str(raised.value).removeprefix("Error executing tool query: ").startswith(f"OssieQueryError: {code}")


@pytest.mark.parametrize(("store", "query", "code"), NEW_CODES)
def test_the_new_codes_reach_the_cli(tmp_path: Path, store: Store, query: Any, code: str) -> None:
    asyncio.run(store(tmp_path))
    result = run_cli_in_process(["query", json.dumps(query), "--storage", str(tmp_path / "store"),
                                 "--conformance", STRICT])
    assert result.returncode != 0
    lines = result.stderr.splitlines()
    assert len(lines) == 1, result.stderr
    assert lines[0].startswith(f"OssieQueryError: {code}")


async def test_a_decline_names_the_native_error_on_rest(tmp_path: Path) -> None:
    with TestClient(create_app(storage=await declined_store(tmp_path))) as rest:
        response = rest.post("/query", params={"conformance": STRICT}, json=DECLINED)
        native = rest.post("/query", json=DECLINED)
    assert "WindowFunctionError" in response.json()["detail"]["message"]
    assert "WindowFunctionError" in native.text
    assert "OssieQueryError" not in native.text


# --------------------------------------------------------------------------- #
# The result binding on every surface
# --------------------------------------------------------------------------- #
async def test_the_engine_takes_the_result_binding(tmp_path: Path) -> None:
    async with owned_query_engine(storage=await retail_store(tmp_path)) as engine:
        sql = await engine.execute(SAME_NAME, conformance=STRICT, result_binding=SQL_BINDING)
        default = await engine.execute(SAME_NAME, conformance=STRICT)
    assert (sql.columns, _numeric(sql.rows), sql.data) == (SQL_NAMES, SAME_NAME_FLOATS, [])
    assert default.columns == JSON_NAMES


async def test_the_embedded_client_takes_the_result_binding(tmp_path: Path) -> None:
    client = SlayerClient(storage=await retail_store(tmp_path))
    sql = await client.query(SAME_NAME, conformance=STRICT, result_binding=SQL_BINDING)
    assert (sql.columns, _numeric(sql.rows), sql.data) == (SQL_NAMES, SAME_NAME_FLOATS, [])
    assert (await client.query(SAME_NAME, conformance=STRICT)).columns == JSON_NAMES
    assert await client.sql(SAME_NAME, conformance=STRICT, result_binding=SQL_BINDING)
    assert await client.explain(SAME_NAME, conformance=STRICT, result_binding=SQL_BINDING)
    with pytest.raises(ossie_query_error()):
        await client.sql(E29, conformance=STRICT)
    assert await client.sql(E29, conformance=STRICT, result_binding=SQL_BINDING)
    sync = await asyncio.to_thread(client.query_sync, SAME_NAME, conformance=STRICT, result_binding=SQL_BINDING)
    assert (sync.columns, _numeric(sync.rows)) == (SQL_NAMES, SAME_NAME_FLOATS)
    assert await asyncio.to_thread(client.sql_sync, SAME_NAME, conformance=STRICT, result_binding=SQL_BINDING)
    assert await asyncio.to_thread(client.explain_sync, SAME_NAME, conformance=STRICT, result_binding=SQL_BINDING)


async def test_rest_takes_the_result_binding_in_the_url(tmp_path: Path) -> None:
    with TestClient(create_app(storage=await retail_store(tmp_path))) as rest:
        sql = rest.post("/query", params={"conformance": STRICT, "result_binding": SQL_BINDING}, json=SAME_NAME)
        default = rest.post("/query", params={"conformance": STRICT}, json=SAME_NAME)
    assert sql.status_code == 200, sql.text
    body = sql.json()
    assert (body["columns"], _numeric(body["rows"]), body["data"]) == (SQL_NAMES, SAME_NAME_FLOATS, [])
    assert [(c["name"], c["expression"], c["sql_name"]) for c in body["result_columns"]] == [
        ("region", "customers.region", "region"), ("total_amount", "orders.total_amount", "total_amount"),
        ("total_amount", "returns.total_amount", "total_amount")]
    assert default.status_code == 200, default.text
    assert default.json()["columns"] == JSON_NAMES
    assert all(list(row) == JSON_NAMES for row in default.json()["data"])
    assert [c["name"] for c in default.json()["result_columns"]] == JSON_NAMES


async def test_the_remote_client_takes_the_result_binding(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    routed(monkeypatch, create_app(storage=await retail_store(tmp_path)))
    client = SlayerClient(url="http://testserver")
    sql = await client.query(SAME_NAME, conformance=STRICT, result_binding=SQL_BINDING)
    assert (sql.columns, _numeric(sql.rows), sql.data) == (SQL_NAMES, SAME_NAME_FLOATS, [])
    assert [c.sql_name for c in sql.result_columns] == SQL_NAMES
    assert (await client.query(SAME_NAME, conformance=STRICT)).columns == JSON_NAMES
    assert await client.sql(SAME_NAME, conformance=STRICT, result_binding=SQL_BINDING)
    assert await client.sql(E29, conformance=STRICT, result_binding=SQL_BINDING)
    with pytest.raises(ossie_query_error()):
        await client.sql(E29, conformance=STRICT)
    assert await client.explain(E29, conformance=STRICT, result_binding=SQL_BINDING)
    with pytest.raises(ossie_query_error()):
        await client.explain(E29, conformance=STRICT)
    sync = await asyncio.to_thread(client.query_sync, SAME_NAME, conformance=STRICT, result_binding=SQL_BINDING)
    assert (sync.columns, _numeric(sync.rows)) == (SQL_NAMES, SAME_NAME_FLOATS)
    assert (await asyncio.to_thread(client.query_sync, SAME_NAME, conformance=STRICT)).columns == JSON_NAMES
    assert await asyncio.to_thread(client.sql_sync, E29, conformance=STRICT, result_binding=SQL_BINDING)
    with pytest.raises(ossie_query_error()):
        await asyncio.to_thread(client.sql_sync, E29, conformance=STRICT)
    assert await asyncio.to_thread(client.explain_sync, E29, conformance=STRICT, result_binding=SQL_BINDING)
    with pytest.raises(ossie_query_error()):
        await asyncio.to_thread(client.explain_sync, E29, conformance=STRICT)


async def test_the_mcp_schema_lists_the_result_binding(tmp_path: Path) -> None:
    server = create_mcp_server(storage=await retail_store(tmp_path), _seed_help=False)
    tool = next(t for t in await server.list_tools() if t.name == "query")
    prop = tool.input_schema["properties"]["result_binding"]
    assert set(prop.get("enum") or next(o["enum"] for o in prop.get("anyOf", []) if "enum" in o)) == {"json", "sql"}
    assert "result_binding" not in tool.input_schema.get("required", [])


def _mcp_columns_and_rows(text: str, fmt: str) -> tuple[list[str], list[list[Any]]]:
    if fmt == "json":
        return json_columns_and_rows(json.loads(text))
    header, *rows = table_lines(text, separator="|" if fmt == "markdown" else ",")
    return header, rows


@pytest.mark.parametrize("fmt", ["markdown", "json", "csv"])
async def test_mcp_takes_the_result_binding(tmp_path: Path, fmt: str) -> None:
    """The result binding argument selects the SQL result binding, in each format."""
    server = create_mcp_server(storage=await retail_store(tmp_path), _seed_help=False)
    sql = await server.call_tool(name="query", arguments={"query": SAME_NAME, "conformance": STRICT,
                                                          "result_binding": SQL_BINDING, "format": fmt})
    columns, rows = _mcp_columns_and_rows(text_blocks(sql)[0].text, fmt)
    assert columns == SQL_NAMES
    assert [r[0] for r in sorted(rows, key=lambda r: str(r[0]))] == ["EAST", "NORTH", "WEST"]
    assert all(len(r) == 3 for r in rows)
    default = await server.call_tool(name="query", arguments={"query": SAME_NAME, "conformance": STRICT,
                                                              "format": fmt})
    assert _mcp_columns_and_rows(text_blocks(default)[0].text, fmt)[0] == JSON_NAMES


@pytest.mark.parametrize("fmt", ["json", "table"])
def test_the_cli_takes_the_result_binding(tmp_path: Path, fmt: str) -> None:
    """Output names through the CLI, in each output format."""
    asyncio.run(retail_store(tmp_path))
    base = ["query", json.dumps(SAME_NAME), "--storage", str(tmp_path / "store"), "--conformance", STRICT,
            "--format", fmt]
    sql = run_cli_in_process([*base, "--result-binding", SQL_BINDING])
    default = run_cli_in_process(base)
    assert sql.returncode == 0, sql.stderr
    assert default.returncode == 0, default.stderr
    if fmt == "json":
        columns, rows = json_columns_and_rows(json.loads(sql.stdout))
        assert (columns, _numeric(rows)) == (SQL_NAMES, SAME_NAME_FLOATS)
        assert json_columns_and_rows(json.loads(default.stdout))[0] == JSON_NAMES
    else:
        assert sql.stdout.splitlines()[0] == " | ".join(SQL_NAMES)
        assert default.stdout.splitlines()[0] == " | ".join(JSON_NAMES)


# --------------------------------------------------------------------------- #
# The selector is refused before the query is read
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("method", ["query", "sql", "explain"])
async def test_the_embedded_client_refuses_a_misplaced_result_binding(tmp_path: Path, method: str) -> None:
    client = SlayerClient(storage=await retail_store(tmp_path))
    run = getattr(client, method)
    with pytest.raises(ValueError, match="ossie-l3"):
        await run(UNREADABLE, result_binding=SQL_BINDING)
    with pytest.raises(ValueError, match="json") as raised:
        await run(UNREADABLE, conformance=STRICT, result_binding="xml")
    assert "sql" in str(raised.value)


@pytest.mark.parametrize("method", ["query", "sql", "explain"])
async def test_the_remote_client_refuses_a_misplaced_result_binding(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                                    method: str) -> None:
    routed(monkeypatch, create_app(storage=await retail_store(tmp_path)))
    client = SlayerClient(url="http://testserver")
    run, run_sync = getattr(client, method), getattr(client, f"{method}_sync")
    for kwargs, names in (({"result_binding": SQL_BINDING}, ("ossie-l3",)),
                          ({"conformance": STRICT, "result_binding": "xml"}, ("json", "sql"))):
        for call in (lambda: run(UNREADABLE, **kwargs),
                     lambda: asyncio.to_thread(run_sync, UNREADABLE, **kwargs)):
            with pytest.raises(Exception) as raised:  # noqa: PT011 — refused locally or by the server; never judged
                await call()
            assert not isinstance(raised.value, (TypeError, ossie_query_error()))
            assert "E_INVALID_QUERY" not in str(raised.value)
            for name in names:
                assert name in str(raised.value), raised.value


async def test_rest_refuses_a_misplaced_result_binding_before_the_body(tmp_path: Path) -> None:
    with TestClient(create_app(storage=await retail_store(tmp_path))) as rest:
        native = rest.post("/query", params={"result_binding": SQL_BINDING}, json={"metrics": 123})
        unknown = rest.post("/query", params={"conformance": STRICT, "result_binding": "xml"}, json={"metrics": 123})
    assert native.status_code == 400
    assert "ossie-l3" in native.text
    assert unknown.status_code == 400
    assert "json" in unknown.text
    assert "sql" in unknown.text
    assert "E_INVALID_QUERY" not in unknown.text


async def test_mcp_refuses_a_misplaced_result_binding(tmp_path: Path) -> None:
    server = create_mcp_server(storage=await retail_store(tmp_path), _seed_help=False)
    for arguments in ({"result_binding": SQL_BINDING}, {"conformance": STRICT, "result_binding": "xml"}):
        with pytest.raises(ToolError) as raised:
            await server.call_tool(name="query", arguments={"query": SAME_NAME, **arguments})
        assert "OssieQueryError" not in str(raised.value)


def test_the_cli_refuses_a_misplaced_result_binding(tmp_path: Path) -> None:
    asyncio.run(retail_store(tmp_path))
    base = ["query", json.dumps(SAME_NAME), "--storage", str(tmp_path / "store")]
    unknown = run_cli_in_process([*base, "--conformance", STRICT, "--result-binding", "xml"])
    assert unknown.returncode == 2
    assert "json" in unknown.stderr
    assert "sql" in unknown.stderr
    native = run_cli_in_process([*base, "--result-binding", SQL_BINDING])
    assert native.returncode != 0
    assert "ossie-l3" in native.stderr


def test_the_facade_refusal_names_the_missing_sql_query_representation() -> None:
    """The SQL doors refuse ``ossie-l3``: Layer 3 has no SQL query representation."""
    message = str(UnknownConformanceError("ossie-l3", other="ossie-l2"))
    assert "no SQL query representation" in message
    for door in ("REST", "MCP", "Python client", "CLI"):
        assert door in message


# --------------------------------------------------------------------------- #
# Per-column formats, by position
# --------------------------------------------------------------------------- #
def _assert_formats(columns: list[Any]) -> None:
    """The two ``amount`` columns carry the currency and the integer format, in that order."""
    kinds = [c["format"]["type"] if isinstance(c, dict) else c.format.type for c in columns[1:]]
    assert [str(getattr(k, "value", k)) for k in kinds] == [NumberFormatType.CURRENCY.value,
                                                            NumberFormatType.INTEGER.value]


async def test_equal_names_keep_their_formats_through_the_remote_client(tmp_path: Path,
                                                                        monkeypatch: pytest.MonkeyPatch) -> None:
    app = create_app(storage=await formatted_store(tmp_path))
    with TestClient(app) as rest:
        body = rest.post("/query", params={"conformance": STRICT, "result_binding": SQL_BINDING},
                         json=TWO_AMOUNTS).json()
    assert body["columns"] == ["region", "amount", "amount"]
    _assert_formats(body["result_columns"])
    routed(monkeypatch, app)
    response = await SlayerClient(url="http://testserver").query(TWO_AMOUNTS, conformance=STRICT,
                                                                 result_binding=SQL_BINDING)
    assert response.columns == ["region", "amount", "amount"]
    _assert_formats(response.result_columns)
    assert response.attributes.metrics == {}


async def test_equal_names_keep_their_formats_in_the_mcp_table(tmp_path: Path) -> None:
    server = create_mcp_server(storage=await formatted_store(tmp_path), _seed_help=False)
    result = await server.call_tool(name="query", arguments={"query": TWO_AMOUNTS, "conformance": STRICT,
                                                             "result_binding": SQL_BINDING})
    header, *rows = table_lines(text_blocks(result)[0].text, separator="|")
    assert header == ["region", "amount", "amount"]
    assert sorted(rows) == [["EAST", "$150.00", "2"], ["WEST", "$7.00", "1"]]


def test_equal_names_keep_their_formats_in_the_cli_table(tmp_path: Path) -> None:
    asyncio.run(formatted_store(tmp_path))
    result = run_cli_in_process(["query", json.dumps(TWO_AMOUNTS), "--storage", str(tmp_path / "store"),
                                 "--conformance", STRICT, "--result-binding", SQL_BINDING])
    assert result.returncode == 0, result.stderr
    header, *rows = table_lines(result.stdout, separator=" | ")
    assert header == ["region", "amount", "amount"]
    assert sorted(rows) == [["EAST", "$150.00", "2"], ["WEST", "$7.00", "1"]]
