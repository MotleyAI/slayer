"""The SQL flavour's ``query`` is its own function: ``sql`` required, no query object, every wrapper still taken.

Spec: mcp/flavours › Each flavour has its own query tool. mcp/query-tool › Single polymorphic query argument; › Exactly
one of query and sql (No statement on a SQL-flavour server; An empty statement); › An inapplicable argument is
ignored with a warning (none in the `sql` flavour).
"""

from __future__ import annotations

import asyncio
import json
import re
from pathlib import Path
from typing import Any

import pytest
from mcp.server.mcpserver.exceptions import ToolError

from slayer import usage_reporting
from tests._mcp_flavours import ADVERTISED, call, flavoured_server, rows, surface
from tests._repeated_rows import SELF_JOIN_ON
from tests._slayer_sql_surfaces import (
    BARE, BY_DEPT, COUNT, MEASURE_MISUSE, PARAMETERS_AND_VARIABLES, SCOTT_DS, VARIABLES, open_store, scott_store,
    spy_statements,
)

PREFIX = "Error executing tool query: "
QUERY_OBJECT = {"population": "emp", "metrics": ["emp.emp_count"]}
REPEATED = f"SELECT SUM(m.sal) AS s FROM scott_model.emp e JOIN scott_model.emp m ON {SELF_JOIN_ON}"
_RUN_TIME = re.compile(r"\d+\.\d+s")


@pytest.fixture(scope="module")
def scott_base(tmp_path_factory: pytest.TempPathFactory) -> Path:
    base = tmp_path_factory.mktemp("sql_query_tool_scott")
    asyncio.run(scott_store(base))
    return base


def _server(base: Path, flavour: str) -> Any:
    return flavoured_server(open_store(base), flavor=flavour)


async def _reply(server: Any, **arguments: Any) -> tuple[bool, str]:
    """``(refused, text)`` of a ``query`` call, a plan's timings masked."""
    try:
        text = await call(server, "query", **arguments)
    except ToolError as exc:
        return True, str(exc).removeprefix(PREFIX)
    return False, _RUN_TIME.sub("<time>", text)


async def _refusal(server: Any, **arguments: Any) -> str:
    refused, text = await _reply(server, **arguments)
    assert refused, text
    return text


# --------------------------------------------------------------------------- #
# The listed schema
# --------------------------------------------------------------------------- #
def test_the_sql_flavours_schema() -> None:
    schema = surface("sql", "query").tools["query"].input_schema
    assert set(schema["properties"]) == {"sql", "data_source", "format"}
    assert schema.get("required") == ["sql"]
    json_defs = set(surface("json").tools["query"].input_schema.get("$defs", {}))
    assert json_defs
    assert set(schema.get("$defs", {})) & json_defs == set()


@pytest.mark.parametrize("toolset", ["all", "query"])
def test_the_sql_schema_is_the_same_in_both_toolsets(toolset: str) -> None:
    assert set(surface("sql", toolset).tools["query"].input_schema["properties"]) == ADVERTISED["sql"]


def test_the_json_flavours_schema() -> None:
    schema = surface("json").tools["query"].input_schema
    assert set(schema["properties"]) == {"query", "refine", "variables", "data_source", "show_sql", "dry_run",
                                         "explain", "format"}
    assert not schema.get("required")


# --------------------------------------------------------------------------- #
# No query object on a SQL-flavour server
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("arguments", "named"), [
    pytest.param({"query": QUERY_OBJECT}, "query", id="query-object"),
    pytest.param({"sql": COUNT, "query": QUERY_OBJECT}, "query", id="beside-query"),
    pytest.param({"sql": COUNT, "refine": {"dimensions": ["emp.job"]}}, "refine", id="beside-refine"),
    pytest.param({"sql": COUNT, "result_binding": "sql"}, "result_binding", id="beside-result_binding"),
])
async def test_a_query_object_argument_is_refused(scott_base: Path, monkeypatch: pytest.MonkeyPatch,
                                                  arguments: dict[str, Any], named: str) -> None:
    calls = spy_statements(monkeypatch)
    text = await _refusal(_server(scott_base, "sql"), **arguments)
    assert f"'{named}'" in text, text
    assert calls == []
    assert "query object" not in text.lower(), text
    assert "instead of" not in text.lower(), text


@pytest.mark.parametrize("arguments", [pytest.param({}, id="no-argument"), pytest.param({"sql": None}, id="null")])
async def test_a_call_without_a_statement(scott_base: Path, monkeypatch: pytest.MonkeyPatch,
                                          arguments: dict[str, Any]) -> None:
    calls = spy_statements(monkeypatch)
    text = await _refusal(_server(scott_base, "sql"), **arguments)
    assert re.search(r"\bsql\b", text), text
    assert re.search(r"\bquery\b", text) is None, text
    assert calls == []


async def test_an_empty_statement(scott_base: Path) -> None:
    assert (await _refusal(_server(scott_base, "sql"), sql="")).startswith("SlayerSqlSyntaxError: ")


# --------------------------------------------------------------------------- #
# A statement answers the same on both flavours
# --------------------------------------------------------------------------- #
async def test_a_statement_on_a_json_server(scott_base: Path) -> None:
    by_json = await rows(_server(scott_base, "json"), sql=BY_DEPT)
    assert by_json
    assert by_json == await rows(_server(scott_base, "sql"), sql=BY_DEPT)


@pytest.mark.parametrize("arguments", [
    pytest.param({"sql": PARAMETERS_AND_VARIABLES, "parameters": [10], "variables": VARIABLES}, id="variables"),
    pytest.param({"sql": "SELECT AGG(emp_count) AS n FROM emp WHERE deptno = $1", "parameters": [10]},
                 id="parameters"),
    pytest.param({"sql": COUNT, "show_sql": True}, id="show_sql"),
    pytest.param({"sql": COUNT, "dry_run": True}, id="dry_run"),
    pytest.param({"sql": COUNT, "explain": True}, id="explain"),
    pytest.param({"sql": BARE, "conformance": "ossie"}, id="conformance"),
    pytest.param({"sql": BY_DEPT, "format": "csv"}, id="format"),
    pytest.param({"sql": BY_DEPT, "data_source": SCOTT_DS}, id="data_source"),
])
async def test_an_unlisted_argument_answers_as_on_a_json_server(scott_base: Path, arguments: dict[str, Any]) -> None:
    here = await _reply(_server(scott_base, "sql"), **arguments)
    there = await _reply(_server(scott_base, "json"), **arguments)
    assert here == there


async def test_the_strict_conformance_refuses_on_a_sql_server(scott_base: Path) -> None:
    assert (await _refusal(_server(scott_base, "sql"), sql=BARE, conformance="ossie")).startswith(
        "OssieL2RefusalError: ")


# --------------------------------------------------------------------------- #
# Usage reporting and warnings follow the statement, not the flavour
# --------------------------------------------------------------------------- #
def _recording(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    recorded: list[dict[str, Any]] = []

    def record(*, surface: str, token: str | None, error: BaseException | None = None, dry_run: bool = False,
               session: object | None = None) -> None:
        recorded.append({"surface": surface, "token": token, "dry_run": dry_run,
                         "error": None if error is None else type(error).__name__})

    monkeypatch.setattr(usage_reporting, "record", record)
    return recorded


@pytest.mark.parametrize("arguments", [
    pytest.param({"sql": COUNT}, id="answered"),
    pytest.param({"sql": COUNT, "dry_run": True}, id="dry-run"),
    pytest.param({"sql": MEASURE_MISUSE}, id="refused"),
    pytest.param({"sql": REPEATED, "format": "json"}, id="warned"),
])
async def test_the_same_usage_record_and_reply(scott_base: Path, monkeypatch: pytest.MonkeyPatch,
                                               arguments: dict[str, Any]) -> None:
    records = _recording(monkeypatch)
    replies = {}
    for flavour in ("json", "sql"):
        replies[flavour] = await _reply(_server(scott_base, flavour), **arguments)
    assert len(records) == 2
    assert records[0] == records[1]
    assert records[0]["token"] == "query"
    assert replies["json"] == replies["sql"]


async def test_a_join_warning_reaches_the_sql_reply(scott_base: Path) -> None:
    refused, text = await _reply(_server(scott_base, "sql"), sql=REPEATED, format="json")
    assert not refused, text
    assert any(w.get("kind") == "repeated_rows" for w in json.loads(text).get("warnings", []))
