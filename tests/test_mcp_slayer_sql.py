"""Spec: mcp/query-tool › The query tool runs a SLayer SQL statement; Exactly one of query and sql; An inapplicable
argument is ignored with a warning; The datasource narrows names in both forms; The query tool names SQL and its help
topic; Single polymorphic query argument; Run-by-name string execution; Execution wrappers and output shaping;
mcp/response-row-cap › A statement is capped unless it sets its own row limit."""

from __future__ import annotations

import asyncio
import json
import re
from pathlib import Path
from typing import Any

import pytest
from mcp.server.mcpserver.exceptions import ToolError

from slayer import usage_reporting
from slayer.mcp.server import create_mcp_server
from slayer.memories.help_seed import HELP_TOPICS
from tests._mcp_results import text_blocks
from tests._ossie_l3_binding_fixtures import json_columns_and_rows, retail_store, table_lines
from tests._saved_query_refinement_fixtures import build_refine_storage
from tests._slayer_sql_fixtures import seal_database
from tests._slayer_sql_surfaces import (
    BARE, BY_DEPT, COUNT, HIRED_AFTER, MEASURE_MISUSE, OTHER_DS, SCOTT_DS, TYPED_DATE, VARIABLE_FORMS,
    assert_ignored, assert_not_truncated, assert_one_deprecation, assert_truncated, ignored, limits_rows_to,
    open_store, scott_store, spy_statements, thirty_rows_store,
)

PREFIX = "Error executing tool query: "
ARGUMENTS = {"query", "sql", "variables", "parameters", "data_source", "refine", "show_sql", "dry_run", "explain",
             "format", "conformance", "result_binding"}
EMP_COUNT = {"population": "emp", "metrics": ["emp.emp_count"]}
FORMATS = ["markdown", "json", "csv"]


@pytest.fixture(scope="module")
def scott_base(tmp_path_factory: pytest.TempPathFactory) -> Path:
    base = tmp_path_factory.mktemp("mcp_scott")
    asyncio.run(scott_store(base))
    return base


@pytest.fixture
def server(scott_base: Path) -> Any:
    return create_mcp_server(storage=open_store(scott_base), _seed_help=False)


async def _text(server: Any, **arguments: Any) -> str:
    return text_blocks(await server.call_tool(name="query", arguments=arguments))[0].text


async def _json(server: Any, **arguments: Any) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """A json-format reply's rows and warnings."""
    payload = json.loads(await _text(server, format="json", **arguments))
    if isinstance(payload, list):
        return payload, []
    return payload.get("data", []), payload.get("warnings", [])


async def _error(server: Any, **arguments: Any) -> str:
    with pytest.raises(ToolError) as raised:
        await server.call_tool(name="query", arguments=arguments)
    return str(raised.value).removeprefix(PREFIX)


def _columns_and_rows(text: str, fmt: str) -> tuple[list[str], list[list[Any]]]:
    if fmt == "json":
        return json_columns_and_rows(json.loads(text))
    header, *rows = table_lines(text, separator="|" if fmt == "markdown" else ",")
    return header, rows


# --------------------------------------------------------------------------- #
# The query tool runs a SLayer SQL statement
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("fmt", FORMATS)
async def test_a_statement_runs(server: Any, fmt: str) -> None:
    columns, rows = _columns_and_rows(await _text(server, sql=BY_DEPT, format=fmt), fmt)
    assert columns == ["deptno", "s"]
    assert [int(float(r[0])) for r in rows] == [10, 20, 30]
    assert [float(r[1]) for r in rows] == [8750, 10875, 9400]


@pytest.mark.parametrize(("text", "variables"), VARIABLE_FORMS)
async def test_parameters_and_variables(server: Any, text: str, variables: dict[str, Any]) -> None:
    rows, _ = await _json(server, sql=text, parameters=[10], variables=variables)
    assert rows == [{"n": 2}]


@pytest.mark.parametrize("value", [TYPED_DATE, "1981-06-01"], ids=["typed", "text"])
async def test_a_typed_date_and_a_text_date(server: Any, monkeypatch: pytest.MonkeyPatch, value: Any) -> None:
    calls = spy_statements(monkeypatch)
    rows, _ = await _json(server, sql=HIRED_AFTER, parameters=[value])
    assert rows == [{"n": 9}]
    assert [type(v).__name__ for v in calls[0]["parameters"]] == ["date" if isinstance(value, dict) else "str"]


async def test_the_strict_conformance(server: Any) -> None:
    assert (await _error(server, sql=BARE, conformance="ossie")).startswith("OssieL2RefusalError: ")
    rows, _ = await _json(server, sql=BARE)
    assert len(rows) == 3


async def test_a_dry_run_and_describe(server: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    described, _ = await _json(server, sql="DESCRIBE scott_model.emp")
    assert list(described[0]) == ["column_name", "data_type", "comment"]
    assert {"empno", "ename", "hiredate", "sal", "deptno"} <= {r["column_name"] for r in described}
    seal_database(monkeypatch)
    dry = json.loads(await _text(server, sql=COUNT, dry_run=True, format="json"))
    assert "SELECT" in dry["sql"].upper()
    assert "data" not in dry


async def test_a_typed_refusal(server: Any) -> None:
    assert (await _error(server, sql=MEASURE_MISUSE)).startswith("MeasureTypeError: ")


async def test_a_statement_runs_through_the_engine_entry_point(server: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    calls = spy_statements(monkeypatch)
    await _json(server, sql=COUNT, conformance="ossie")
    assert len(calls) == 1
    assert calls[0]["text"] == COUNT
    assert str(calls[0]["conformance"]) == "ossie"


async def test_usage_reporting_observes_the_native_queries(server: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    observed: list[Any] = []
    monkeypatch.setattr(usage_reporting, "observe_query", observed.append)
    await _json(server, sql=COUNT)
    assert observed
    assert COUNT not in json.dumps(observed, default=str)
    assert all(not isinstance(item, str) for item in observed)


# --------------------------------------------------------------------------- #
# Exactly one of query and sql
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("arguments", [
    pytest.param({"query": EMP_COUNT, "sql": "SELECT 1 AS n"}, id="both"),
    pytest.param({}, id="neither"),
    pytest.param({"query": None}, id="query null"),
    pytest.param({"query": None, "sql": None}, id="both null"),
])
async def test_both_or_neither(server: Any, monkeypatch: pytest.MonkeyPatch, arguments: dict[str, Any]) -> None:
    calls = spy_statements(monkeypatch)
    text = await _error(server, **arguments)
    assert "query" in text
    assert "sql" in text
    assert calls == []


async def test_an_empty_statement(server: Any) -> None:
    assert (await _error(server, sql="")).startswith("SlayerSqlSyntaxError: ")


async def test_a_query_argument_reports_only_its_own_forms_errors(server: Any) -> None:
    text = await _error(server, query={"population": "emp", "metrics": "emp.emp_count"})
    assert re.search(r"\bsql\b", text) is None, text


# --------------------------------------------------------------------------- #
# An inapplicable argument is ignored with a warning
# --------------------------------------------------------------------------- #
async def test_arguments_the_statement_form_does_not_take(server: Any) -> None:
    rows, warnings = await _json(server, sql=COUNT, refine={"dimensions": ["emp.job"]}, result_binding="sql")
    assert rows == [{"n": 14}]
    assert_ignored(warnings, "refine", "result_binding")


async def test_parameters_beside_a_native_query(server: Any) -> None:
    rows, warnings = await _json(server, query=EMP_COUNT, parameters=[10])
    assert [list(r.values()) for r in rows] == [[14]]
    assert_ignored(warnings, "parameters")


@pytest.mark.parametrize("fmt", FORMATS)
async def test_an_ignored_argument_is_rendered_in_every_format(server: Any, fmt: str) -> None:
    text = await _text(server, query=EMP_COUNT, parameters=[10], format=fmt)
    assert "parameters" in text
    if fmt == "csv":
        assert any(line.startswith("#") and "parameters" in line for line in text.splitlines())


async def test_a_result_binding_under_slayer(tmp_path: Path) -> None:
    server = create_mcp_server(storage=await retail_store(tmp_path), _seed_help=False)
    query = {"dimensions": ["customers.region"], "metrics": ["orders.total_amount"]}
    with_binding, warnings = await _json(server, query=query, result_binding="sql")
    without, plain = await _json(server, query=query)
    assert with_binding == without
    assert_ignored(warnings, "result_binding")
    assert ignored(plain) == []


async def test_an_unknown_result_binding_is_still_refused(tmp_path: Path) -> None:
    server = create_mcp_server(storage=await retail_store(tmp_path), _seed_help=False)
    text = await _error(server, query={"metrics": ["orders.total_amount"]}, conformance="ossie", result_binding="xml")
    assert "json" in text
    assert "sql" in text


async def test_a_crossed_deprecated_spelling(scott_base: Path, tmp_path: Path) -> None:
    scott = create_mcp_server(storage=open_store(scott_base), _seed_help=False)
    statement = await _error(scott, sql=BARE, conformance="ossie-l3")
    assert statement.startswith("OssieL2RefusalError: ")
    assert statement.lower().count("deprecat") == 1, statement
    retail = create_mcp_server(storage=await retail_store(tmp_path), _seed_help=False)
    native = await _error(retail, query={"metrics": ["orders.no_such_metric"]}, conformance="ossie-l2")
    assert native.startswith("OssieQueryError: E_NAME_NOT_FOUND")
    assert native.lower().count("deprecat") == 1, native


@pytest.mark.parametrize(("conformance", "old"), [("ossie-l2", "ossie-l2"), ("ossie-l3", "ossie-l3")])
async def test_a_deprecated_spelling_answers_with_one_warning(server: Any, conformance: str, old: str) -> None:
    rows, warnings = await _json(server, sql=BY_DEPT, conformance=conformance)
    assert len(rows) == 3
    assert_one_deprecation(warnings, old=old)


@pytest.mark.parametrize("arguments", [
    pytest.param({"sql": "SELECT 1 AS n", "parameters": [{"type": "date"}]}, id="malformed parameter"),
    pytest.param({"sql": "SELECT 1 AS n", "conformance": "strict"}, id="unknown conformance"),
    pytest.param({"sql": "SELECT 1 AS n", "format": "xml"}, id="unknown format"),
    pytest.param({"query": EMP_COUNT, "conformance": "strict"}, id="unknown conformance beside a query"),
])
async def test_a_value_no_argument_takes(server: Any, monkeypatch: pytest.MonkeyPatch,
                                         arguments: dict[str, Any]) -> None:
    calls = spy_statements(monkeypatch)
    seal_database(monkeypatch)
    text = await _error(server, **arguments)
    bad = {"parameters": "parameter 1", "conformance": "strict", "format": "xml"}
    assert any(bad[k] in text.lower() for k in arguments if k in bad), text
    assert calls == []


# --------------------------------------------------------------------------- #
# The datasource narrows names in both forms
# --------------------------------------------------------------------------- #
async def test_a_name_two_datasources_share(tmp_path: Path) -> None:
    server = create_mcp_server(storage=await scott_store(tmp_path, second_emp=True), _seed_help=False)
    statement = "SELECT AGG(emp_count) AS n FROM emp"
    for data_source, count in ((SCOTT_DS, 14), (OTHER_DS, 3)):
        native, _ = await _json(server, query=EMP_COUNT, data_source=data_source)
        assert [list(r.values()) for r in native] == [[count]], data_source
        rows, _ = await _json(server, sql=statement, data_source=data_source)
        assert rows == [{"n": count}], data_source
    native = await _error(server, query=EMP_COUNT)
    assert SCOTT_DS in native
    assert OTHER_DS in native
    relation = await _error(server, sql=statement)
    assert "scott_model.emp" in relation
    assert f"{OTHER_DS}.emp" in relation


# --------------------------------------------------------------------------- #
# The query tool names SQL and its help topic
# --------------------------------------------------------------------------- #
async def test_the_topic_is_reachable(scott_base: Path) -> None:
    server = create_mcp_server(storage=open_store(scott_base))
    tool = next(t for t in await server.list_tools() if t.name == "query")
    assert "sql" in (tool.description or "")
    assert "memory:help.sql" in (tool.description or "")
    topic = next(t for t in HELP_TOPICS if t.id == "help.sql")
    reply = text_blocks(await server.call_tool(name="inspect", arguments={"reference": "memory:help.sql",
                                                                           "entity_type": "memory"}))[0].text
    assert topic.learning.strip() in reply


def test_the_topic_covers_statements() -> None:
    topic = next(t for t in HELP_TOPICS if t.id == "help.sql").learning
    for token in ("{", "$1", "?", "DESCRIBE", "slayer", "ossie", '"type"'):
        assert token in topic, token


# --------------------------------------------------------------------------- #
# Single polymorphic query argument
# --------------------------------------------------------------------------- #
async def test_tool_schema_exposes_only_the_unified_arguments(server: Any) -> None:
    tools = {t.name: t for t in await server.list_tools()}
    schema = tools["query"].input_schema
    assert set(schema["properties"]) == ARGUMENTS
    assert not schema.get("required")
    assert "query_nested" not in tools
    conformance = schema["properties"]["conformance"]
    advertised = conformance.get("enum") or next(o["enum"] for o in conformance.get("anyOf", []) if "enum" in o)
    assert set(advertised) == {"slayer", "ossie"}


# --------------------------------------------------------------------------- #
# Run-by-name string execution
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("query", [
    pytest.param({"population": "orders", "metrics": ["count(orders.*)"]}, id="object"),
    pytest.param([{"name": "a", "population": "orders", "dimensions": ["orders.region"]},
                  {"population": "a", "dimensions": ["a.region"]}], id="list"),
])
async def test_refine_with_a_query_object_is_ignored(tmp_path: Path, query: Any) -> None:
    server = create_mcp_server(storage=await build_refine_storage(str(tmp_path)), _seed_help=False)
    refined, warnings = await _json(server, query=query, refine={"dimensions": ["orders.status"]})
    plain, _ = await _json(server, query=query)
    assert refined == plain
    assert_ignored(warnings, "refine")
    assert "name" in ignored(warnings)[0]


# --------------------------------------------------------------------------- #
# Execution wrappers and output shaping
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("fmt", FORMATS)
async def test_a_statement_dry_run_returns_sql_only(server: Any, monkeypatch: pytest.MonkeyPatch, fmt: str) -> None:
    seal_database(monkeypatch)
    text = await _text(server, sql=COUNT, dry_run=True, format=fmt)
    assert "SELECT" in text.upper()
    assert "14" not in text


async def test_a_statement_dry_run_carries_its_warnings_in_every_format(server: Any) -> None:
    arguments = {"sql": BY_DEPT, "conformance": "ossie-l2", "dry_run": True}
    payload = json.loads(await _text(server, format="json", **arguments))
    assert "SELECT" in payload["sql"].upper()
    assert_one_deprecation(payload["warnings"], old="ossie-l2")
    csv = (await _text(server, format="csv", **arguments)).splitlines()
    first_sql = next(i for i, line in enumerate(csv) if "SELECT" in line.upper())
    assert any(line.startswith("#") and "deprecat" in line.lower() for line in csv[:first_sql]), csv
    markdown = await _text(server, format="markdown", **arguments)
    assert markdown.upper().index("SELECT") < markdown.lower().index("deprecat")


async def test_show_sql_and_explain_shape_a_statement(server: Any) -> None:
    shown = await _text(server, sql=COUNT, show_sql=True)
    assert shown.startswith("SQL:\n")
    explained = await _text(server, sql=COUNT, explain=True)
    assert "Query Plan:" in explained


async def test_an_invalid_format_is_rejected_for_a_statement(server: Any) -> None:
    text = await _error(server, sql=COUNT, format="xml")
    for name in ("json", "csv", "markdown"):
        assert name in text


# --------------------------------------------------------------------------- #
# mcp/response-row-cap › A statement is capped unless it sets its own row limit
# --------------------------------------------------------------------------- #
@pytest.fixture
async def thirty(tmp_path: Path) -> Any:
    return create_mcp_server(storage=await thirty_rows_store(tmp_path), _seed_help=False)


async def test_a_statement_without_a_limit(thirty: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    calls = spy_statements(monkeypatch)
    rows, warnings = await _json(thirty, sql="SELECT id FROM t ORDER BY id")
    assert [r["id"] for r in rows] == list(range(1, 21))
    assert_truncated(warnings, rows=20)
    assert calls[0]["text"] == "SELECT id FROM t ORDER BY id"
    assert calls[0]["row_cap"] == 20
    dry = json.loads(await _text(thirty, sql="SELECT id FROM t ORDER BY id", dry_run=True, format="json"))
    assert limits_rows_to(dry["sql"], 21), dry["sql"]
    assert_not_truncated(dry.get("warnings"))


@pytest.mark.parametrize("fmt", FORMATS)
async def test_the_truncation_notice_names_limit_in_every_format(thirty: Any, fmt: str) -> None:
    text = await _text(thirty, sql="SELECT id FROM t ORDER BY id", format=fmt)
    if fmt == "json":
        assert_truncated(json.loads(text)["warnings"], rows=20)
        return
    assert "showing first 20 rows" in text
    assert "LIMIT" in text


async def test_a_statement_with_its_own_limit(thirty: Any) -> None:
    rows, warnings = await _json(thirty, sql="SELECT id FROM t ORDER BY id LIMIT 25")
    assert len(rows) == 25
    assert_not_truncated(warnings)
