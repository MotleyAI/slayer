"""Each flavour advertises one query language on ``query`` and accepts every argument of both.

Spec: mcp/flavours › A flavour advertises one query language and accepts both; › Advanced query shapes keep their
types and one line of description. mcp/query-tool › Single polymorphic query argument.
"""

from __future__ import annotations

import asyncio
import json
import re
from pathlib import Path
from typing import Any

import pytest
from mcp.server.mcpserver.exceptions import ToolError

from tests._mcp_results import text_blocks
from tests._mcp_flavours import ADVERTISED, FLAVOURS, HELP_REF, catalog, flavoured_server, rows, surface
from tests._slayer_sql_surfaces import open_store, scott_store

STATEMENT = "SELECT emp.job, SUM(emp.sal) AS total FROM emp WHERE emp.deptno = 10 GROUP BY 1 ORDER BY 1"
QUERY_OBJECT = {"population": "emp", "metrics": [{"metric": "sum(emp.sal)", "alias": "total"}],
                "dimensions": ["emp.job"], "filters": ["emp.deptno = 10"], "order": [{"field": "emp.job"}]}
_RUN_TIME = re.compile(r"\d+\.\d+s")
SET_QUERY = [
    {"name": "ten", "population": "emp", "dimensions": ["emp.job"], "filters": ["emp.deptno = 10"]},
    {"name": "twenty", "population": "emp", "dimensions": ["emp.job"], "filters": ["emp.deptno = 20"]},
    {"operation": "union", "inputs": ["ten", "twenty"]},
]


@pytest.fixture(scope="module")
def scott_base(tmp_path_factory: pytest.TempPathFactory) -> Path:
    base = tmp_path_factory.mktemp("flavour_scott")
    asyncio.run(scott_store(base))
    return base


def _server(base: Path, flavour: str) -> Any:
    return flavoured_server(open_store(base), flavor=flavour)


def _decoded(text: str) -> Any:
    """A reply's rows when it is JSON, else its text with a plan's timings masked."""
    try:
        payload = json.loads(text)
    except ValueError:
        return _RUN_TIME.sub("<time>", text)
    return payload if isinstance(payload, list) else payload.get("data", payload)


def _normalised(found: list[dict[str, Any]]) -> list[tuple[Any, ...]]:
    return sorted(tuple(float(v) if isinstance(v, int | float) else v for v in row.values()) for row in found)


# --------------------------------------------------------------------------- #
# The listed schema
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("flavour", FLAVOURS)
def test_the_advertised_arguments(flavour: str) -> None:
    schema = surface(flavour).tools["query"].input_schema
    assert set(schema["properties"]) == ADVERTISED[flavour]
    assert not schema.get("required")


def test_the_sql_flavour_lists_no_query_object_definition() -> None:
    json_defs = set(surface("json").tools["query"].input_schema.get("$defs", {}))
    sql_schema = surface("sql").tools["query"].input_schema
    assert json_defs, "the JSON flavour lists the query object's definitions"
    assert set(sql_schema.get("$defs", {})) & json_defs == set()
    assert "$ref" not in json.dumps(sql_schema)


def test_the_json_flavour_query_takes_string_object_and_array() -> None:
    query = surface("json").tools["query"].input_schema["properties"]["query"]
    forms = json.dumps(query)
    assert '"type": "string"' in forms
    assert '"type": "array"' in forms
    assert "SlayerQuery" in forms


@pytest.mark.parametrize("flavour", FLAVOURS)
def test_no_query_nested_tool(flavour: str) -> None:
    assert "query_nested" not in surface(flavour).tools


# --------------------------------------------------------------------------- #
# Both languages are accepted
# --------------------------------------------------------------------------- #
async def test_the_other_language_is_accepted_with_the_same_rows(scott_base: Path) -> None:
    by_statement = {f: await rows(_server(scott_base, f), sql=STATEMENT) for f in FLAVOURS}
    by_object = {f: await rows(_server(scott_base, f), query=QUERY_OBJECT) for f in FLAVOURS}
    assert by_statement["json"] == by_statement["sql"]
    assert by_object["json"] == by_object["sql"]
    assert _normalised(by_statement["sql"]) == _normalised(by_object["sql"])


@pytest.mark.parametrize("flavour", FLAVOURS)
@pytest.mark.parametrize("arguments", [
    {"sql": STATEMENT, "parameters": [], "show_sql": True},
    {"sql": STATEMENT, "dry_run": True},
    {"sql": STATEMENT, "explain": True},
    {"query": QUERY_OBJECT, "refine": None, "variables": {"x": 1}, "data_source": "query"},
    {"query": QUERY_OBJECT, "conformance": "slayer", "result_binding": None},
    {"sql": STATEMENT, "format": "csv"},
], ids=["parameters", "dry_run", "explain", "refine-variables-data_source", "conformance", "format"])
async def test_every_argument_is_accepted_in_both_flavours(scott_base: Path, flavour: str,
                                                         arguments: dict[str, Any]) -> None:
    given = {k: v for k, v in arguments.items() if v is not None}
    other = "sql" if flavour == "json" else "json"
    here = text_blocks(await _server(scott_base, flavour).call_tool(name="query", arguments=given))[0].text
    there = text_blocks(await _server(scott_base, other).call_tool(name="query", arguments=given))[0].text
    assert _decoded(here) == _decoded(there)


@pytest.mark.parametrize("flavour", FLAVOURS)
async def test_an_unadvertised_conformance_still_selects_the_strict_binding(scott_base: Path, flavour: str) -> None:
    server = _server(scott_base, flavour)
    query = {"metrics": ["emp.sum_sal"], "limit": 10}
    with pytest.raises(ToolError) as raised:
        await server.call_tool(name="query", arguments={"conformance": "ossie", "query": query})
    assert "E_INVALID_QUERY" in str(raised.value)
    assert await rows(server, query=query)


@pytest.mark.parametrize("flavour", FLAVOURS)
async def test_a_per_field_argument_is_refused(scott_base: Path, flavour: str) -> None:
    server = _server(scott_base, flavour)
    with pytest.raises(ToolError) as raised:
        await server.call_tool(name="query", arguments={"metrics": ["emp.sum_sal"]})
    assert "metrics" in str(raised.value)


@pytest.mark.parametrize("flavour", FLAVOURS)
async def test_a_set_query_stage_list_runs(scott_base: Path, flavour: str) -> None:
    found = await rows(_server(scott_base, flavour), query=SET_QUERY)
    assert {r["job"] if "job" in r else next(iter(r.values())) for r in found} >= {"CLERK", "MANAGER", "ANALYST"}


# --------------------------------------------------------------------------- #
# Advanced shapes: their types, one line each
# --------------------------------------------------------------------------- #
def _shape_descriptions() -> dict[str, str]:
    schema = surface("json").tools["query"].input_schema
    defs = schema["$defs"]
    query_props = defs["SlayerQuery"]["properties"]
    population = json.dumps(query_props["population"])
    joined = next((name for name in defs if f"#/$defs/{name}" in population and name != "SlayerQuery"), None)
    assert joined is not None, "the population names no joined-population definition"
    return {
        "extensions": query_props["extensions"].get("description") or "",
        "joined population": defs[joined].get("description") or "",
        "set query": defs["SetQuery"].get("description") or "",
        "refine": schema["properties"]["refine"].get("description") or "",
    }


@pytest.mark.parametrize("shape", ["extensions", "joined population", "set query", "refine"])
def test_an_advanced_shape_has_one_line_naming_a_help_reference(shape: str) -> None:
    text = _shape_descriptions()[shape]
    assert text, shape
    assert "\n" not in text, shape
    refs = HELP_REF.findall(text)
    assert refs, shape
    for ref in refs:
        assert catalog("json").get(ref) is not None, ref


def test_the_advanced_shapes_keep_their_types() -> None:
    defs = surface("json").tools["query"].input_schema["$defs"]
    assert {"DatasetExtension", "SetQuery", "QueryRefinement"} <= set(defs)
    assert defs["SetQuery"].get("properties"), "SetQuery lost its type"
