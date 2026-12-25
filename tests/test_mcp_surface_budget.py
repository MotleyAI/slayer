"""What the MCP server advertises fits Claude Code's view: ≤2048-char descriptions, full input schemas."""

from __future__ import annotations

import asyncio
import inspect
import re
import tempfile
import warnings
from functools import cache
from typing import Annotated, Any

import pytest
from mcp.server.mcpserver import MCPServer
from pydantic import BaseModel, Field
from pydantic.json_schema import PydanticJsonSchemaWarning

import slayer.mcp.server as server_mod
from slayer.mcp.server import create_mcp_server
from slayer.memories.help_seed import load_help_topics
from slayer.storage.yaml_storage import YAMLStorage

DESCRIPTION_BUDGET = 2048
INSTRUCTIONS_LIMIT = 1000
FIVE_TOPICS = {"aggregations", "transforms", "time", "relationships", "json_queries"}

_INSTRUCTIONS = ("<instructions>",)
_TOOL_DESCRIPTION = ("<tool description>",)

#: A dotted or ``__``-flattened path in a ``"dimensions"`` list, or a ``partition_by=`` key, ending in ``_id``.
_ID_GROUPING = re.compile(
    r'"dimensions":\s*\[[^\]]*?\b[A-Za-z]\w*?(?:\.|__)\w*_id\b|partition_by=\[?(?:[\w.]+,\s*)*[\w.]*_id\b')


_STORE = tempfile.TemporaryDirectory()


@cache
def _server_and_tools() -> tuple[Any, dict[str, Any]]:
    server = create_mcp_server(storage=YAMLStorage(base_dir=_STORE.name), _seed_help=False)
    return server, {t.name: t for t in asyncio.run(server.list_tools())}


def _tools() -> dict[str, Any]:
    return _server_and_tools()[1]


TOOL_NAMES = sorted(_tools())


def _descriptions(node: Any, path: tuple[str, ...] = ()) -> list[tuple[tuple[str, ...], str]]:
    """Every string ``description`` in a JSON schema, with its path."""
    out: list[tuple[tuple[str, ...], str]] = []
    if isinstance(node, dict):
        for key, child in node.items():
            if key == "description" and isinstance(child, str):
                out.append((path, child))
            else:
                out.extend(_descriptions(child, (*path, key)))
    elif isinstance(node, list):
        for i, child in enumerate(node):
            out.extend(_descriptions(child, (*path, str(i))))
    return out


def _query_texts() -> dict[tuple[str, ...], str]:
    query = _tools()["query"]
    texts = dict(_descriptions(query.input_schema))
    texts[_TOOL_DESCRIPTION] = query.description or ""
    return texts


def _inspect_call_refs(text: str) -> list[set[str]]:
    """The ``help:<topic>`` ids inside each ``inspect(..., entity_type='help')`` call in ``text``."""
    return [
        set(re.findall(r"help:(\w+(?:\.\w+)*)", call))
        for call in re.findall(r"inspect\((.*?)\)", text, re.S)
        if re.search(r"""entity_type=['"]help['"]""", call)
    ]


# --------------------------------------------------------------------------- #
# Tool descriptions
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("name", TOOL_NAMES)
def test_description_within_budget(name: str) -> None:
    assert len(_tools()[name].description or "") <= DESCRIPTION_BUDGET


@pytest.mark.parametrize("name", TOOL_NAMES)
def test_description_is_dedented(name: str) -> None:
    description = _tools()[name].description or ""
    assert description == inspect.cleandoc(description)


@pytest.mark.parametrize("name", TOOL_NAMES)
def test_description_has_no_args_section(name: str) -> None:
    assert not re.search(r"^\s*Args:\s*$", _tools()[name].description or "", re.M)


def test_server_builds_without_json_schema_warnings(tmp_path) -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("error", PydanticJsonSchemaWarning)
        server = create_mcp_server(storage=YAMLStorage(base_dir=str(tmp_path)), _seed_help=False)
        asyncio.run(server.list_tools())


def test_edit_dataset_unset_parameters_are_optional_without_default() -> None:
    schema = _tools()["edit_dataset"].input_schema
    for param in ("query_variables", "meta"):
        assert "default" not in schema["properties"][param], param
        assert param not in schema.get("required", []), param


@pytest.mark.parametrize("name", TOOL_NAMES)
def test_every_parameter_described(name: str) -> None:
    props = _tools()[name].input_schema.get("properties", {})
    undescribed = [p for p, schema in props.items() if not (schema.get("description") or "").strip()]
    assert undescribed == []


def test_budget_constant_is_the_claude_code_default() -> None:
    assert server_mod.MAX_TOOL_DESCRIPTION_CHARS == DESCRIPTION_BUDGET


def test_over_budget_description_fails() -> None:
    def too_long() -> None:
        pass

    too_long.__doc__ = "x" * (DESCRIPTION_BUDGET + 1)
    with pytest.raises(ValueError) as ei:
        server_mod._agent_description(too_long)
    assert "too_long" in str(ei.value)
    assert str(DESCRIPTION_BUDGET + 1) in str(ei.value)


def test_agent_description_dedents_the_docstring() -> None:
    def tool() -> None:
        """First line.

        Indented body.
        """

    assert server_mod._agent_description(tool) == "First line.\n\nIndented body."


# --------------------------------------------------------------------------- #
# Server instructions
# --------------------------------------------------------------------------- #
def test_instructions_within_budget_and_carry_the_help_call() -> None:
    instructions = _server_and_tools()[0].instructions or ""
    assert len(instructions) < INSTRUCTIONS_LIMIT
    assert any(FIVE_TOPICS <= refs for refs in _inspect_call_refs(instructions))


# --------------------------------------------------------------------------- #
# Description mechanism
# --------------------------------------------------------------------------- #
class _Payload(BaseModel):
    x: int = 0


async def test_mcpserver_description_kwarg_and_annotated_field_description() -> None:
    mcp = MCPServer("probe")

    @mcp.tool(description="replaced")
    async def probe(p: Annotated[_Payload | None, Field(description="param text")] = None) -> str:
        """Docstring text."""
        return ""

    tool = next(t for t in await mcp.list_tools() if t.name == "probe")
    assert tool.description == "replaced"
    prop = tool.input_schema["properties"]["p"]
    assert prop["description"] == "param text"
    assert "anyOf" in prop or "$ref" in prop


def test_refine_property_carries_its_own_description() -> None:
    prop = _tools()["query"].input_schema["properties"]["refine"]
    assert (prop.get("description") or "").strip()
    assert "anyOf" in prop or "$ref" in prop


# --------------------------------------------------------------------------- #
# Query texts and help bodies
# --------------------------------------------------------------------------- #
def _surface_texts() -> dict[tuple[str, ...], str]:
    """The query description and schema descriptions, the instructions, and every help topic body."""
    texts = _query_texts()
    texts[_INSTRUCTIONS] = _server_and_tools()[0].instructions or ""
    texts.update({(f"<{t.id}>",): t.learning for t in load_help_topics()})
    return texts


def test_no_example_groups_by_an_id() -> None:
    hits = {path: _ID_GROUPING.findall(text) for path, text in _surface_texts().items()}
    assert {path: found for path, found in hits.items() if found} == {}


def test_refinement_clauses_point_to_the_query_fields() -> None:
    defs = _tools()["query"].input_schema["$defs"]
    query_props = defs["SlayerQuery"]["properties"]
    for field, schema in defs["QueryRefinement"]["properties"].items():
        text = schema.get("description") or ""
        assert field in text, field
        assert len(text) <= 120, (field, text)
        assert text != query_props[field].get("description"), field


def test_metric_expression_points_to_the_metrics_field() -> None:
    extension = _tools()["query"].input_schema["$defs"]["DatasetExtension"]["properties"]["metrics"]
    metric = extension["items"]
    text = metric["properties"]["expression"].get("description") or ""
    assert "metrics" in text
    assert len(text) <= 200, text


def test_date_range_is_described() -> None:
    text = _tools()["query"].input_schema["$defs"]["TimeDimension"]["properties"]["date_range"].get("description") or ""
    for needle in ("change,", "change_pct", "time_shift", "window=", "cumsum"):
        assert needle in text, needle
