"""The structure of every agent-facing text, for each flavour × toolset × storage mode.

Spec: mcp/tool-surface › Server instructions hold the workflow and the one-query rule; › The query tool description
fits its flavour; › Each language token has one owning field; › Every help reference names a catalog topic; › Every
tool parameter is described in the input schema. mcp/flavours › Texts are written in the flavour's language; ›
Function names are documented where the flavour's agent reads them; › Texts name only served tools.
mcp/server-runtime › MCP server identity. mcp/query-tool › The query tool names SQL and its help topic.
cli/read-only-storage › Agent-facing text names only served tools.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

import slayer.mcp.server as server_mod
from slayer.core.enums import ALL_TRANSFORMS, BUILTIN_AGGREGATIONS
from slayer.core.errors import UnknownFunctionError
from slayer.core.keys import SCALAR_SPECS
from slayer.core.syntax import parse_expr
from slayer.storage.yaml_storage import YAMLStorage
from tests._help_fixtures import topic
from tests._mcp_flavours import (
    COMBO_IDS,
    COMBOS,
    FLAVOURS,
    HELP_REF,
    QUERY_TOOLSET,
    SHAPE_TOPIC,
    SQL_TOPICS,
    call,
    catalog,
    flavoured_server,
    help_calls,
    served_names,
    surface,
)
from tests.test_mcp_tool_metadata import TOOLS

INSTRUCTIONS_LIMIT = 1000
DESCRIPTION_BUDGET = 2048
SERVER_DESCRIPTION_LIMIT = 300
FUNCTION_NAMES = frozenset(BUILTIN_AGGREGATIONS) | frozenset(ALL_TRANSFORMS) | frozenset(SCALAR_SPECS)
_METRICS = "query schema $defs/SlayerQuery/properties/metrics"
#: The one description listing the function names, per flavour; the SQL flavour lists them in no description.
FUNCTION_OWNER = {"json": _METRICS}
#: Language token -> the one description explaining it, in the JSON flavour.
TOKEN_OWNERS: dict[str, str] = {
    "partition_by=": _METRICS,
    "window=": _METRICS,
    "FILTER (WHERE": _METRICS,
    "direction=": _METRICS,
    "IS DISTINCT FROM": "query schema $defs/SlayerQuery/properties/filters",
}
#: Tokens no SQL-flavour ``query`` description explains; ``help:sql_queries`` does.
SQL_TOKENS = ("window=", "FILTER (WHERE", "WITH FILL", "QUALIFY", "PARTITION BY EXCLUDING", "PER (")
#: An ``_id`` column grouped by in a query object (dimensions, ``partition_by``) or a statement.
_ID_GROUPING = re.compile(
    r'"dimensions":\s*\[[^\]]*?\b[A-Za-z]\w*?(?:\.|__)\w*_id\b'
    r"|partition_by=\[?(?:[\w.]+,\s*)*[\w.]*_id\b"
    r"|\b(?:GROUP BY|PARTITION BY(?:\s+EXCLUDING)?|PER\s*\()\s*(?:[\w.]+,\s*)*[\w.]*_id\b",
    re.I,
)


def _hidden_tools(toolset: str, read_only: bool) -> re.Pattern[str] | None:
    hidden = sorted(set(TOOLS) - served_names(toolset=toolset, read_only=read_only))
    return re.compile(r"\b(" + "|".join(hidden) + r")\b") if hidden else None


def _words(text: str) -> set[str]:
    return set(re.findall(r"[A-Za-z_][A-Za-z0-9_]*", text))


def _query_texts(flavour: str) -> dict[str, str]:
    return {k: v for k, v in surface(flavour).texts().items() if k == "query description" or k.startswith("query schema")}


# --------------------------------------------------------------------------- #
# Instructions and descriptions, every combination
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("flavour", "toolset", "read_only"), COMBOS, ids=COMBO_IDS)
class TestEveryCombination:
    def test_the_served_tools(self, flavour: str, toolset: str, read_only: bool) -> None:
        assert set(surface(flavour, toolset, read_only).tools) == served_names(toolset=toolset, read_only=read_only)

    def test_instructions_within_the_limit_with_a_resolving_help_call(self, flavour: str, toolset: str,
                                                                      read_only: bool) -> None:
        instructions = surface(flavour, toolset, read_only).instructions
        assert 0 < len(instructions) < INSTRUCTIONS_LIMIT
        if flavour == "sql":
            assert "help:" not in instructions, instructions
            return
        calls = help_calls(instructions)
        assert calls, instructions
        assert all(calls), instructions
        for refs in calls:
            for ref in refs:
                assert catalog(flavour).get(ref) is not None, ref

    def test_instructions_name_the_workflow_in_order(self, flavour: str, toolset: str, read_only: bool) -> None:
        instructions = surface(flavour, toolset, read_only).instructions
        positions = [re.search(rf"\b{name}\b", instructions) for name in ("search", "inspect", "query")]
        assert all(positions), instructions
        starts = [p.start() for p in positions if p is not None]
        assert starts == sorted(starts), instructions

    def test_descriptions_within_the_budget(self, flavour: str, toolset: str, read_only: bool) -> None:
        for name, tool in surface(flavour, toolset, read_only).tools.items():
            assert len(tool.description or "") <= DESCRIPTION_BUDGET, name

    def test_every_top_level_parameter_is_described(self, flavour: str, toolset: str, read_only: bool) -> None:
        for name, tool in surface(flavour, toolset, read_only).tools.items():
            if flavour == "sql" and name in QUERY_TOOLSET:
                continue  # a name that says what it holds may go undescribed
            props = tool.input_schema.get("properties", {})
            assert [p for p, s in props.items() if not (s.get("description") or "").strip()] == [], name

    def test_no_text_names_an_unserved_tool(self, flavour: str, toolset: str, read_only: bool) -> None:
        hidden = _hidden_tools(toolset, read_only)
        if hidden is None:
            return
        found = {where: sorted(set(hidden.findall(text)))
                 for where, text in surface(flavour, toolset, read_only).texts().items() if hidden.search(text)}
        assert found == {}

    def test_every_help_pointer_resolves_and_is_the_flavours_own(self, flavour: str, toolset: str,
                                                                 read_only: bool) -> None:
        other = SHAPE_TOPIC["sql" if flavour == "json" else "json"]
        for where, text in surface(flavour, toolset, read_only).texts().items():
            for ref in HELP_REF.findall(text):
                assert catalog(flavour).get(ref) is not None, (where, ref)
                assert ref.split("#")[0] != other, (where, ref)
                if flavour == "sql":
                    assert ref.split("#")[0] in SQL_TOPICS, (where, ref)

    def test_the_server_description(self, flavour: str, toolset: str, read_only: bool) -> None:
        description = surface(flavour, toolset, read_only).description
        assert 0 < len(description) <= SERVER_DESCRIPTION_LIMIT


def test_over_long_instructions_fail_the_build(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    assert server_mod.MAX_INSTRUCTIONS_CHARS == INSTRUCTIONS_LIMIT
    monkeypatch.setattr(server_mod, "MAX_INSTRUCTIONS_CHARS", 10)
    storage = YAMLStorage(base_dir=str(tmp_path))
    with pytest.raises(ValueError) as raised:  # noqa: PT011 — the message is asserted
        server_mod.create_mcp_server(storage=storage)
    assert "instructions" in str(raised.value)
    assert re.search(r"\b\d{2,}\b", str(raised.value)), str(raised.value)


# --------------------------------------------------------------------------- #
# The query tool
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("flavour", FLAVOURS)
def test_the_query_description_fits_its_flavour(flavour: str) -> None:
    description = surface(flavour).tools["query"].description or ""
    assert len(description) <= DESCRIPTION_BUDGET
    assert "20" in description
    assert f"help:{SHAPE_TOPIC[flavour]}" in description


def test_the_sql_description_names_the_sql_argument() -> None:
    assert re.search(r"\bsql\b", surface("sql").tools["query"].description or "")


@pytest.mark.parametrize("flavour", FLAVOURS)
async def test_the_sql_topic_is_reachable_on_both_flavours(tmp_path: Path, flavour: str) -> None:
    server = flavoured_server(YAMLStorage(base_dir=str(tmp_path)), flavor=flavour)
    try:
        text = await call(server, "inspect", reference="help:sql_queries", entity_type="help")
    finally:
        await getattr(server, "_slayer_engine").aclose()
    assert topic(catalog(flavour), "sql_queries").body.strip()[-60:] in text


@pytest.mark.parametrize("token", sorted(TOKEN_OWNERS))
def test_a_token_has_one_owner(token: str) -> None:
    owner = TOKEN_OWNERS[token]
    texts = _query_texts("json")
    assert token in texts.get(owner, ""), f"{token!r} missing from {owner}"
    assert [where for where, text in texts.items() if where != owner and token in text] == []


@pytest.mark.parametrize("token", SQL_TOKENS)
def test_a_sql_token_is_explained_by_the_reference_only(token: str) -> None:
    assert [where for where, text in _query_texts("sql").items() if token in text] == []
    assert token in topic(catalog("sql"), "sql_queries").body


def test_a_refinement_clause_points_to_the_query_field() -> None:
    text = _query_texts("json").get("query schema $defs/QueryRefinement/properties/metrics", "")
    assert "metrics" in text
    assert len(text) <= 120


def test_the_function_names_are_the_engines() -> None:
    texts = surface("json").texts()
    assert FUNCTION_NAMES - _words(texts.get(FUNCTION_OWNER["json"], "")) == set()


def test_a_listed_function_is_callable() -> None:
    unknown = []
    for name in sorted(FUNCTION_NAMES):
        try:
            parse_expr(f"{name}(orders.amount)")
        except UnknownFunctionError:
            unknown.append(name)
        except ValueError:
            continue  # an arity or argument refusal: the name is known
    assert unknown == []


@pytest.mark.parametrize("flavour", FLAVOURS)
def test_no_other_description_repeats_the_function_list(flavour: str) -> None:
    repeats = [where for where, text in surface(flavour).texts().items()
               if where != FUNCTION_OWNER.get(flavour) and len(FUNCTION_NAMES & _words(text)) > len(FUNCTION_NAMES) // 2]
    assert repeats == []


@pytest.mark.parametrize("flavour", FLAVOURS)
def test_no_example_groups_by_an_id(flavour: str) -> None:
    texts = {**surface(flavour).texts(), **{f"help:{t.id}": t.body for t in catalog(flavour).topics}}
    assert {where: _ID_GROUPING.findall(text) for where, text in texts.items() if _ID_GROUPING.search(text)} == {}
