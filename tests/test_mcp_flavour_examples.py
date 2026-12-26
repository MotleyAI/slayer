"""Every example a flavour documents is in its language and runs on a seeded engine; paired examples agree.

Spec: mcp/flavours › Texts are written in the flavour's language. mcp/tool-surface › The query tool description fits
its flavour (examples run); › Documented examples are written qualified. help/topics › Shared topics show their
examples in the catalog's flavour (the two versions agree).
"""

from __future__ import annotations

import ast
import json
import re
import warnings
from collections.abc import AsyncIterator, Iterator
from typing import Any

import pytest
from mcp.server.mcpserver.exceptions import ToolError
from pydantic import BaseModel

from slayer.core.deprecation import DeprecatedInputFutureWarning
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from tests._help_fixtures import topic
from tests._mcp_flavours import (
    FLAVOURS,
    SHARED_TOPICS,
    call,
    catalog,
    fences,
    flavoured_server,
    is_query_object,
    query_object_fences,
    statement_fences,
    surface,
)
from tests._mcp_idiom_fixtures import make_idiom_engine
from tests._slayer_sql_fixtures import run

_CALL_START = re.compile(r"\b([a-z_]+)\(")
_STATEMENT = re.compile(r"^\s*(SELECT|WITH|DESCRIBE)\b", re.I)
#: Tools whose example calls are run; the others are only checked for their language.
_RUN = frozenset({"query", "inspect", "search", "save_memory", "datasets_summary", "recommend_population",
                  "create_dataset", "edit_dataset"})
#: Each tool's argument that carries a query.
_QUERY_ARGUMENT = {"query": ("query", "sql"), "save_memory": ("linked_entities",), "search": ("query",),
                   "create_dataset": ("query",), "edit_dataset": ("source_queries",)}
_LITERAL_NAMES = {"true": True, "false": False, "null": None, "True": True, "False": False, "None": None}


class ExampleCall(BaseModel):
    where: str
    tool: str
    arguments: dict[str, Any]


def _balanced(text: str, start: int) -> str | None:
    depth, quote, escaped = 0, "", False
    for i in range(start, len(text)):
        c = text[i]
        if quote:
            if escaped:
                escaped = False
            elif c == "\\":
                escaped = True
            elif c == quote:
                quote = ""
            continue
        if c in "'\"":
            quote = c
            continue
        depth += {"(": 1, ")": -1}.get(c, 0)
        if depth == 0:
            return text[: i + 1]
    return None


def _literal(node: ast.AST) -> Any:
    if isinstance(node, ast.Name) and node.id in _LITERAL_NAMES:
        return _LITERAL_NAMES[node.id]
    if isinstance(node, ast.Dict):
        return {_literal(k): _literal(v) for k, v in zip(node.keys, node.values) if k is not None}
    if isinstance(node, ast.List | ast.Tuple):
        return [_literal(e) for e in node.elts]
    value = ast.literal_eval(node)
    if value is Ellipsis:
        raise ValueError("a placeholder")
    return value


def _example_calls(where: str, text: str, tools: set[str]) -> Iterator[ExampleCall]:
    for match in _CALL_START.finditer(text):
        if match.group(1) not in tools:
            continue
        snippet = _balanced(text[match.start(1):], len(match.group(1)))
        if snippet is None:
            continue
        try:
            node = ast.parse(snippet, mode="eval").body
        except SyntaxError:
            continue
        if not isinstance(node, ast.Call) or node.args:
            continue
        try:
            arguments = {kw.arg: _literal(kw.value) for kw in node.keywords if kw.arg is not None}
        except ValueError:
            continue
        if arguments:
            yield ExampleCall(where=where, tool=match.group(1), arguments=arguments)


def collected(flavour: str) -> list[ExampleCall]:
    served = surface(flavour)
    return [c for where, text in served.texts().items() for c in _example_calls(where, text, set(served.tools))]


def _carried(example: ExampleCall) -> list[Any]:
    return [example.arguments[a] for a in _QUERY_ARGUMENT.get(example.tool, ()) if a in example.arguments]


def _help_examples(flavour: str) -> list[tuple[str, Any]]:
    out: list[tuple[str, Any]] = []
    for t in catalog(flavour).topics:
        out += [(t.id, q) for q in query_object_fences(t.body)]
        out += [(t.id, s) for s in statement_fences(t.body) if _STATEMENT.match(s)]
    return out


@pytest.fixture
async def engine() -> AsyncIterator[SlayerQueryEngine]:
    async for e in make_idiom_engine():
        yield e


async def _run_example(engine: SlayerQueryEngine, example: Any) -> list[tuple[Any, ...]]:
    """An example's rows; fails on a deprecated spelling."""
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        if isinstance(example, str):
            response = await run(engine, example)
        else:
            stages = example if isinstance(example, list) else [example]
            response = await engine.execute(
                query=[s if "operation" in s else SlayerQuery.model_validate(s) for s in stages])
    assert not [w for w in caught if isinstance(w.message, DeprecatedInputFutureWarning)], example
    assert not [w for w in response.warnings or [] if getattr(w, "kind", None) == "deprecated_input"], example
    return sorted((tuple(round(v, 6) if isinstance(v, float) else v for v in row.values()) for row in response.data),
                  key=repr)


# --------------------------------------------------------------------------- #
# The language of the examples
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("flavour", FLAVOURS)
def test_examples_are_collected(flavour: str) -> None:
    tools = {c.tool for c in collected(flavour)}
    assert "query" in tools, tools
    assert _help_examples(flavour), "no help example"


def test_the_sql_flavour_examples_carry_statements() -> None:
    for example in collected("sql"):
        if example.tool == "query":
            assert "sql" in example.arguments, example
            assert "query" not in example.arguments, example
        for carried in _carried(example):
            if isinstance(carried, list) and all(isinstance(e, str) for e in carried):
                continue  # a list of entity references
            assert isinstance(carried, str), example
            assert _STATEMENT.match(carried), example


def test_the_json_flavour_examples_carry_query_objects() -> None:
    for example in collected("json"):
        if example.tool == "query":
            assert "sql" not in example.arguments, example
        for carried in _carried(example):
            if isinstance(carried, list) and all(isinstance(e, str) for e in carried):
                continue
            assert is_query_object(carried), example


# --------------------------------------------------------------------------- #
# Every example runs
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("flavour", FLAVOURS)
async def test_every_example_call_runs(engine: SlayerQueryEngine, flavour: str) -> None:
    server = flavoured_server(engine.storage, flavor=flavour)
    failures: list[str] = []
    try:
        for example in collected(flavour):
            if example.tool in _RUN:
                try:
                    reply = await call(server, example.tool, **example.arguments)
                except ToolError as exc:
                    failures.append(f"{example.where}: {example.tool}: {exc}")
                    continue
                if reply.startswith("Error") or "is deprecated" in reply:
                    failures.append(f"{example.where}: {example.tool}: {reply[:300]}")
    finally:
        await getattr(server, "_slayer_engine").aclose()
    assert failures == []


@pytest.mark.parametrize(("flavour", "where", "example"), [
    pytest.param(f, w, e, id=f"{f}-{w}-{i}") for f in FLAVOURS for i, (w, e) in enumerate(_help_examples(f))])
async def test_every_help_example_runs(engine: SlayerQueryEngine, flavour: str, where: str, example: Any) -> None:
    await _run_example(engine, example)


def test_the_json_help_holds_no_statement_and_the_sql_help_no_query_object_outside_the_shape_topics() -> None:
    for t in SHARED_TOPICS:
        assert statement_fences(topic(catalog("json"), t).body) == [], t
        assert query_object_fences(topic(catalog("sql"), t).body) == [], t


# --------------------------------------------------------------------------- #
# Paired examples
# --------------------------------------------------------------------------- #
def _pairs() -> list[tuple[str, Any, str]]:
    """``(topic, query object, statement)`` of every example the two catalogs show differently."""
    out: list[tuple[str, Any, str]] = []
    for t in SHARED_TOPICS:
        json_fences = fences(topic(catalog("json"), t).body)
        sql_fences = fences(topic(catalog("sql"), t).body)
        assert len(json_fences) == len(sql_fences), t
        for (json_language, json_body), (sql_language, sql_body) in zip(json_fences, sql_fences):
            if (json_language, json_body) == (sql_language, sql_body):
                continue
            assert (json_language, sql_language) == ("json", "sql"), t
            out.append((t, json.loads(json_body), sql_body.strip()))
    return out


def test_the_shared_topics_hold_pairs() -> None:
    assert _pairs(), "no paired example"


async def test_the_two_versions_of_a_pair_agree(engine: SlayerQueryEngine) -> None:
    for where, query_object, statement in _pairs():
        if not (is_query_object(query_object) and _STATEMENT.match(statement)):
            continue
        assert await _run_example(engine, query_object) == await _run_example(engine, statement), where


def test_an_example_call_with_a_parenthesis_inside_a_string_is_collected() -> None:
    text = """query(sql="SELECT orders.status FROM orders WHERE orders.status = 'paid)'")"""
    assert [c.arguments for c in _example_calls("w", text, {"query"})] == [
        {"sql": "SELECT orders.status FROM orders WHERE orders.status = 'paid)'"}]


def test_named_stages_then_a_set_query_stage_are_a_query() -> None:
    assert is_query_object([{"name": "a", "population": "orders"}, {"operation": "intersect", "inputs": ["a"]}])
