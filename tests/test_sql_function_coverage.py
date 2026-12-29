"""Every engine function is standard SQL or documented, with its signature, in the SQL set's reference.

A function is named by a call written in an inline code span of the reference's ``Functions`` section (its signature);
the section's fenced statements are its example calls.

Spec: mcp/flavours › Function names are documented where the flavour's agent reads them.
"""

from __future__ import annotations

import re
from collections.abc import AsyncIterator

import pytest

from slayer.core.enums import ALL_TRANSFORMS, BUILTIN_AGGREGATIONS
from slayer.core.errors import UnknownFunctionError
from slayer.core.keys import SCALAR_SPECS, STANDARD_SQL_FUNCTIONS
from slayer.core.markdown import section_anchors, section_subtree
from slayer.core.syntax import call_spans, parse_expr
from slayer.engine.query_engine import SlayerQueryEngine
from tests._help_fixtures import topic
from tests._mcp_flavours import catalog, statement_fences, surface
from tests._slayer_sql_fixtures import run
from tests._sql_reference_fixtures import make_reference_engine

ENGINE_FUNCTIONS = frozenset(BUILTIN_AGGREGATIONS) | frozenset(ALL_TRANSFORMS) | frozenset(SCALAR_SPECS)
_FENCE = re.compile(r"^```.*?^```[ \t]*$", re.S | re.M)
_CODE_SPAN = re.compile(r"`([^`\n]+)`")
#: Scalar names a description may hold as ordinary words ("left", "now", …): more is a function list.
_PROSE_NAMES = 4


@pytest.fixture
async def engine() -> AsyncIterator[SlayerQueryEngine]:
    async for e in make_reference_engine():
        yield e


def _function_section() -> str:
    body = topic(catalog("sql"), "sql_queries").body
    anchor = next((a for a in section_anchors(body) if a.startswith("functions")), None)
    assert anchor is not None, "help:sql_queries has no Functions section"
    section = section_subtree(body, anchor)
    assert section is not None
    return section


def _named() -> set[str]:
    spans = _CODE_SPAN.findall(_FENCE.sub("", _function_section()))
    return {call.name.casefold() for span in spans for call in call_spans(span)}


def _known(name: str) -> bool:
    try:
        parse_expr(f"{name}(orders.amount)")
    except UnknownFunctionError:
        return False
    except ValueError:
        return True  # an arity or argument refusal: the name is known
    return True


def test_the_standard_set_holds_engine_functions_only() -> None:
    assert STANDARD_SQL_FUNCTIONS
    assert set(STANDARD_SQL_FUNCTIONS) - ENGINE_FUNCTIONS == set()


def test_every_engine_function_is_standard_or_documented() -> None:
    named = _named()
    assert sorted(ENGINE_FUNCTIONS - set(STANDARD_SQL_FUNCTIONS) - named) == []


def test_no_standard_function_is_documented() -> None:
    assert sorted(set(STANDARD_SQL_FUNCTIONS) & _named()) == []


def test_the_reference_names_no_function_the_engine_lacks() -> None:
    assert sorted(n for n in _named() if not _known(n)) == []


def test_the_section_says_an_unknown_function_lists_the_known_ones() -> None:
    assert re.search(r"unknown function", _function_section(), re.I)


def test_the_section_has_example_calls() -> None:
    assert statement_fences(_function_section())


async def test_every_example_call_runs_without_a_warning(engine: SlayerQueryEngine) -> None:
    failures = []
    for statement in statement_fences(_function_section()):
        try:
            response = await run(engine, statement)
        except Exception as exc:  # noqa: BLE001 — every failure is reported
            failures.append(f"{statement}: {exc}")
            continue
        if response.warnings:
            failures.append(f"{statement}: {response.warnings}")
    assert failures == []


@pytest.mark.parametrize("toolset", ["all", "query"])
def test_the_sql_query_tool_lists_no_function_names(toolset: str) -> None:
    texts = {where: text for where, text in surface("sql", toolset).texts().items()
             if where == "query description" or where.startswith("query schema")}
    words = {where: set(re.findall(r"[a-z_][a-z0-9_]*", text)) for where, text in texts.items()}
    assert {where: sorted(found & set(SCALAR_SPECS)) for where, found in words.items()
            if len(found & set(SCALAR_SPECS)) > _PROSE_NAMES} == {}
