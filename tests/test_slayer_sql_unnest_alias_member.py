"""Spec: lang/relations › A member read off an UNNEST alias names the alias."""

from __future__ import annotations

import re

import pytest

from slayer.engine.query_engine import SlayerQueryEngine
from tests._list_fix_fixtures import assert_no_minted_name, fix_text, list_fixture, refusal
from tests._slayer_sql_fixtures import COLUMN_ERROR, MODULE_LOOP, error, result_rows, run

lists = list_fixture()
ELEMENTS = [("a",), ("b",), ("b",), ("c",), ("c",)]


def _names(text: str, spelling: str) -> bool:
    """``text`` spells ``spelling`` as a name of its own, not as the head of a dotted name."""
    return re.search(rf"(?<![\w.\"]){re.escape(spelling)}(?![\w\"]|\.\w)", text) is not None


async def _member_fix(engine: SlayerQueryEngine, text: str, *, name: str, element: str) -> str:
    """The column error's fix: it names ``element`` to read and not the refused name."""
    refused = await refusal(engine, text, error(COLUMN_ERROR))
    assert refused.name == name, refused.name
    fix = fix_text(refused)
    assert _names(fix, element), fix
    assert ".value" not in fix, fix
    assert ".item" not in fix, fix
    assert "Did you mean" not in f"{refused} {fix}", refused
    assert_no_minted_name(f"{refused} {fix}")
    return fix


@MODULE_LOOP
async def test_the_element_spelling_off_an_alias(lists: SlayerQueryEngine) -> None:
    fix = await _member_fix(lists, "SELECT e.value FROM customers CROSS JOIN UNNEST(tags) AS e", name="e.value",
                            element="e")
    assert "element" in fix.lower(), fix


#: Statement → the refused name: ``e.<member>`` in each clause, and off a qualified operand.
PLACES = {
    "SELECT name FROM customers CROSS JOIN UNNEST(tags) AS e WHERE e.value = 'b'": "e.value",
    "SELECT COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY e.value": "e.value",
    "SELECT name FROM customers CROSS JOIN UNNEST(tags) AS e ORDER BY e.value": "e.value",
    "SELECT e.value FROM customers c CROSS JOIN UNNEST(c.tags) AS e": "e.value",
    "SELECT e.item FROM customers CROSS JOIN UNNEST(tags) AS e": "e.item",
    "WITH t AS (SELECT e.value AS tag FROM customers CROSS JOIN UNNEST(tags) AS e) SELECT tag FROM t": "e.value",
}


@MODULE_LOOP
@pytest.mark.parametrize("text", PLACES, ids=["where", "group by", "order by", "qualified operand", "another member",
                                              "cte"])
async def test_a_member_off_an_alias_in_each_place(lists: SlayerQueryEngine, text: str) -> None:
    await _member_fix(lists, text, name=PLACES[text], element="e")


@MODULE_LOOP
@pytest.mark.parametrize(("member", "name"), [("u.value", "u.value"), ("tag.value", "tag.value")],
                         ids=["off the alias", "off the column alias"])
async def test_a_column_alias(lists: SlayerQueryEngine, member: str, name: str) -> None:
    await _member_fix(lists, f"SELECT {member} FROM customers CROSS JOIN UNNEST(tags) AS u(tag)", name=name,
                      element="u.tag")


@MODULE_LOOP
async def test_a_column_alias_named_like_another_column(lists: SlayerQueryEngine) -> None:
    await _member_fix(lists, "SELECT e.value FROM customers AS c CROSS JOIN UNNEST(c.tags) AS e(id)", name="e.value",
                      element="e.id")


@MODULE_LOOP
async def test_a_quoted_alias(lists: SlayerQueryEngine) -> None:
    refused = await refusal(lists, 'SELECT "El".value FROM customers CROSS JOIN UNNEST(tags) AS "El"',
                            error(COLUMN_ERROR))
    fix = fix_text(refused)
    assert refused.name == "El.value", refused.name
    assert '"El"' in fix, fix
    assert '"El".value' not in fix, fix
    assert "El.value" not in fix, fix


@MODULE_LOOP
async def test_the_alias_itself(lists: SlayerQueryEngine) -> None:
    response = await run(lists, "SELECT e, COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1 "
                                "ORDER BY 1")
    assert result_rows(response) == [("a", 1), ("b", 2), ("c", 2)]


@MODULE_LOOP
@pytest.mark.parametrize("text", [
    "SELECT tag FROM customers CROSS JOIN UNNEST(tags) AS u(tag) ORDER BY 1",
    "SELECT u.tag FROM customers CROSS JOIN UNNEST(tags) AS u(tag) ORDER BY 1",
    'SELECT "El" FROM customers CROSS JOIN UNNEST(tags) AS "El" ORDER BY 1',
], ids=["column alias", "qualified column alias", "quoted alias"])
async def test_each_alias_form_still_reads(lists: SlayerQueryEngine, text: str) -> None:
    assert result_rows(await run(lists, text)) == ELEMENTS
