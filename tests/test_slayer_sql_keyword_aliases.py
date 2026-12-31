"""Spec: lang/statements › A keyword after AS is an alias; A keyword-named alias refused bare names its quoted form."""

from __future__ import annotations

from pathlib import Path

import pytest

from slayer.core import syntax
from slayer.engine.query_engine import SlayerQueryEngine
from tests._slayer_sql_doors import DOORS, door_refusal, door_run
from tests._slayer_sql_fixtures import CONFORMANCES, MODULE_LOOP, SYNTAX_ERROR, error, parse_statement, refused, run
from tests._statement_shop_fixtures import door_store_fixture, shop_fixtures

backend, shop = shop_fixtures()
scott_base = door_store_fixture()
NAMES = ["Ann", "Bob", "Cy"]
LISTED = ("select", "from", "where", "group", "having", "order", "limit", "offset", "union", "intersect", "except",
          "join", "inner", "left", "right", "full", "cross", "natural", "on", "using", "as", "asc", "desc", "nulls",
          "window", "fetch")
#: Every statement keyword but ``with``: the listed ones and any the parser adds.
KEYWORDS = sorted({*LISTED, *getattr(syntax, "_CLAUSE_WORDS", ())} - {"with"})


# --------------------------------------------------------------------------- #
# A keyword after AS is an alias
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("keyword", KEYWORDS)
def test_a_keyword_reads_as_a_select_alias(keyword: str) -> None:
    bare = parse_statement(f"SELECT name AS {keyword} FROM customers")
    quoted = parse_statement(f'SELECT name AS "{keyword}" FROM customers')
    assert bare.body.items[0].alias.name == keyword
    assert quoted.body.items[0].alias.name == keyword
    assert bare.body.source.parts == quoted.body.source.parts


@pytest.mark.parametrize("keyword", KEYWORDS)
def test_a_keyword_reads_as_a_relation_alias(keyword: str) -> None:
    bare = parse_statement(f'SELECT "{keyword}".id FROM orders AS {keyword}')
    quoted = parse_statement(f'SELECT "{keyword}".id FROM orders AS "{keyword}"')
    assert bare.body.source.alias.name == keyword
    assert quoted.body.source.alias.name == keyword


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("keyword", KEYWORDS)
async def test_a_keyword_named_select_alias(shop: SlayerQueryEngine, keyword: str, conformance: str) -> None:
    quoted = await run(shop, f'SELECT name AS "{keyword}" FROM customers ORDER BY 1', conformance=conformance)
    bare = await run(shop, f"SELECT name AS {keyword} FROM customers ORDER BY 1", conformance=conformance)
    assert bare.columns == [keyword]
    assert bare.data == [{keyword: name} for name in NAMES]
    assert bare.data == quoted.data


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("keyword", KEYWORDS)
async def test_a_keyword_named_relation_alias(shop: SlayerQueryEngine, keyword: str, conformance: str) -> None:
    quoted = await run(shop, f'SELECT "{keyword}".id FROM orders AS "{keyword}" ORDER BY 1', conformance=conformance)
    bare = await run(shop, f'SELECT "{keyword}".id FROM orders AS {keyword} ORDER BY 1', conformance=conformance)
    assert bare.data == [{"id": 1}, {"id": 2}, {"id": 3}]
    assert bare.data == quoted.data


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_read_back_in_quotes(shop: SlayerQueryEngine, conformance: str) -> None:
    response = await run(shop, 'SELECT name AS limit FROM customers ORDER BY "limit" DESC', conformance=conformance)
    assert response.data == [{"limit": name} for name in reversed(NAMES)]


WITH_ALIASES = ["SELECT name AS with FROM customers", "SELECT id FROM orders AS with"]


@pytest.mark.parametrize("text", WITH_ALIASES)
def test_with_does_not_read_as_an_alias(text: str) -> None:
    with pytest.raises(error(SYNTAX_ERROR)) as raised:
        parse_statement(text)
    assert getattr(raised.value, "position") == text.index("with")


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("text", WITH_ALIASES)
async def test_with_stays_quoted(shop: SlayerQueryEngine, text: str, conformance: str) -> None:
    refusal = await refused(shop, text, SYNTAX_ERROR, conformance=conformance)
    assert refusal.position == text.index("with")
    assert '"with"' in str(refusal)


def test_a_keyword_without_as_does_not_read_as_an_alias() -> None:
    with pytest.raises(error(SYNTAX_ERROR)):
        parse_statement("SELECT name limit 5 FROM customers")


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_without_as(shop: SlayerQueryEngine, conformance: str) -> None:
    await refused(shop, "SELECT name limit 5 FROM customers", SYNTAX_ERROR, conformance=conformance)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_keyword_without_as_still_begins_its_clause(shop: SlayerQueryEngine, conformance: str) -> None:
    response = await run(shop, "SELECT name FROM customers ORDER BY name limit 2", conformance=conformance)
    assert response.data == [{"name": "Ann"}, {"name": "Bob"}]


@pytest.mark.parametrize("door", DOORS)
async def test_a_keyword_named_alias_on_every_door(scott_base: Path, monkeypatch: pytest.MonkeyPatch,
                                                   door: str) -> None:
    answer = await door_run(door, scott_base, "SELECT ename AS limit FROM scott_model.emp WHERE empno = 7839",
                            monkeypatch=monkeypatch)
    assert answer.rows == [{"limit": "KING"}]


# --------------------------------------------------------------------------- #
# A keyword-named alias refused bare names its quoted form
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("clause", ["ORDER BY", "GROUP BY"])
@pytest.mark.parametrize("written", ["{}", '"{}"'], ids=["defined bare", "defined quoted"])
@pytest.mark.parametrize("keyword", ["limit", "order"])
async def test_a_bare_key_names_the_quoted_alias(shop: SlayerQueryEngine, keyword: str, written: str, clause: str,
                                                 conformance: str) -> None:
    text = f"SELECT name AS {written.format(keyword)} FROM customers {clause} {keyword}"
    refusal = await refused(shop, text, SYNTAX_ERROR, conformance=conformance)
    assert refusal.position == len(text) - len(keyword)
    assert "keyword" in str(refusal).lower()
    assert f'"{keyword}"' in str(refusal)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_bare_alias_without_as_names_the_quoted_alias(shop: SlayerQueryEngine, conformance: str) -> None:
    refusal = await refused(shop, 'SELECT name AS "limit", tier limit FROM customers', SYNTAX_ERROR,
                            conformance=conformance)
    assert "keyword" in str(refusal).lower()
    assert '"limit"' in str(refusal)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("text", [
    "SELECT name FROM customers ORDER BY limit",
    "SELECT name FROM customers GROUP BY limit",
    "SELECT name AS n FROM customers ORDER BY limit",
    'SELECT name AS "order" FROM customers ORDER BY limit',
])
async def test_a_keyword_that_names_no_alias(shop: SlayerQueryEngine, text: str, conformance: str) -> None:
    refusal = await refused(shop, text, SYNTAX_ERROR, conformance=conformance)
    assert refusal.position == len(text) - len("limit")
    assert '"limit"' not in str(refusal)


@pytest.mark.parametrize("door", DOORS)
async def test_a_bare_key_names_the_quoted_alias_on_every_door(scott_base: Path, monkeypatch: pytest.MonkeyPatch,
                                                               door: str) -> None:
    refusal = await door_refusal(door, scott_base, 'SELECT ename AS "limit" FROM scott_model.emp ORDER BY limit',
                                 monkeypatch=monkeypatch)
    assert "keyword" in refusal.text.lower()
    assert '"limit"' in refusal.text
