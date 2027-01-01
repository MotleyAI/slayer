"""Spec: lang/statements › Variable placeholders stand where literals do (concatenations, date units, IN lists, no
second reading)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from sqlglot import exp

from slayer.core.errors import SlayerError
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._ossie_gate import IN_PROCESS
from tests._slayer_sql_doors import door_run
from tests._slayer_sql_fixtures import MODULE_LOOP, Backend, assert_rows, result_rows, run
from tests._slayer_sql_roundtrip import engine_dialect, generated_sql, normalised
from tests._slayer_sql_shop import shop_engine
from tests._slayer_sql_surfaces import deprecations, open_store

CONCATENATIONS = {"operator": "'{left}' || {{{name}}}", "function": "concat('{left}', {{{name}}})"}
PATTERNS = {"operator": "'%' || {q} || '%'", "function": "concat('%', {q}, '%')"}
LIKE = "SELECT COUNT(*) AS n FROM orders WHERE status LIKE {pattern}"
NATIVE_LIKE = {"population": "orders", "metrics": [{"metric": "count(orders.*)", "alias": "n"}],
               "filters": ["orders.status like '%{q}%'"]}
LABEL = "SELECT DISTINCT {concatenation} AS d FROM orders"
NATIVE_LABEL = {"population": "orders", "dimensions": [{"field": "'x{n}'", "alias": "d"}],
                "distinct_dimension_values": True}
#: Each value that folds, with the text the scenario names for it (None: whatever the native query returns).
FOLDED = {"integer": (10, "x10"), "float": (10.0, "x10.0"), "boolean": (True, None), "a quote": ("it's", "xit's"),
          "wildcards": ("50%_", "x50%_")}
HOSTILE = "SELECT COUNT(*) AS n FROM orders WHERE status = 'p' || {s}"
UNIT = "SELECT COUNT(*) AS n FROM orders WHERE date_diff({unit}, created_at, created_at) > -1"
IN_LIST = "SELECT DISTINCT status FROM orders WHERE id IN (1, {b}, {c})"
NATIVE_IN_LIST = {"population": "orders", "dimensions": ["orders.status"], "filters": ["orders.id IN (1, {b}, {c})"]}
OWN = " WITH (variables = (s = 'paid'))"
FLAGGED = " WITH (variables = (s = 'paid'), native_names = TRUE)"
QUOTED = "SELECT COUNT(*) AS n FROM orders WHERE status = '{s}'"
READINGS = {"a bare placeholder": "SELECT COUNT(*) AS n FROM orders WHERE status = {s}",
            "a concatenation": "SELECT COUNT(*) AS n FROM orders WHERE status LIKE '%' || {s}",
            "a quoted look-alike": QUOTED}


@pytest.fixture(scope="module", params=IN_PROCESS, name="backend")
def _backend(request: pytest.FixtureRequest) -> str:
    return request.param


@pytest_asyncio.fixture(scope="module", loop_scope="module", name="shop")
async def _shop(backend: Backend, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with shop_engine(tmp_path_factory.mktemp(f"concatenation_{backend}"), backend=backend) as engine:
        yield engine


def _label(spelling: str) -> str:
    return LABEL.format(concatenation=CONCATENATIONS[spelling].format(left="x", name="n"))


async def _statement_tree(engine: SlayerQueryEngine, text: str, *, variables: dict[str, Any]) -> exp.Expr:
    """The normalised SQL a dry run of statement ``text`` generates."""
    response = await run(engine, text, variables=variables, dry_run=True)
    assert response.sql is not None
    return normalised(response.sql, dialect=await engine_dialect(engine))


async def _native_tree(engine: SlayerQueryEngine, query: dict[str, Any], *, variables: dict[str, Any]) -> exp.Expr:
    """The normalised SQL a dry run of native ``query`` generates."""
    sql = await generated_sql(engine, query, variables=variables)
    return normalised(sql, dialect=await engine_dialect(engine))


def _strings(tree: exp.Expr) -> list[str]:
    return [literal.this for literal in tree.find_all(exp.Literal) if literal.is_string]


def _warning_text(warning: Any) -> str:
    return f"{warning.model_dump_json()} {warning.human_message()}"


async def _error(engine: SlayerQueryEngine, text: str, *, variables: dict[str, Any] | None = None) -> Exception:
    with pytest.raises((SlayerError, ValueError)) as raised:
        await run(engine, text, variables=variables)
    return raised.value


# --------------------------------------------------------------------------- #
# A concatenation is one literal
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("spelling", PATTERNS)
async def test_a_concatenation_counts_what_the_native_placeholder_counts(shop: SlayerQueryEngine, backend: str,
                                                                         spelling: str) -> None:
    variables = {"q": "ai"}
    response = await run(shop, LIKE.format(pattern=PATTERNS[spelling]), variables=variables)
    native = await shop.execute(NATIVE_LIKE, variables=variables)
    assert_rows(response, result_rows(native), backend=backend)
    assert_rows(response, [(5,)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("spelling", PATTERNS)
async def test_a_concatenation_generates_the_native_placeholders_sql(shop: SlayerQueryEngine, spelling: str) -> None:
    variables = {"q": "ai"}
    tree = await _statement_tree(shop, LIKE.format(pattern=PATTERNS[spelling]), variables=variables)
    assert tree == await _native_tree(shop, NATIVE_LIKE, variables=variables), tree.sql()
    assert "%ai%" in _strings(tree)


# --------------------------------------------------------------------------- #
# Each kind of value in a concatenation
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("spelling", CONCATENATIONS)
@pytest.mark.parametrize("kind", FOLDED)
async def test_each_kind_returns_the_native_value(shop: SlayerQueryEngine, kind: str, spelling: str) -> None:
    value, want = FOLDED[kind]
    native = await shop.execute(NATIVE_LABEL, variables={"n": value})
    response = await run(shop, _label(spelling), variables={"n": value})
    assert set(result_rows(response)) == set(result_rows(native))
    if want is not None:
        assert set(result_rows(response)) == {(want,)}


@MODULE_LOOP
@pytest.mark.parametrize("spelling", CONCATENATIONS)
@pytest.mark.parametrize("kind", FOLDED)
async def test_each_kind_is_one_literal(shop: SlayerQueryEngine, kind: str, spelling: str) -> None:
    variables = {"n": FOLDED[kind][0]}
    [(folded,)] = set(result_rows(await shop.execute(NATIVE_LABEL, variables=variables)))
    tree = await _statement_tree(shop, _label(spelling), variables=variables)
    assert folded in _strings(tree), tree.sql()


@MODULE_LOOP
@pytest.mark.parametrize("spelling", CONCATENATIONS)
async def test_a_list_gets_the_native_refusal(shop: SlayerQueryEngine, spelling: str) -> None:
    variables = {"n": ["a", "b"]}
    with pytest.raises(ValueError) as native:  # noqa: PT011 — the statement's refusal is compared with it
        await shop.execute(NATIVE_LABEL, variables=variables)
    refused = await _error(shop, _label(spelling), variables=variables)
    assert type(refused) is type(native.value)
    assert "'n'" in str(refused)


# --------------------------------------------------------------------------- #
# A hostile value in a concatenation
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_hostile_value_in_a_concatenation(shop: SlayerQueryEngine, backend: str) -> None:
    assert_rows(await run(shop, HOSTILE, variables={"s": "aid' OR '1'='1"}), [(0,)], backend=backend)
    assert_rows(await run(shop, HOSTILE, variables={"s": "aid"}), [(5,)], backend=backend)


# --------------------------------------------------------------------------- #
# A placeholder as a date unit
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_placeholder_as_a_date_unit(shop: SlayerQueryEngine, backend: str) -> None:
    literal = await run(shop, UNIT.format(unit="'day'"))
    bound = await run(shop, UNIT.format(unit="{u}"), variables={"u": "day"})
    assert_rows(bound, result_rows(literal), backend=backend)
    assert_rows(bound, [(8,)], backend=backend)


@MODULE_LOOP
async def test_an_unknown_unit_gets_the_literals_refusal(shop: SlayerQueryEngine) -> None:
    literal = await _error(shop, UNIT.format(unit="'fortnights'"))
    assert "fortnights" in str(literal)
    refused = await _error(shop, UNIT.format(unit="{u}"), variables={"u": "fortnights"})
    assert type(refused) is type(literal)
    assert "fortnights" in str(refused)


# --------------------------------------------------------------------------- #
# An IN list holding placeholders
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_an_in_list_holding_placeholders(shop: SlayerQueryEngine) -> None:
    variables = {"b": 2, "c": 5}
    tree = await _statement_tree(shop, IN_LIST, variables=variables)
    assert tree == await _native_tree(shop, NATIVE_IN_LIST, variables=variables), tree.sql()
    [listed] = tree.find_all(exp.In)
    assert [item.name for item in listed.expressions] == ["1", "2", "5"]


# --------------------------------------------------------------------------- #
# No setting changes a reading
# --------------------------------------------------------------------------- #
def _native_names_warnings(response: SlayerResponse) -> list[str]:
    texts = [_warning_text(w) for w in deprecations(response.warnings)]
    return [text for text in texts if "native_names" in text]


@MODULE_LOOP
async def test_the_deprecated_setting_changes_no_reading(shop: SlayerQueryEngine, backend: str) -> None:
    plain = await run(shop, QUOTED + OWN)
    flagged = await run(shop, QUOTED + FLAGGED)
    assert_rows(plain, [(0,)], backend=backend)
    assert_rows(flagged, [(0,)], backend=backend)
    [text] = _native_names_warnings(flagged)
    assert "{s}" in text.replace("'{s}'", "")


@MODULE_LOOP
async def test_the_settings_fix_unquotes_a_repeated_placeholder(shop: SlayerQueryEngine) -> None:
    flagged = await run(shop, "SELECT COUNT(*) AS n FROM orders WHERE status = '{s}{s}'" + FLAGGED)
    [text] = _native_names_warnings(flagged)
    assert "{s} || {s} for '{s}{s}'" in text


@MODULE_LOOP
@pytest.mark.parametrize("reading", READINGS)
async def test_no_setting_changes_a_reading(shop: SlayerQueryEngine, backend: str, reading: str) -> None:
    plain = await run(shop, READINGS[reading] + OWN)
    flagged = await run(shop, READINGS[reading] + FLAGGED)
    assert_rows(flagged, result_rows(plain), backend=backend)
    tree = await _statement_tree(shop, READINGS[reading] + FLAGGED, variables={})
    assert tree == await _statement_tree(shop, READINGS[reading] + OWN, variables={}), tree.sql()


# --------------------------------------------------------------------------- #
# Through MCP
# --------------------------------------------------------------------------- #
@pytest.fixture(scope="module")
def shop_base(tmp_path_factory: pytest.TempPathFactory) -> Path:
    base = tmp_path_factory.mktemp("concatenation_mcp")

    async def build() -> None:
        async with shop_engine(base):
            pass

    asyncio.run(build())
    return base


async def test_a_concatenation_through_mcp(shop_base: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    engine = SlayerQueryEngine(storage=open_store(shop_base))
    try:
        native = await engine.execute(NATIVE_LABEL, variables={"n": True})
    finally:
        engine.close()
    answer = await door_run("mcp", shop_base, _label("operator"), monkeypatch=monkeypatch, variables={"n": True})
    assert answer.rows == native.data
    unit = await door_run("mcp", shop_base, UNIT.format(unit="{u}"), monkeypatch=monkeypatch, variables={"u": "day"})
    assert unit.rows == [{"n": 8}]
