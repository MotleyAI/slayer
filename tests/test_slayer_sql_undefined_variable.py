"""Spec: lang/statements › An undefined variable names the variables setting."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from slayer.core.errors import VariableError
from slayer.core.models import SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from tests._slayer_sql_doors import DOORS, door_refusal
from tests._slayer_sql_fixtures import MODULE_LOOP, run, seal_database
from tests._statement_shop_fixtures import SHOP, door_store_fixture, shop_fixtures

#: Gold revenue: orders 1 and 3.
TIER_REVENUE = {"name": "tier_revenue", "data_source": SHOP, "source_queries": [{
    "population": "orders", "dimensions": ["customers.tier"],
    "metrics": [{"metric": "sum(orders.amount)", "alias": "revenue"}], "filters": ["customers.tier = '{tier}'"]}]}
NATIVE = {"population": "customers", "dimensions": ["customers.name"], "filters": ["customers.tier = {t}"]}
NATIVE_SAVED = {"population": "tier_revenue", "dimensions": ["tier_revenue.revenue"]}

STATEMENT = "SELECT name FROM customers WHERE tier = {t}"
SAVED = "SELECT * FROM tier_revenue"
SETTING = "WITH (variables = ({} = "
MODES: dict[str, dict[str, Any]] = {"run": {}, "dry run": {"dry_run": True}, "explain": {"explain": True}}
#: Statement → the part reading ``{t}``, as written.
PLACES = {
    "where": (STATEMENT, "tier = {t}"),
    "an aliased relation": ("SELECT name FROM customers c WHERE c.tier = {t}", "c.tier = {t}"),
    "one of two conditions": ("SELECT name FROM customers WHERE tier = {t} AND id > 1", "tier = {t}"),
    "an IN list": ("SELECT name FROM customers WHERE tier IN ({t})", "tier IN ({t})"),
    "having": ("SELECT tier, COUNT(*) AS n FROM customers GROUP BY tier HAVING COUNT(*) > {t}", "COUNT(*) > {t}"),
    "a join condition": ("SELECT c.name FROM customers c JOIN orders o ON o.customer_id = c.id AND o.amount > {t}",
                         "o.amount > {t}"),
    "the select list": ("SELECT {t} AS v FROM customers", "{t}"),
}


backend, shop = shop_fixtures(datasets=[SlayerDataset.model_validate(TIER_REVENUE)], related=True)
scott_base = door_store_fixture()


async def _undefined(engine: SlayerQueryEngine, text: str, **kwargs: Any) -> str:
    """The text of ``text``'s undefined-variable refusal, raised before any database is read."""
    with pytest.MonkeyPatch.context() as patch:
        seal_database(patch)
        with pytest.raises(VariableError) as raised:
            await run(engine, text, **kwargs)
    return str(raised.value)


# --------------------------------------------------------------------------- #
# A statement's placeholder
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("mode", MODES)
async def test_a_placeholder_with_no_value(shop: SlayerQueryEngine, mode: str) -> None:
    text = await _undefined(shop, STATEMENT, **MODES[mode])
    assert "tier = {t}" in text
    assert SETTING.format("t") in text
    assert "filter" not in text.lower()
    assert "customers.tier" not in text


@MODULE_LOOP
@pytest.mark.parametrize("place", PLACES)
async def test_a_placeholder_is_named_where_it_is_written(shop: SlayerQueryEngine, place: str) -> None:
    statement, written = PLACES[place]
    text = await _undefined(shop, statement)
    assert written in text
    assert SETTING.format("t") in text
    assert "filter" not in text.lower()
    assert "customers." not in text


@MODULE_LOOP
async def test_a_statements_other_variables_do_not_supply_it(shop: SlayerQueryEngine) -> None:
    text = await _undefined(shop, f"{STATEMENT} WITH (variables = (u = 'gold'))")
    assert SETTING.format("t") in text
    assert "filter" not in text.lower()


# --------------------------------------------------------------------------- #
# A query-backed dataset's required variable
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("mode", MODES)
async def test_a_saved_querys_required_variable(shop: SlayerQueryEngine, mode: str) -> None:
    text = await _undefined(shop, SAVED, **MODES[mode])
    assert SETTING.format("tier") in text
    assert "filter" not in text.lower()
    assert "customers.tier" not in text


# --------------------------------------------------------------------------- #
# The value given
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_placeholders_value_given(shop: SlayerQueryEngine) -> None:
    response = await run(shop, f"{STATEMENT} ORDER BY name WITH (variables = (t = 'gold'))")
    assert response.data == [{"name": "Ann"}, {"name": "Cy"}]


@MODULE_LOOP
async def test_a_saved_querys_value_given(shop: SlayerQueryEngine) -> None:
    [row] = (await run(shop, f"{SAVED} WITH (variables = (tier = 'gold'))")).data
    assert row["revenue"] == 15.0
    assert "gold" in row.values()


@MODULE_LOOP
@pytest.mark.parametrize("mode", ["dry run", "explain"])
async def test_the_value_given_under_dry_run_and_explain(shop: SlayerQueryEngine, mode: str) -> None:
    response = await run(shop, f"{STATEMENT} WITH (variables = (t = 'gold'))", **MODES[mode])
    assert "gold" in (response.sql or "")


# --------------------------------------------------------------------------- #
# A native query
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_native_querys_error_is_unchanged(shop: SlayerQueryEngine) -> None:
    with pytest.raises(VariableError) as raised:
        await shop.execute(NATIVE)
    text = str(raised.value)
    assert "'t'" in text
    assert "filter: 'customers.tier = {t}'" in text
    assert "WITH (variables" not in text


@MODULE_LOOP
async def test_a_native_read_of_the_saved_query_is_unchanged(shop: SlayerQueryEngine) -> None:
    with pytest.raises(VariableError) as raised:
        await shop.execute(NATIVE_SAVED)
    text = str(raised.value)
    assert "'tier'" in text
    assert "filter: \"customers.tier = '{tier}'\"" in text
    assert "WITH (variables" not in text


# --------------------------------------------------------------------------- #
# Every door
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("dry_run", [False, True], ids=["run", "dry run"])
@pytest.mark.parametrize("door", DOORS)
async def test_an_undefined_variable_on_every_door(scott_base: Path, monkeypatch: pytest.MonkeyPatch, door: str,
                                                   dry_run: bool) -> None:
    refusal = await door_refusal(door, scott_base, "SELECT ename FROM scott_model.emp WHERE job = {t}",
                                 monkeypatch=monkeypatch, dry_run=dry_run)
    assert "job = {t}" in refusal.text
    assert SETTING.format("t") in refusal.text
    assert "filter" not in refusal.text.lower()
    assert "emp.job" not in refusal.text
