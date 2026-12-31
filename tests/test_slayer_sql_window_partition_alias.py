"""Spec: lang/statements › A select alias in a window partition names the expression to repeat."""

from __future__ import annotations

from pathlib import Path

import pytest

from slayer.engine.query_engine import SlayerQueryEngine
from tests._slayer_sql_doors import DOORS, door_refusal
from tests._slayer_sql_fixtures import COLUMN_ERROR, MODULE_LOOP, refused, run
from tests._statement_shop_fixtures import door_store_fixture, shop_fixtures

backend, shop = shop_fixtures()
scott_base = door_store_fixture()
GROUPED = "SELECT {expr} AS {alias}, SUM(COUNT(*)) OVER (PARTITION BY {key}) AS t FROM customers GROUP BY 1 ORDER BY 1"
AFTER = "SELECT SUM(COUNT(*)) OVER (PARTITION BY {key}) AS t, tier AS size FROM customers GROUP BY 2 ORDER BY 2"
ROW_LEVEL = "SELECT name, tier AS size, COUNT(*) OVER (PARTITION BY {key}) AS t FROM customers ORDER BY 1"
#: Statement → the alias as the error names it, and the expression its fix names.
ALIASED = {
    "an excluded key": (GROUPED.format(expr="tier", alias="size", key="EXCLUDING size"), "size", "tier"),
    "a plain partition key": (GROUPED.format(expr="tier", alias="size", key="size"), "size", "tier"),
    "an alias defined after the window": (AFTER.format(key="size"), "size", "tier"),
    "an excluded alias defined after the window": (AFTER.format(key="EXCLUDING size"), "size", "tier"),
    "a quoted alias": (GROUPED.format(expr="tier", alias='"Size"', key='"Size"'), "Size", "tier"),
    "an excluded quoted alias": (GROUPED.format(expr="tier", alias='"Size"', key='EXCLUDING "Size"'), "Size", "tier"),
    "an aliased call": (GROUPED.format(expr="UPPER(tier)", alias="size", key="size"), "size", "UPPER(tier)"),
    "a row-level window": (ROW_LEVEL.format(key="size"), "size", "tier"),
}
#: Statement → its rows.
REPEATED = {
    "an excluded key": (GROUPED.format(expr="tier", alias="size", key="EXCLUDING tier"),
                        [{"size": "gold", "t": 3}, {"size": "silver", "t": 3}]),
    "a plain partition key": (GROUPED.format(expr="tier", alias="size", key="tier"),
                              [{"size": "gold", "t": 2}, {"size": "silver", "t": 1}]),
    "an alias defined after the window": (AFTER.format(key="tier"),
                                          [{"t": 2, "size": "gold"}, {"t": 1, "size": "silver"}]),
    "a quoted alias": (GROUPED.format(expr="tier", alias='"Size"', key="tier"),
                       [{"Size": "gold", "t": 2}, {"Size": "silver", "t": 1}]),
    "an aliased call": (GROUPED.format(expr="UPPER(tier)", alias="size", key="UPPER(tier)"),
                        [{"size": "GOLD", "t": 2}, {"size": "SILVER", "t": 1}]),
    "a row-level window": (ROW_LEVEL.format(key="tier"), [
        {"name": "Ann", "size": "gold", "t": 2}, {"name": "Bob", "size": "silver", "t": 1},
        {"name": "Cy", "size": "gold", "t": 2}]),
}
#: An alias named like a column: the partition reads the column ``name``, one customer each.
SHADOWED = ("SELECT tier AS name, name AS x, SUM(COUNT(*)) OVER (PARTITION BY name) AS t FROM customers "
            "GROUP BY 1, 2 ORDER BY 2")


@MODULE_LOOP
@pytest.mark.parametrize("case", ALIASED)
async def test_a_select_alias_in_a_window_partition(shop: SlayerQueryEngine, case: str) -> None:
    text, alias, expression = ALIASED[case]
    refusal = await refused(shop, text, COLUMN_ERROR)
    assert refusal.name.strip('"') == alias
    assert "alias" in str(refusal).lower()
    assert expression in str(refusal.suggestion or "")


@MODULE_LOOP
@pytest.mark.parametrize("case", REPEATED)
async def test_the_expression_repeated(shop: SlayerQueryEngine, case: str) -> None:
    text, rows = REPEATED[case]
    assert (await run(shop, text)).data == rows


@MODULE_LOOP
@pytest.mark.parametrize("key", ["sizee", "EXCLUDING sizee"])
async def test_a_name_that_is_no_alias(shop: SlayerQueryEngine, key: str) -> None:
    refusal = await refused(shop, GROUPED.format(expr="tier", alias="size", key=key), COLUMN_ERROR)
    assert refusal.name == "sizee"
    assert "alias" not in str(refusal).lower()
    assert "tier" not in str(refusal.suggestion or "")


@MODULE_LOOP
async def test_a_name_that_is_a_column_reads_the_column(shop: SlayerQueryEngine) -> None:
    response = await run(shop, SHADOWED)
    assert response.data == [{"name": "gold", "x": "Ann", "t": 1}, {"name": "silver", "x": "Bob", "t": 1},
                             {"name": "gold", "x": "Cy", "t": 1}]


@pytest.mark.parametrize("door", DOORS)
async def test_a_select_alias_in_a_window_partition_on_every_door(scott_base: Path, monkeypatch: pytest.MonkeyPatch,
                                                                  door: str) -> None:
    text = "SELECT job AS size, SUM(COUNT(*)) OVER (PARTITION BY EXCLUDING size) AS t FROM scott_model.emp GROUP BY 1"
    refusal = await door_refusal(door, scott_base, text, monkeypatch=monkeypatch)
    assert "size" in refusal.text
    assert "alias" in refusal.text.lower()
