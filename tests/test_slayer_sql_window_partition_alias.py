"""Spec: lang/relations › A select alias is read anywhere in its SELECT, in a window's partition."""

from __future__ import annotations

from pathlib import Path

import pytest

from slayer.engine.query_engine import SlayerQueryEngine
from tests._slayer_sql_doors import DOORS, door_run
from tests._slayer_sql_fixtures import COLUMN_ERROR, MODULE_LOOP, refused, run
from tests._statement_shop_fixtures import door_store_fixture, shop_fixtures

backend, shop = shop_fixtures()
scott_base = door_store_fixture()
GROUPED = "SELECT {expr} AS {alias}, SUM(COUNT(*)) OVER (PARTITION BY {key}) AS t FROM customers GROUP BY 1 ORDER BY 1"
AFTER = "SELECT SUM(COUNT(*)) OVER (PARTITION BY {key}) AS t, tier AS size FROM customers GROUP BY 2 ORDER BY 2"
ROW_LEVEL = "SELECT name, tier AS size, COUNT(*) OVER (PARTITION BY {key}) AS t FROM customers ORDER BY 1"
#: Statement reading the alias → the same statement with the alias's expression in its place.
ALIASED = {
    "an excluded key": (GROUPED.format(expr="tier", alias="size", key="EXCLUDING size"),
                        GROUPED.format(expr="tier", alias="size", key="EXCLUDING tier")),
    "a plain partition key": (GROUPED.format(expr="tier", alias="size", key="size"),
                              GROUPED.format(expr="tier", alias="size", key="tier")),
    "an alias defined after the window": (AFTER.format(key="size"), AFTER.format(key="tier")),
    "an excluded alias defined after the window": (AFTER.format(key="EXCLUDING size"),
                                                   AFTER.format(key="EXCLUDING tier")),
    "a quoted alias": (GROUPED.format(expr="tier", alias='"Size"', key='"Size"'),
                       GROUPED.format(expr="tier", alias='"Size"', key="tier")),
    "an excluded quoted alias": (GROUPED.format(expr="tier", alias='"Size"', key='EXCLUDING "Size"'),
                                 GROUPED.format(expr="tier", alias='"Size"', key="EXCLUDING tier")),
    "an aliased call": (GROUPED.format(expr="UPPER(tier)", alias="size", key="size"),
                        GROUPED.format(expr="UPPER(tier)", alias="size", key="UPPER(tier)")),
    "a row-level window": (ROW_LEVEL.format(key="size"), ROW_LEVEL.format(key="tier")),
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
    text, repeated = ALIASED[case]
    want = (await run(shop, repeated)).data
    assert want
    if case in REPEATED:
        written, rows = REPEATED[case]
        assert repeated == written
        assert want == rows
    assert (await run(shop, text)).data == want


@MODULE_LOOP
@pytest.mark.parametrize("case", REPEATED)
async def test_the_expression_repeated(shop: SlayerQueryEngine, case: str) -> None:
    text, rows = REPEATED[case]
    assert (await run(shop, text)).data == rows


#: A windowed ``HAVING`` restages the statement: the excluded key is matched to the grouping key either way.
HAVING = ("SELECT length(name) AS size, SUM(COUNT(*)) OVER (PARTITION BY EXCLUDING {key}) AS t FROM customers "
          "GROUP BY {group} HAVING SUM(COUNT(*)) OVER (PARTITION BY EXCLUDING {key}) > 0 ORDER BY 1")


@MODULE_LOOP
@pytest.mark.parametrize(("key", "group"), [("size", "size"), ("size", "1"), ("length(name)", "size"),
                                            ("length(name)", "1")])
async def test_an_excluded_alias_beside_a_windowed_having(shop: SlayerQueryEngine, key: str, group: str) -> None:
    response = await run(shop, HAVING.format(key=key, group=group))
    assert response.data == [{"size": 2, "t": 3}, {"size": 3, "t": 3}]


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
    text = "SELECT job AS size, SUM(COUNT(*)) OVER (PARTITION BY EXCLUDING {key}) AS t FROM scott_model.emp GROUP BY 1"
    want = (await door_run(door, scott_base, text.format(key="job"), monkeypatch=monkeypatch)).rows
    assert want
    got = (await door_run(door, scott_base, text.format(key="size"), monkeypatch=monkeypatch)).rows
    assert sorted(got, key=repr) == sorted(want, key=repr)
