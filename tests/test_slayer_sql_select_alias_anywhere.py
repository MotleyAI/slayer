"""Spec: lang/relations › A select alias is read anywhere in its SELECT."""

from __future__ import annotations

from typing import Any

import pytest

from slayer.core.errors import SlayerError
from slayer.engine.query_engine import SlayerQueryEngine
from tests._capture_fixtures import assert_reads_as, capture_fixture, refused_unread
from tests._list_fix_fixtures import list_fixture
from tests._slayer_sql_fixtures import COLUMN_ERROR, MODULE_LOOP, refused, result_rows, run, scott_fixtures

backend, scott = scott_fixtures()
shop = capture_fixture()
lists = list_fixture()


# --------------------------------------------------------------------------- #
# Another select item
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("items", ["sum(sal) AS total, total / 2 AS half", "total / 2 AS half, sum(sal) AS total"],
                         ids=["written before", "written after"])
async def test_an_alias_in_another_select_item(scott: SlayerQueryEngine, items: str) -> None:
    response = await run(scott, f"SELECT {items} FROM scott_model.emp")
    assert [{key: float(value) for key, value in row.items()} for row in response.data] == [
        {"total": 29025.0, "half": 14512.5}]


@MODULE_LOOP
async def test_an_alias_in_a_transform(shop: SlayerQueryEngine) -> None:
    await assert_reads_as(
        shop, "SELECT date_trunc('month', orders.created_at), sum(orders.amount) AS total, cumsum(total) AS running "
              "FROM orders GROUP BY 1",
        {"population": "orders", "time_dimensions": [{"field": "orders.created_at", "granularity": "month"}],
         "metrics": [{"metric": "sum(orders.amount)", "alias": "total"}, {"metric": "cumsum(total)", "alias": "running"}]})


@MODULE_LOOP
async def test_an_alias_in_a_dimension(shop: SlayerQueryEngine) -> None:
    await assert_reads_as(
        shop, "SELECT upper(orders.status) AS us, us || '-x' AS usx FROM orders",
        {"population": "orders", "distinct_dimension_values": False,
         "dimensions": [{"field": "upper(orders.status)", "alias": "us"}, {"field": "us || '-x'", "alias": "usx"}]})


@MODULE_LOOP
async def test_an_item_never_reads_its_own_alias(shop: SlayerQueryEngine) -> None:
    refusal = await refused(shop, "SELECT total + 1 AS total FROM orders", COLUMN_ERROR)
    assert refusal.name == "total"


# --------------------------------------------------------------------------- #
# Every clause
# --------------------------------------------------------------------------- #
GROUPED = "SELECT upper(status) AS us, COUNT(*) AS n{window} FROM orders GROUP BY 1{tail} ORDER BY 1"
#: Clause → a statement reading ``{k}`` there: the alias ``us``, or the expression it names.
CLAUSES = {
    "where": "SELECT upper(status) AS us, id FROM orders WHERE {k} = 'PAID' ORDER BY 2",
    "group by": "SELECT upper(status) AS us, COUNT(*) AS n FROM orders GROUP BY {k} ORDER BY 1",
    "having": GROUPED.format(window="", tail=" HAVING {k} <> 'VOID'"),
    "qualify": GROUPED.format(window="", tail=" QUALIFY {k} <> 'VOID'"),
    "order by": "SELECT upper(status) AS us, COUNT(*) AS n FROM orders GROUP BY 1 ORDER BY {k} DESC",
    "a window's partition by": GROUPED.format(window=", SUM(COUNT(*)) OVER (PARTITION BY {k}) AS t", tail=""),
    "a window's partition by excluding": GROUPED.format(
        window=", SUM(COUNT(*)) OVER (PARTITION BY EXCLUDING {k}) AS t", tail=""),
    "a window's order by": GROUPED.format(window=", SUM(COUNT(*)) OVER (ORDER BY {k}) AS t", tail=""),
}


async def _same_rows(engine: SlayerQueryEngine, template: str, *, alias: str, expression: str) -> list[tuple[Any, ...]]:
    """``template``'s rows reading the alias: those it returns reading the expression."""
    want = result_rows(await run(engine, template.format(k=expression)))
    assert want
    assert result_rows(await run(engine, template.format(k=alias))) == want
    return want


@MODULE_LOOP
@pytest.mark.parametrize("clause", CLAUSES)
async def test_an_alias_reads_its_item_in_every_clause(shop: SlayerQueryEngine, clause: str) -> None:
    await _same_rows(shop, CLAUSES[clause], alias="us", expression="upper(status)")


@MODULE_LOOP
async def test_an_alias_in_a_windows_partition(lists: SlayerQueryEngine) -> None:
    rows = await _same_rows(
        lists, "SELECT length(name) AS size, COUNT(*) AS n, SUM(COUNT(*)) OVER (PARTITION BY EXCLUDING {k}) AS t "
               "FROM customers GROUP BY 1 ORDER BY 1", alias="size", expression="length(name)")
    assert rows == [(2, 1, 5), (3, 4, 5)]


# --------------------------------------------------------------------------- #
# A cycle
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_aliases_in_a_cycle_are_refused_as_the_json_querys_are(scott: SlayerQueryEngine) -> None:
    with pytest.raises(SlayerError) as native:
        await scott.execute({"population": "emp", "metrics": [{"metric": "b + 1", "alias": "a"},
                                                             {"metric": "a * 2", "alias": "b"}]})
    refusal = await refused_unread(scott, "SELECT b + 1 AS a, a * 2 AS b FROM scott_model.emp", type(native.value))
    assert set(refusal.chain) == {"a", "b"}
