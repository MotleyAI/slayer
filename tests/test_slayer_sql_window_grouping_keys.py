"""A window ``GROUP BY`` names is a grouping key, whatever else the statement holds.

Spec: lang/query-results › A window GROUP BY names is a grouping key; lang/printer › A printed query converts back to
an equivalent query (A window dimension beside a measure filter). Data: ``tests/_dev2457_fixtures.py``.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

import pytest

from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2457_fixtures import BACKENDS, RN_INLINE, grouped, window_engine
from tests._slayer_sql_fixtures import converted, result_rows
from tests._slayer_sql_harvest import strict_round_trip

SELECT = f"SELECT {RN_INLINE} AS d, sum(orders.amount) AS m FROM orders"
HAVING = "HAVING sum(orders.amount) > 80"
KEYS = {"ordinal": "1", "alias": "d", "expression": RN_INLINE}


@pytest.fixture(params=BACKENDS)
async def engine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    async with window_engine(request.param) as eng:
        yield eng


def _ints(response: Any) -> list[tuple[Any, ...]]:
    return sorted((tuple(None if v is None else int(v) for v in row) for row in result_rows(response)),
                  key=lambda r: tuple((v is None, v or 0) for v in r))


@pytest.mark.parametrize("key", list(KEYS), ids=list(KEYS))
async def test_beside_having(engine: SlayerQueryEngine, key: str) -> None:
    response = await engine.execute_slayer_sql(f"{SELECT} GROUP BY {KEYS[key]} {HAVING}")
    assert _ints(response) == [(1, 120), (3, 90)], response.sql


@pytest.mark.parametrize("clause", ["having", "none", "where"])
async def test_the_same_key_with_and_without_having(engine: SlayerQueryEngine, clause: str) -> None:
    text = {"having": f"{SELECT} GROUP BY 1 {HAVING}", "none": f"{SELECT} GROUP BY 1",
            "where": f"{SELECT} WHERE orders.amount > 0 GROUP BY 1"}[clause]
    (query,) = await converted(engine, text)
    dimensions = {d.get("alias"): d["field"] for d in query["dimensions"]}
    assert list(dimensions) == ["d"], query
    assert dimensions["d"].lower().startswith("row_number() over"), query
    if clause == "having":
        assert query["filters"] == ["sum(orders.amount) > 80"], query


async def test_beside_a_window_over_the_groups(engine: SlayerQueryEngine) -> None:
    text = (f"SELECT {RN_INLINE} AS d, sum(orders.amount) AS m, RANK() OVER (ORDER BY sum(orders.amount) DESC) AS r "
            f"FROM orders GROUP BY 1 {HAVING}")
    assert _ints(await engine.execute_slayer_sql(text)) == [(1, 120, 1), (3, 90, 2)]


async def test_beside_qualify(engine: SlayerQueryEngine) -> None:
    text = f"{SELECT} GROUP BY 1 QUALIFY RANK() OVER (ORDER BY sum(orders.amount) DESC) <= 2"
    assert _ints(await engine.execute_slayer_sql(text)) == [(1, 120), (3, 90)]


async def test_in_a_grouping_set(engine: SlayerQueryEngine) -> None:
    response = await engine.execute_slayer_sql(f"{SELECT} GROUP BY ROLLUP (1)")
    assert _ints(response) == [(1, 120), (2, 70), (3, 90), (None, 280)], response.sql


async def test_in_a_grouping_set_beside_a_window_over_the_groups(engine: SlayerQueryEngine) -> None:
    text = (f"SELECT {RN_INLINE} AS d, sum(orders.amount) AS m, RANK() OVER (ORDER BY sum(orders.amount) DESC) AS r "
            "FROM orders GROUP BY ROLLUP (1)")
    assert _ints(await engine.execute_slayer_sql(text)) == [(1, 120, 2), (2, 70, 4), (3, 90, 3), (None, 280, 1)]


async def test_group_by_all(engine: SlayerQueryEngine) -> None:
    response = await engine.execute_slayer_sql(
        "SELECT orders.region, RANK() OVER (ORDER BY sum(orders.amount) DESC) AS r, sum(orders.amount) AS m "
        "FROM orders GROUP BY ALL")
    assert sorted((g, int(r), int(m)) for g, r, m in result_rows(response)) == [
        ("AS", 2, 70), ("EU", 3, 60), ("US", 1, 150)]


async def test_a_window_dimension_beside_a_measure_filter_round_trips(engine: SlayerQueryEngine) -> None:
    with strict_round_trip(rows=True):
        await engine.execute(grouped("orders", RN_INLINE, "sum(orders.amount)", filters=["sum(orders.amount) > 80"]))
