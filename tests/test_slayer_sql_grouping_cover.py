"""A select item covered by the grouping keys is one value per group, under both conformances.

Spec: lang/conformance › A select item covered by the grouping keys is one value per group; lang/printer › A printed
query converts back to an equivalent query (A scalar over a grouping expression). Data: ``tests/_dev2219_fixtures.py``.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

import pytest

from slayer.core.errors import OssieL2RefusalError
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2219_fixtures import DIALECTS, shop
from tests._slayer_sql_fixtures import CONFORMANCES, OSSIE, SLAYER, converted, result_rows, run
from tests._slayer_sql_roundtrip import round_trip_problem, to_slayer_sql

UPPER = "upper(orders.status)"
MONTH = "date_trunc('month', orders.ordered_at)"
SCALAR = f"SELECT {UPPER}, count(*) AS n, coalesce({UPPER}, {UPPER}) AS r FROM orders GROUP BY 1"
DATE_TRUNC = f"SELECT {MONTH} AS m, count(*) AS n, coalesce({MONTH}, {MONTH}) AS r FROM orders GROUP BY 1"
FILLED = "SELECT orders.status, count(orders.*) AS n, upper(orders.status) AS u FROM orders GROUP BY orders.status WITH FILL"
OUTSIDE = f"SELECT {UPPER}, lower(orders.status) AS l, count(*) AS n FROM orders GROUP BY 1"
ROW_KEY = "SELECT count(orders.*) AS n, orders.status AS s FROM orders GROUP BY orders.*"


@pytest.fixture(params=DIALECTS)
async def engine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    async with shop(request.param) as eng:
        yield eng


def _alias(entry: str | dict[str, Any]) -> str | None:
    return entry.get("alias") if isinstance(entry, dict) else None


def _field(entry: str | dict[str, Any]) -> str:
    return entry["field"] if isinstance(entry, dict) else entry


def _metrics(query: dict[str, Any]) -> list[str | None]:
    return [_alias(m) for m in query.get("metrics", [])]


def _keys(query: dict[str, Any]) -> int:
    return len(query.get("dimensions", [])) + len(query.get("time_dimensions", []))


@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_scalar_over_a_grouping_expression(engine: SlayerQueryEngine, conformance: str) -> None:
    response = await run(engine, SCALAR, conformance=conformance)
    assert sorted(result_rows(response)) == [("NEW", 2, "NEW"), ("OK", 5, "OK")]
    (query,) = await converted(engine, SCALAR, conformance=conformance)
    assert [_field(d) for d in query["dimensions"]] == [UPPER], query
    assert _metrics(query) == ["n", "r"], query


async def test_a_covered_field_beside_an_aggregate(engine: SlayerQueryEngine) -> None:
    text = f"SELECT {UPPER}, sum(orders.amount) + length({UPPER}) AS t FROM orders GROUP BY 1"
    want = sorted(result_rows(await run(engine, text, conformance=SLAYER)))
    assert sorted(result_rows(await run(engine, text, conformance=OSSIE))) == want


@pytest.mark.parametrize(("text", "conformance", "metric"), [
    (DATE_TRUNC, SLAYER, "r"), (DATE_TRUNC, OSSIE, "r"), (FILLED, SLAYER, "u"),
], ids=["date_trunc-slayer", "date_trunc-ossie", "filled-slayer"])
async def test_a_date_trunc_key_and_a_filled_key(engine: SlayerQueryEngine, text: str, conformance: str,
                                                  metric: str) -> None:
    rows = sorted(result_rows(await run(engine, text, conformance=conformance)), key=repr)
    if text == DATE_TRUNC:
        assert [n for _, n, _ in rows] == [2, 2, 3], rows
        assert all(r == m for m, _, r in rows), rows
    else:
        assert rows == [("new", 2, "NEW"), ("ok", 5, "OK")]
    (query,) = await converted(engine, text, conformance=conformance)
    assert metric in _metrics(query), query
    assert _keys(query) == 1, query


async def test_a_column_outside_every_key(engine: SlayerQueryEngine) -> None:
    (outside,) = await converted(engine, OUTSIDE)
    assert "l" in [_alias(d) for d in outside["dimensions"]], outside
    (row_key,) = await converted(engine, ROW_KEY)
    assert "s" in [_alias(d) for d in row_key["dimensions"]], row_key
    with pytest.raises(OssieL2RefusalError) as raised:
        await run(engine, OUTSIDE, conformance=OSSIE)
    assert raised.value.construct == "lower(orders.status)"
    assert "GROUP BY" in (raised.value.hint or "")


PRINTED: dict[str, dict[str, Any]] = {
    "upper": {"population": "orders", "dimensions": [UPPER],
              "metrics": ["count(orders.*)", {"metric": f"coalesce({UPPER}, {UPPER})", "alias": "r"}]},
    "month": {"population": "orders", "time_dimensions": [{"field": "orders.ordered_at", "granularity": "month"}],
              "metrics": ["count(orders.*)", {"metric": f"coalesce({MONTH}, {MONTH})", "alias": "r"}]},
}


@pytest.mark.parametrize("name", list(PRINTED))
async def test_a_scalar_over_a_grouping_expression_round_trips(engine: SlayerQueryEngine, name: str) -> None:
    query = PRINTED[name]
    (back,) = await converted(engine, to_slayer_sql(query))
    assert "r" in _metrics(back), back
    assert _keys(back) == 1, back
    assert await round_trip_problem(engine, query) is None
