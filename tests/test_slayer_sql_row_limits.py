"""A written row limit converts as written, zero included.

Spec: lang/query-results › A written row limit converts as written; lang/printer › A printed query converts back to an
equivalent query (A zero offset).
"""

from __future__ import annotations

from typing import Any

import pytest

from slayer.engine.query_engine import SlayerQueryEngine
from tests._slayer_sql_fixtures import MODULE_LOOP, converted, scott_fixtures
from tests._slayer_sql_roundtrip import round_trip_problem, to_slayer_sql

backend, scott = scott_fixtures()

STATEMENT = "SELECT ename FROM scott_model.emp ORDER BY ename"
#: Written row limit → the converted query's ``limit`` and ``offset`` (absent when ``None``).
WRITTEN = {"offset_0": (" LIMIT 2 OFFSET 0", 2, 0), "limit_0": (" LIMIT 0", 0, None), "neither": ("", None, None)}


@MODULE_LOOP
@pytest.mark.parametrize("written", list(WRITTEN))
async def test_offset_0_and_limit_0(scott: SlayerQueryEngine, written: str) -> None:
    suffix, limit, offset = WRITTEN[written]
    (query,) = await converted(scott, STATEMENT + suffix)
    assert (query.get("limit"), query.get("offset")) == (limit, offset), query


QUERIES: dict[str, dict[str, Any]] = {
    "limit_2_offset_0": {"population": "emp", "dimensions": ["emp.ename"],
                         "order": [{"field": "emp.ename", "direction": "asc"}], "limit": 2, "offset": 0},
    "limit_0": {"population": "emp", "dimensions": ["emp.ename"], "limit": 0},
}


@MODULE_LOOP
@pytest.mark.parametrize("name", list(QUERIES))
async def test_a_zero_offset_round_trips(scott: SlayerQueryEngine, name: str) -> None:
    query = QUERIES[name]
    (back,) = await converted(scott, to_slayer_sql(query))
    assert (back.get("limit"), back.get("offset")) == (query.get("limit"), query.get("offset")), back
    assert await round_trip_problem(scott, query) is None
