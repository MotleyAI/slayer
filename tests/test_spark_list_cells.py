"""Spark-family list results: an outer list column is sent as ``TO_JSON`` text and read back typed by its element type
(the Thrift server's own text of a list quotes no date and escapes no quote)."""

from __future__ import annotations

import math
import re
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

import pytest
import sqlglot
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.core.query import SlayerQuery
from slayer.sql.dialects import dialect_for_ds_type
from tests._array_agg_fixtures import body, orders_dataset
from tests._engine_helpers import _engine_generate

FAMILY = ("spark", "databricks")


async def _sql(dialect: str, query: dict[str, Any]) -> str:
    return await _engine_generate(query=SlayerQuery.model_validate(query), dataset=orders_dataset(), dialect=dialect)


def _outer(sql: str, *, dialect: str) -> exp.Select:
    tree = sqlglot.parse_one(sql, dialect=dialect)
    assert isinstance(tree, exp.Select), sql
    return tree


@pytest.mark.parametrize("dialect", FAMILY)
async def test_an_outer_list_column_is_sent_as_json(dialect: str) -> None:
    sql = await _sql(dialect, body("ARRAY_AGG(orders.status)"))
    by_name = {p.alias_or_name: p for p in _outer(sql, dialect=dialect).expressions}
    assert re.match(r"TO_JSON\(", by_name["v0"].this.sql(dialect=dialect), re.IGNORECASE), sql
    assert "timestampNTZFormat" in sql, sql
    assert "SSSSSS" in sql, sql  # microseconds kept
    assert "TO_JSON" not in by_name["r"].sql(dialect=dialect).upper(), sql


async def test_another_dialect_sends_its_lists_as_they_are() -> None:
    sql = await _sql("duckdb", body("ARRAY_AGG(orders.status)"))
    assert "TO_JSON" not in sql.upper(), sql


async def test_databricks_renders_the_spark_list_projection() -> None:
    query = body("ARRAY_AGG(orders.status ORDER BY orders.placed DESC)")
    assert await _sql("databricks", query) == await _sql("spark", query)


@pytest.mark.parametrize(("element", "text", "expected"), [
    (DataType.DATE, '["2025-01-01",null]', [date(2025, 1, 1), None]),
    (DataType.DECIMAL, "[1.50,null,3,12345678901234567890.123456789]",
     [Decimal("1.50"), None, Decimal("3"), Decimal("12345678901234567890.123456789")]),
    (DataType.DATETIME, '["2025-01-02T10:00:00.500000",null]', [datetime(2025, 1, 2, 10, 0, 0, 500000), None]),
    (DataType.DATETIME_TZ, '["2025-01-02T10:00:00.000000+05:30"]',
     [datetime(2025, 1, 2, 10, tzinfo=timezone(timedelta(hours=5, minutes=30)))]),
    (DataType.FLOAT, '[1.5,null,"NaN"]', [1.5, None, float("nan")]),
    (DataType.STRING, '["a\\"b",null,"x, y"]', ['a"b', None, "x, y"]),
    (DataType.INTEGER, "[1,null]", [1, None]),
    (DataType.BOOLEAN, "[true,null]", [True, None]),
    (None, "[[1,2],null]", [[1, 2], None]),
])
@pytest.mark.parametrize("dialect", FAMILY)
def test_a_json_list_cell_reads_as_its_element_type(
    dialect: str, element: DataType | None, text: str, expected: list[Any],
) -> None:
    [row] = dialect_for_ds_type(dialect).list_cells([{"v": text, "n": 1}], columns={"v": element})
    assert row["n"] == 1
    got = row["v"]
    assert len(got) == len(expected)
    for g, e in zip(got, expected):
        if isinstance(e, float) and math.isnan(e):
            assert isinstance(g, float), got
            assert math.isnan(g), got
        else:
            assert g == e, (got, expected)
            assert type(g) is type(e), (got, expected)
    if element is DataType.DECIMAL:
        assert str(got[0]) == "1.50"  # the digits as written


@pytest.mark.parametrize("dialect", FAMILY)
def test_a_null_list_cell_stays_null(dialect: str) -> None:
    rows = dialect_for_ds_type(dialect).list_cells([{"v": None}], columns={"v": DataType.DATE})
    assert rows == [{"v": None}]
