"""The round-trip comparison of ``lang/printer``: equal up to ``AND``/``OR`` shape and order, and nothing else."""

from __future__ import annotations

from typing import Any

import pytest

from slayer.engine.query_engine import SlayerQueryEngine
from tests._slayer_sql_fixtures import MODULE_LOOP, scott_fixtures
from tests._slayer_sql_roundtrip import normalised, sql_difference

backend, scott = scott_fixtures()

BASE: dict[str, Any] = {"population": "emp", "dimensions": ["emp.deptno"],
                        "metrics": [{"metric": "sum(emp.sal)", "alias": "s"}]}
FILTER_SHAPES = ["emp.job = 'CLERK' and emp.sal > 1000", ["emp.job = 'CLERK'", "emp.sal > 1000"],
                 ["emp.sal > 1000", "emp.job = 'CLERK'"]]
STAGE = {"population": "emp", "dimensions": ["emp.deptno"], "metrics": [{"metric": "sum(emp.sal)", "alias": "s"}]}


def _staged(name: str) -> list[dict[str, Any]]:
    return [{"name": name, **STAGE}, {"population": name, "metrics": [{"metric": f"max({name}.s)", "alias": "m"}]}]


@pytest.mark.parametrize(("left", "right"), [
    ("SELECT 1 FROM t WHERE a = 1 AND (b = 2 AND c = 3)", "SELECT 1 FROM t WHERE c = 3 AND b = 2 AND a = 1"),
    ("SELECT 1 FROM t WHERE (a = 1 OR b = 2) AND c = 3", "SELECT 1 FROM t WHERE c = 3 AND (b = 2 OR a = 1)"),
], ids=["and chain", "or inside and"])
def test_normalisation_flattens_and_sorts(left: str, right: str) -> None:
    assert normalised(left, dialect="duckdb") == normalised(right, dialect="duckdb")


@pytest.mark.parametrize(("left", "right"), [
    ("SELECT 1 FROM t WHERE (a = 1 OR b = 2) AND c = 3", "SELECT 1 FROM t WHERE a = 1 OR (b = 2 AND c = 3)"),
    ("SELECT a + (b + c) FROM t", "SELECT (a + b) + c FROM t"),
], ids=["grouping kept", "arithmetic untouched"])
def test_normalisation_keeps_meaning(left: str, right: str) -> None:
    assert normalised(left, dialect="duckdb") != normalised(right, dialect="duckdb")


@MODULE_LOOP
@pytest.mark.parametrize("other", range(1, len(FILTER_SHAPES)))
async def test_filter_shapes_compare_equal(scott: SlayerQueryEngine, other: int) -> None:
    original = {**BASE, "filter": FILTER_SHAPES[0]}
    assert await sql_difference(scott, original, {**BASE, "filter": FILTER_SHAPES[other]}) is None


@MODULE_LOOP
async def test_an_added_alias_compares_equal(scott: SlayerQueryEngine) -> None:
    """Projected columns' names are set aside (lang/printer › A printed query converts back to an equivalent query)."""
    assert await sql_difference(scott, {**BASE, "dimensions": ["emp.deptno"]},
                                {**BASE, "dimensions": [{"field": "emp.deptno", "alias": "d"}]}) is None


@MODULE_LOOP
@pytest.mark.parametrize(("original", "converted"), [
    ({**BASE, "order": [{"field": "s", "direction": "desc", "nulls": "first"}]},
     {**BASE, "order": [{"field": "s", "direction": "desc", "nulls": "last"}]}),
    (_staged("a"), _staged("b")),
], ids=["a different nulls placement", "a different stage name"])
async def test_other_differences_compare_unequal(scott: SlayerQueryEngine, original: Any, converted: Any) -> None:
    assert await sql_difference(scott, original, converted) is not None
