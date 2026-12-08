"""Spec: queries/unrelated-datasets › a singleton is read row-level across a product hop."""

from __future__ import annotations

from typing import Any

import pytest

from slayer.core.errors import UnrelatedDatasetError
from slayer.engine.query_engine import SlayerQueryEngine
from tests._slayer_sql_fixtures import MODULE_LOOP, assert_rows, scott_fixtures

backend, scott = scott_fixtures()

#: The average salary over all fourteen employees.
AVG_SAL = 2073.2142857142856
SINGLETON = {"name": "s", "population": "emp", "metrics": [{"metric": "emp.avg_sal", "alias": "v"}]}


def _rounded(response: Any, *keys: str) -> list[tuple[Any, ...]]:
    return [tuple(round(float(r[k]), 2) if isinstance(r[k], (int, float)) and not isinstance(r[k], bool) else r[k]
                  for k in keys) for r in response.data]


# --------------------------------------------------------------------------- #
# Scenarios
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_singleton_in_a_raw_row_query(scott: SlayerQueryEngine) -> None:
    response = await scott.execute([SINGLETON, {
        "population": "emp", "distinct_dimension_values": False, "filter": ["emp.deptno = 10"],
        "dimensions": ["emp.ename", {"field": "emp.sal - s.v", "alias": "diff"}],
        "order": [{"field": "emp.ename"}]}])
    assert _rounded(response, "emp.ename", "diff") == [("CLARK", 376.79), ("KING", 2926.79), ("MILLER", -773.21)]


@MODULE_LOOP
async def test_a_singleton_in_a_filter(scott: SlayerQueryEngine, backend: str) -> None:
    response = await scott.execute([SINGLETON, {
        "population": "emp", "dimensions": ["emp.deptno"], "metrics": [{"metric": "emp.emp_count", "alias": "n"}],
        "filter": ["emp.sal > s.v"], "order": [{"field": "emp.deptno"}]}])
    assert_rows(response, [(10, 2), (20, 3), (30, 1)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("emptied", [{"filter": ["emp.avg_sal > 10000"]}, {"limit": 0}], ids=["filter", "limit"])
async def test_an_empty_singleton_reads_null(scott: SlayerQueryEngine, emptied: dict[str, Any]) -> None:
    response = await scott.execute([{**SINGLETON, **emptied}, {
        "population": "emp", "distinct_dimension_values": False, "filter": ["emp.deptno = 10"],
        "dimensions": ["emp.ename", "s.v"], "order": [{"field": "emp.ename"}]}])
    assert [(r["emp.ename"], r["s.v"]) for r in response.data] == [("CLARK", None), ("KING", None), ("MILLER", None)]


@MODULE_LOOP
@pytest.mark.parametrize("stage", [
    {"name": "g", "population": "salgrade", "dimensions": ["salgrade.grade"],
     "metrics": [{"metric": "salgrade.grade_count", "alias": "v"}]},
    {"name": "g", "population": "emp", "time_dimensions": [{"field": "emp.hiredate", "granularity": "year"}],
     "metrics": [{"metric": "emp.emp_count", "alias": "v"}]},
], ids=["dimension", "time dimension"])
async def test_a_grouped_stage_is_no_singleton(scott: SlayerQueryEngine, stage: dict[str, Any]) -> None:
    with pytest.raises(UnrelatedDatasetError) as raised:
        await scott.execute([stage, {"population": "emp", "distinct_dimension_values": False,
                                     "dimensions": ["emp.ename", "g.v"]}])
    assert "g.v" in str(raised.value)


# --------------------------------------------------------------------------- #
# Every row-level position
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_singleton_as_a_dimension_beside_a_population_group(scott: SlayerQueryEngine) -> None:
    response = await scott.execute([SINGLETON, {
        "population": "emp", "dimensions": ["emp.deptno", "s.v"], "metrics": [{"metric": "emp.emp_count", "alias": "n"}],
        "order": [{"field": "emp.deptno"}]}])
    assert _rounded(response, "emp.deptno", "s.v", "n") == [(10, 2073.21, 3), (20, 2073.21, 5), (30, 2073.21, 6)]


@MODULE_LOOP
async def test_a_singleton_in_a_grouped_computed_dimension(scott: SlayerQueryEngine) -> None:
    response = await scott.execute([SINGLETON, {
        "population": "emp", "filter": ["emp.deptno = 10"],
        "dimensions": [{"field": "emp.sal > s.v", "alias": "above"}],
        "metrics": [{"metric": "emp.emp_count", "alias": "n"}], "order": [{"field": "above"}]}])
    assert sorted((bool(r["above"]), r["n"]) for r in response.data) == [(False, 1), (True, 2)]


@MODULE_LOOP
async def test_a_singleton_in_an_order_key(scott: SlayerQueryEngine) -> None:
    response = await scott.execute([SINGLETON, {
        "population": "emp", "distinct_dimension_values": False, "filter": ["emp.deptno = 10"],
        "dimensions": ["emp.ename"], "order": [{"field": "abs(emp.sal - s.v)"}]}])
    assert [r["emp.ename"] for r in response.data] == ["CLARK", "MILLER", "KING"]


@MODULE_LOOP
async def test_a_singleton_in_an_aggregation_input(scott: SlayerQueryEngine) -> None:
    response = await scott.execute([SINGLETON, {
        "population": "emp", "filter": ["emp.deptno = 10"],
        "metrics": [{"metric": "sum(emp.sal - s.v)", "alias": "excess"}]}])
    assert _rounded(response, "excess") == [(round(8750 - 3 * AVG_SAL, 2),)]


@MODULE_LOOP
async def test_a_singleton_never_multiplies_or_removes_population_rows(scott: SlayerQueryEngine) -> None:
    response = await scott.execute([SINGLETON, {
        "population": "emp", "distinct_dimension_values": False, "dimensions": ["emp.empno", "s.v"]}])
    assert len(response.data) == 14
    assert {round(float(r["s.v"]), 2) for r in response.data} == {2073.21}


@MODULE_LOOP
async def test_a_raw_row_order_expression_joins_what_it_reads(scott: SlayerQueryEngine) -> None:
    """The order key's own relationship joins, as a singleton's does."""
    response = await scott.execute({
        "population": "emp", "distinct_dimension_values": False, "filter": ["emp.deptno = 10"],
        "dimensions": ["emp.ename"], "order": [{"field": "length(emp.dept.dname) + emp.sal"}]})
    assert [r["emp.ename"] for r in response.data] == ["MILLER", "CLARK", "KING"]
