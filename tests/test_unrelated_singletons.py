"""Spec: queries/unrelated-datasets › a singleton is read row-level across a product hop."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

import pytest

from slayer.core.errors import PartitionKeyError, PositionTypingError, UnrelatedDatasetError
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._slayer_sql_fixtures import MODULE_LOOP, assert_rows, scott_fixtures

backend, scott = scott_fixtures()

#: The average salary over all fourteen employees.
AVG_SAL = 2073.2142857142856
DEPT_SUM = {10: 8750, 20: 10875, 30: 9400}
SINGLETON = {"name": "s", "population": "emp", "metrics": [{"metric": "emp.avg_sal", "alias": "v"}]}
EMPTY_SINGLETON = {**SINGLETON, "filters": ["emp.avg_sal > 10000"]}
BY_DEPT = {"population": "emp", "dimensions": ["emp.deptno"], "order": [{"field": "emp.deptno"}]}
RATIO = {"metric": "emp.sum_sal / s.v", "alias": "ratio"}
NOT_WARNED = {"unrelated_dataset", "broadcast", "associated"}


def _rounded(response: Any, *keys: str) -> list[tuple[Any, ...]]:
    return [tuple(round(float(r[k]), 2) if isinstance(r[k], (int, float, Decimal)) and not isinstance(r[k], bool)
                  else r[k] for k in keys) for r in response.data]


def _warned(response: SlayerResponse) -> set[str]:
    return {str(getattr(w, "kind", "")) for w in response.warnings or []} & NOT_WARNED


# --------------------------------------------------------------------------- #
# Scenarios
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_singleton_in_a_raw_row_query(scott: SlayerQueryEngine) -> None:
    response = await scott.execute([SINGLETON, {
        "population": "emp", "distinct_dimension_values": False, "filters": ["emp.deptno = 10"],
        "dimensions": ["emp.ename", {"field": "emp.sal - s.v", "alias": "diff"}],
        "order": [{"field": "emp.ename"}]}])
    assert _rounded(response, "emp.ename", "diff") == [("CLARK", 376.79), ("KING", 2926.79), ("MILLER", -773.21)]


@MODULE_LOOP
async def test_a_singleton_in_a_filter(scott: SlayerQueryEngine, backend: str) -> None:
    response = await scott.execute([SINGLETON, {
        "population": "emp", "dimensions": ["emp.deptno"], "metrics": [{"metric": "emp.emp_count", "alias": "n"}],
        "filters": ["emp.sal > s.v"], "order": [{"field": "emp.deptno"}]}])
    assert_rows(response, [(10, 2), (20, 3), (30, 1)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("emptied", [{"filters": ["emp.avg_sal > 10000"]}, {"limit": 0}], ids=["filter", "limit"])
async def test_an_empty_singleton_reads_null(scott: SlayerQueryEngine, emptied: dict[str, Any]) -> None:
    response = await scott.execute([{**SINGLETON, **emptied}, {
        "population": "emp", "distinct_dimension_values": False, "filters": ["emp.deptno = 10"],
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
        "population": "emp", "filters": ["emp.deptno = 10"],
        "dimensions": [{"field": "emp.sal > s.v", "alias": "above"}],
        "metrics": [{"metric": "emp.emp_count", "alias": "n"}], "order": [{"field": "above"}]}])
    assert sorted((bool(r["above"]), r["n"]) for r in response.data) == [(False, 1), (True, 2)]


@MODULE_LOOP
async def test_a_singleton_in_an_order_key(scott: SlayerQueryEngine) -> None:
    response = await scott.execute([SINGLETON, {
        "population": "emp", "distinct_dimension_values": False, "filters": ["emp.deptno = 10"],
        "dimensions": ["emp.ename"], "order": [{"field": "abs(emp.sal - s.v)"}]}])
    assert [r["emp.ename"] for r in response.data] == ["CLARK", "MILLER", "KING"]


@MODULE_LOOP
async def test_a_singleton_in_an_aggregation_input(scott: SlayerQueryEngine) -> None:
    response = await scott.execute([SINGLETON, {
        "population": "emp", "filters": ["emp.deptno = 10"],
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
        "population": "emp", "distinct_dimension_values": False, "filters": ["emp.deptno = 10"],
        "dimensions": ["emp.ename"], "order": [{"field": "length(emp.dept.dname) + emp.sal"}]})
    assert [r["emp.ename"] for r in response.data] == ["MILLER", "CLARK", "KING"]


# --------------------------------------------------------------------------- #
# Every grain determines a singleton's column
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_singleton_combined_with_an_aggregate_in_a_measure(scott: SlayerQueryEngine) -> None:
    response = await scott.execute([SINGLETON, {**BY_DEPT, "metrics": [RATIO]}])
    assert _rounded(response, "emp.deptno", "ratio") == [(10, 4.22), (20, 5.25), (30, 4.53)]
    assert not _warned(response)


@MODULE_LOOP
async def test_a_singleton_alone_as_a_measure(scott: SlayerQueryEngine) -> None:
    response = await scott.execute([SINGLETON, {**BY_DEPT, "metrics": [
        {"metric": "s.v", "alias": "t"}, {"metric": "emp.emp_count", "alias": "n"}]}])
    assert _rounded(response, "emp.deptno", "t", "n") == [(10, 2073.21, 3), (20, 2073.21, 5), (30, 2073.21, 6)]
    assert not _warned(response)


@MODULE_LOOP
async def test_a_singleton_in_an_order_key_at_the_query_grain(scott: SlayerQueryEngine) -> None:
    response = await scott.execute([SINGLETON, {
        "population": "emp", "dimensions": ["emp.deptno"], "metrics": ["emp.sum_sal"],
        "order": [{"field": "emp.sum_sal / s.v", "direction": "desc"}]}])
    assert [r["emp.deptno"] for r in response.data] == [20, 30, 10]


@MODULE_LOOP
async def test_a_measure_filter_over_a_singleton_leaves_a_coarser_sibling_unchanged(scott: SlayerQueryEngine) -> None:
    response = await scott.execute([SINGLETON, {
        "population": "emp", "dimensions": ["emp.deptno", "emp.job"],
        "metrics": ["emp.sum_sal", {"metric": "sum(emp.sal, partition_by=emp.deptno)", "alias": "dept_total"}],
        "filters": ["emp.sum_sal > s.v"], "order": [{"field": "emp.deptno"}, {"field": "emp.job"}]}])
    assert [(r["emp.deptno"], r["emp.job"]) for r in response.data] == [
        (10, "MANAGER"), (10, "PRESIDENT"), (20, "ANALYST"), (20, "MANAGER"), (30, "MANAGER"), (30, "SALESMAN")]
    assert {(r["emp.deptno"], float(r["dept_total"])) for r in response.data} == {
        (d, float(t)) for d, t in DEPT_SUM.items()}


@MODULE_LOOP
async def test_measure_filter_and_order_agree_on_a_singleton_expression(scott: SlayerQueryEngine) -> None:
    measured = await scott.execute([SINGLETON, {**BY_DEPT, "metrics": [RATIO]}])
    ratio = {r["emp.deptno"]: float(r["ratio"]) for r in measured.data}
    filtered = await scott.execute([SINGLETON, {**BY_DEPT, "metrics": ["emp.emp_count"],
                                                "filters": ["emp.sum_sal / s.v > 4.5"]}])
    ordered = await scott.execute([SINGLETON, {
        "population": "emp", "dimensions": ["emp.deptno"], "metrics": ["emp.emp_count"],
        "order": [{"field": "emp.sum_sal / s.v", "direction": "desc"}]}])
    assert [r["emp.deptno"] for r in filtered.data] == sorted(d for d, v in ratio.items() if v > 4.5) == [20, 30]
    assert [r["emp.deptno"] for r in ordered.data] == sorted(ratio, key=ratio.__getitem__, reverse=True)


@MODULE_LOOP
async def test_a_singleton_as_a_partition_key(scott: SlayerQueryEngine) -> None:
    response = await scott.execute([SINGLETON, {**BY_DEPT, "metrics": [
        {"metric": "rank(emp.sum_sal, partition_by=s.v, direction='desc')", "alias": "r"}]}])
    assert [(r["emp.deptno"], r["r"]) for r in response.data] == [(10, 3), (20, 1), (30, 2)]


@MODULE_LOOP
async def test_a_grouped_stages_column_is_no_partition_key(scott: SlayerQueryEngine) -> None:
    grouped = {"name": "g", "population": "salgrade", "dimensions": ["salgrade.grade"],
               "metrics": [{"metric": "salgrade.grade_count", "alias": "v"}]}
    with pytest.raises(PartitionKeyError) as raised:
        await scott.execute([grouped, {**BY_DEPT, "metrics": [
            {"metric": "rank(emp.sum_sal, partition_by=g.v, direction='desc')", "alias": "r"}]}])
    assert "g.v" in str(raised.value)


@MODULE_LOOP
async def test_an_empty_singleton_at_the_query_grain_reads_null_in_every_cell(scott: SlayerQueryEngine) -> None:
    response = await scott.execute([EMPTY_SINGLETON, {**BY_DEPT, "metrics": [RATIO]}])
    assert [(r["emp.deptno"], r["ratio"]) for r in response.data] == [(10, None), (20, None), (30, None)]


@MODULE_LOOP
async def test_no_dimensions_over_an_empty_population_still_returns_one_row(scott: SlayerQueryEngine) -> None:
    response = await scott.execute([SINGLETON, {
        "population": "emp", "filters": ["emp.deptno = 99"],
        "metrics": [{"metric": "s.v", "alias": "t"}, {"metric": "emp.emp_count", "alias": "n"}]}])
    assert _rounded(response, "t", "n") == [(2073.21, 0)]


@MODULE_LOOP
async def test_a_singleton_through_a_keyed_relationship_is_no_constant(scott: SlayerQueryEngine) -> None:
    """Only the product hop reads a singleton once per cell; a keyed one matches some groups and not others."""
    keyed = {"name": "s", "population": "emp", "metrics": [
        {"metric": "emp.avg_sal", "alias": "v"}, {"metric": "min(emp.deptno)", "alias": "d"}]}
    with pytest.raises(PositionTypingError) as raised:
        await scott.execute([keyed, {**BY_DEPT, "metrics": [RATIO], "extensions": [{"dataset": "emp", "relationships": [
            {"to": "s", "from_columns": ["deptno"], "to_columns": ["d"], "cardinality": "many_to_one"}]}]}])
    assert "s.v" in str(raised.value)


@MODULE_LOOP
async def test_a_singleton_measure_supplies_no_rows(scott: SlayerQueryEngine) -> None:
    response = await scott.execute([SINGLETON, {
        "dimensions": ["emp.deptno"], "metrics": [{"metric": "s.v", "alias": "t"}], "order": [{"field": "emp.deptno"}]}])
    assert _rounded(response, "emp.deptno", "t") == [(10, 2073.21), (20, 2073.21), (30, 2073.21)]
