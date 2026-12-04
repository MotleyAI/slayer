"""Spec: queries/multi-stage › a raw-row stage carries its population's measures, through nested stages and joins."""

from __future__ import annotations

from typing import Any

import pytest

from slayer.core.errors import NameCollisionError, SlayerError
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2501_fixtures import join, joined, self_join
from tests._slayer_sql_fixtures import MODULE_LOOP, assert_rows, scott_fixtures, seal_database

backend, scott = scott_fixtures()

#: Clerks and salesmen, top five by salary: MILLER (10); ALLEN, TURNER, WARD, MARTIN (30).
LIMITED = {"name": "s", "population": "emp", "dimensions": ["emp.deptno"], "distinct_dimension_values": False,
           "filter": ["emp.job IN ('CLERK', 'SALESMAN')"], "order": [{"field": "emp.sal", "direction": "desc"}],
           "limit": 5}
MAX_DNAME = [{"dataset": "emp", "metrics": [{"name": "max_dname", "expression": "max(dept.dname)"}]}]


def _by_deptno(stage: str, *metrics: str, **rest: Any) -> dict[str, Any]:
    return {"population": stage, "dimensions": [f"{stage}.deptno"], "metrics": list(metrics),
            "order": [{"field": f"{stage}.deptno", "direction": "asc"}], **rest}


@MODULE_LOOP
async def test_a_limited_stage_restricts_its_measures_to_the_rows_it_returns(scott: SlayerQueryEngine,
                                                                            backend: str) -> None:
    response = await scott.execute([LIMITED, _by_deptno("s", "s.sum_sal", "s.emp_count")])
    assert_rows(response, [(10, 1300, 1), (30, 5600, 4)], backend=backend)


@MODULE_LOOP
async def test_a_carried_metric_reads_its_field_past_an_output_named_like_it(scott: SlayerQueryEngine,
                                                                             backend: str) -> None:
    stage = {"name": "s", "population": "emp", "distinct_dimension_values": False,
             "dimensions": ["emp.empno", {"field": "emp.sal * 0", "alias": "sal"}]}
    response = await scott.execute([stage, {"population": "s", "metrics": ["s.sum_sal", "sum(s.sal)"]}])
    assert_rows(response, [(29025, 0)], backend=backend)


@MODULE_LOOP
async def test_a_carried_metric_that_reads_another_dataset(scott: SlayerQueryEngine, backend: str) -> None:
    response = await scott.execute([{**LIMITED, "extensions": MAX_DNAME}, _by_deptno("s", "s.max_dname")])
    assert_rows(response, [(10, "ACCOUNTING"), (30, "SALES")], backend=backend)


@MODULE_LOOP
async def test_a_measure_through_a_joined_stage_counts_its_rows_once(scott: SlayerQueryEngine, backend: str) -> None:
    """The four salesmen's manager BLAKE: once by the metric, four times by the plain sum."""
    stage = {"name": "s", "population": self_join("inner"), "distinct_dimension_values": False,
             "dimensions": ["e.ename", {"field": "m.sal", "alias": "m_sal"}], "filter": ["e.job = 'SALESMAN'"]}
    response = await scott.execute([stage, {"population": "s", "metrics": ["s.m.sum_sal", "sum(s.m_sal)"]}])
    assert_rows(response, [(2850, 11400)], backend=backend)


@MODULE_LOOP
async def test_a_reading_querys_filter_restricts_a_carried_metric(scott: SlayerQueryEngine, backend: str) -> None:
    response = await scott.execute([LIMITED, {"population": "s", "metrics": ["s.sum_sal", "s.emp_count"],
                                              "filter": ["s.deptno = 30"]}])
    assert_rows(response, [(5600, 4)], backend=backend)


@MODULE_LOOP
async def test_a_carried_metric_through_two_raw_row_stages(scott: SlayerQueryEngine, backend: str) -> None:
    inner = {"name": "s2", "population": "s", "dimensions": ["s.deptno"], "distinct_dimension_values": False,
             "filter": ["s.deptno = 30"], "limit": 3}
    response = await scott.execute([LIMITED, inner, {"population": "s2", "metrics": ["s2.emp_count"]}])
    assert_rows(response, [(3,)], backend=backend)


@MODULE_LOOP
async def test_a_carried_metric_read_through_a_joined_population(scott: SlayerQueryEngine, backend: str) -> None:
    population = joined("s", "x", join("inner", "dept", "d", on="x.deptno = d.deptno"))
    response = await scott.execute([LIMITED, {"population": population, "dimensions": ["d.dname"],
                                              "metrics": ["x.sum_sal", "d.dept_count"],
                                              "order": [{"field": "d.dname", "direction": "asc"}]}])
    assert_rows(response, [("ACCOUNTING", 1300, 1), ("SALES", 5600, 1)], backend=backend)


@MODULE_LOOP
async def test_a_joined_stage_read_through_a_further_stage(scott: SlayerQueryEngine, backend: str) -> None:
    first = {"name": "s", "population": self_join("left"), "distinct_dimension_values": False,
             "dimensions": ["e.ename", "e.deptno"], "filter": ["e.deptno = 30"]}
    second = {"name": "s2", "population": "s", "distinct_dimension_values": False, "dimensions": ["s.ename"],
              "order": [{"field": "s.ename", "direction": "asc"}], "limit": 3}
    response = await scott.execute([first, second, {"population": "s2", "metrics": ["s2.e.emp_count",
                                                                                     "s2.m.emp_count"]}])
    # ALLEN, BLAKE, JAMES; their managers BLAKE, KING, BLAKE.
    assert_rows(response, [(3, 2)], backend=backend)


@MODULE_LOOP
async def test_a_name_both_a_column_and_a_carried_metric_is_refused(scott: SlayerQueryEngine) -> None:
    stage = {"name": "s", "population": "emp", "distinct_dimension_values": False,
             "dimensions": [{"field": "emp.sal", "alias": "sum_sal"}]}
    with pytest.MonkeyPatch.context() as patch:
        seal_database(patch)
        with pytest.raises(SlayerError) as raised:
            await scott.execute([stage, {"population": "s", "metrics": ["s.sum_sal"]}])
    assert isinstance(raised.value, NameCollisionError), repr(raised.value)
    assert "sum_sal" in str(raised.value)


@MODULE_LOOP
async def test_a_filtered_stage_reads_an_aggregate_over_an_edge_it_inherits(scott: SlayerQueryEngine,
                                                                          backend: str) -> None:
    """The edge to dept walked back from dept is the stage's, not emp's edge of the same name."""
    stage = {"name": "s", "population": "emp", "dimensions": ["emp.deptno"], "distinct_dimension_values": False}
    response = await scott.execute([stage, _by_deptno("s", "count_distinct(s.dept.dname)", filter=["s.deptno > 10"])])
    assert_rows(response, [(20, 1), (30, 1)], backend=backend)


@MODULE_LOOP
async def test_only_a_carried_metric_counts_a_restricted_stages_associates(scott: SlayerQueryEngine,
                                                                          backend: str) -> None:
    """LIMITED reaches departments 10 and 30; a hand-written aggregate of dept is read as from a stored root."""
    dept_count = [{"dataset": "emp", "metrics": [{"name": "dept_count", "expression": "count(dept.deptno)"}]}]
    response = await scott.execute([{**LIMITED, "extensions": dept_count}, {"population": "s", "metrics": [
        "s.dept_count", {"metric": "count(dept.deptno)", "alias": "every_dept"}]}])
    assert_rows(response, [(2, 4)], backend=backend)
    assert not [w for w in response.warnings if w.kind == "semi_join_pushed"]
