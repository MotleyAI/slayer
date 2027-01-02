"""A raw-row stage that shows its population's key reads as before: its carried measures and aliases, a restricted
stage's associates and the rows a join may have repeated (spec: queries/multi-stage › a raw-row stage carries its
population's measures; queries/joined-relations › An aggregation over rows a join may have repeated is warned)."""

from __future__ import annotations

from typing import Any

from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2501_fixtures import self_join
from tests._repeated_rows import SELF_JOIN_ON, assert_one
from tests._slayer_sql_fixtures import MODULE_LOOP, assert_rows, run, scott_fixtures

backend, scott = scott_fixtures()

#: Clerks and salesmen, top five by salary, each by its key ``empno``: MILLER (10); ALLEN, TURNER, WARD, MARTIN (30).
KEYED_LIMITED = {"name": "s", "population": "emp", "dimensions": ["emp.empno", "emp.deptno"],
                 "distinct_dimension_values": False, "filter": ["emp.job IN ('CLERK', 'SALESMAN')"],
                 "order": [{"field": "emp.sal", "direction": "desc"}], "limit": 5}


def _by_deptno(*metrics: str) -> dict[str, Any]:
    return {"population": "s", "dimensions": ["s.deptno"], "metrics": list(metrics),
            "order": [{"field": "s.deptno", "direction": "asc"}]}


@MODULE_LOOP
async def test_a_keyed_limited_stage_carries_its_measures(scott: SlayerQueryEngine, backend: str) -> None:
    response = await scott.execute([KEYED_LIMITED, _by_deptno("s.sum_sal", "s.emp_count")])
    assert_rows(response, [(10, 1300, 1), (30, 5600, 4)], backend=backend)


@MODULE_LOOP
async def test_a_keyed_joined_stage_carries_its_aliases(scott: SlayerQueryEngine, backend: str) -> None:
    """The four salesmen's manager BLAKE: once by the alias's metric, four times by the plain sum."""
    stage = {"name": "s", "population": self_join("inner"), "distinct_dimension_values": False,
             "dimensions": ["e.empno", "e.ename", {"field": "m.sal", "alias": "m_sal"}],
             "filter": ["e.job = 'SALESMAN'"]}
    response = await scott.execute([stage, {"population": "s", "metrics": ["s.m.sum_sal", "sum(s.m_sal)"]}])
    assert_rows(response, [(2850, 11400)], backend=backend)


@MODULE_LOOP
async def test_a_keyed_restricted_stage_counts_only_its_associates(scott: SlayerQueryEngine, backend: str) -> None:
    dept_count = [{"dataset": "emp", "metrics": [{"name": "dept_count", "expression": "count(dept.deptno)"}]}]
    response = await scott.execute([{**KEYED_LIMITED, "extensions": dept_count}, {"population": "s", "metrics": [
        "s.dept_count", {"metric": "count(dept.deptno)", "alias": "every_dept"}]}])
    assert_rows(response, [(2, 4)], backend=backend)


@MODULE_LOOP
async def test_a_keyed_stage_over_a_join_still_warns_of_repeated_rows(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, "WITH j AS (SELECT e.empno AS empno, m.sal AS sal FROM scott_model.emp e "
                                f"JOIN scott_model.emp m ON {SELF_JOIN_ON}) SELECT SUM(sal) AS s FROM j")
    assert_rows(response, [(43650,)], backend=backend)
    assert_one(response.warnings, texts=("SUM(sal)", SELF_JOIN_ON))
