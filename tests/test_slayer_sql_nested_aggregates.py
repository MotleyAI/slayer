"""Spec: lang/measures › An aggregate over aggregates reads as the native nested aggregation; lang/conformance › an
ordinary aggregate over a measure in every position."""

from __future__ import annotations

from typing import Any

import pytest

from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._slayer_sql_fixtures import (
    BASE_ERROR, MODULE_LOOP, OSSIE, OSSIE_L2_ERROR, assert_rows, refused, result_rows, run, scott_fixtures,
)

backend, scott = scott_fixtures()
PAYROLL = [(10, 8750), (20, 10875), (30, 9400)]


def _rounded(response: SlayerResponse) -> list[tuple[Any, ...]]:
    return [tuple(round(float(v), 2) if isinstance(v, (int, float)) or hasattr(v, "as_tuple") else v for v in row)
            for row in result_rows(response)]


def _warnings(response: SlayerResponse) -> list[dict[str, Any]]:
    """Each warning without its place and fix, which a statement words in its own terms."""
    return [w.model_dump(exclude={"location", "hint"}) for w in response.warnings]


@MODULE_LOOP
async def test_without_per_each_inner_keeps_its_native_grain(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, "SELECT deptno, AVG(SUM(sal)) AS a FROM scott_model.emp GROUP BY deptno "
                                "ORDER BY deptno")
    native = await scott.execute({"population": "emp", "dimensions": ["emp.deptno"],
                                  "metrics": [{"metric": "avg(sum(emp.sal))", "alias": "a"}],
                                  "order": [{"field": "emp.deptno", "direction": "asc"}]})
    assert_rows(response, result_rows(native), backend=backend)
    assert_rows(response, PAYROLL, backend=backend)
    assert _warnings(response) == _warnings(native)


@MODULE_LOOP
@pytest.mark.parametrize("text", [
    "SELECT AVG(AGG(sum_sal) PER (deptno)) AS a FROM scott_model.emp",
    "SELECT AVG(sum_sal PER (deptno)) AS a FROM scott_model.emp",
], ids=["over agg", "over a bare measure"])
async def test_over_agg_and_over_a_bare_measure(scott: SlayerQueryEngine, backend: str, text: str) -> None:
    assert_rows(await run(scott, text), [(9675,)], backend=backend)


@MODULE_LOOP
async def test_in_having_and_order_by(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, "SELECT deptno FROM scott_model.emp GROUP BY deptno "
                                "HAVING MAX(SUM(sal) PER (job)) > 5000 ORDER BY MAX(SUM(sal) PER (job)) DESC")
    assert_rows(response, [(20,), (30,)], backend=backend)


@MODULE_LOOP
async def test_without_per_in_having(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, "SELECT deptno FROM scott_model.emp GROUP BY deptno HAVING AVG(SUM(sal)) > 9000 "
                                "ORDER BY deptno")
    assert_rows(response, [(20,), (30,)], backend=backend)


@MODULE_LOOP
async def test_in_a_windows_arguments(scott: SlayerQueryEngine) -> None:
    response = await run(scott, "SELECT deptno, SUM(AVG(SUM(sal) PER (job))) OVER () AS t FROM scott_model.emp "
                                "GROUP BY deptno ORDER BY deptno")
    assert _rounded(response) == [(10, 9675.0), (20, 9675.0), (30, 9675.0)]


@MODULE_LOOP
async def test_in_qualify(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, "SELECT deptno FROM scott_model.emp GROUP BY deptno "
                                "QUALIFY RANK() OVER (ORDER BY AVG(SUM(sal) PER (job)) DESC) = 1")
    assert_rows(response, [(20,)], backend=backend)


@MODULE_LOOP
async def test_a_metric_defined_over_an_aggregate_of_aggregates(scott: SlayerQueryEngine) -> None:
    response = await run(scott, "WITH v AS (SELECT deptno, METRIC(AVG(SUM(sal) PER (job))) AS avg_job_pay "
                                "FROM scott_model.emp) SELECT deptno, AGG(avg_job_pay) AS a FROM v GROUP BY deptno "
                                "ORDER BY deptno")
    assert _rounded(response) == [(10, 2916.67), (20, 3625.0), (30, 3133.33)]


@MODULE_LOOP
async def test_over_a_measure_carried_through_a_cte(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, "WITH s AS (SELECT deptno, job, sum_sal AS payroll FROM scott_model.emp "
                                "WHERE job <> 'PRESIDENT') SELECT MAX(AGG(payroll) PER (deptno)) AS m FROM s")
    assert_rows(response, [(10875,)], backend=backend)


@MODULE_LOOP
async def test_an_ordinary_aggregate_over_a_cte_carried_measure(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, "WITH s AS (SELECT deptno, sum_sal AS payroll FROM scott_model.emp) "
                                "SELECT MAX(payroll PER (deptno)) AS m FROM s")
    assert_rows(response, [(10875,)], backend=backend)


@MODULE_LOOP
async def test_read_per_grouping_set(scott: SlayerQueryEngine, backend: str) -> None:
    """Each set's rows are the native query's at that set's grain."""
    response = await run(scott, "SELECT deptno, AVG(SUM(sal)) AS a FROM scott_model.emp GROUP BY ROLLUP (deptno) "
                                "ORDER BY deptno NULLS LAST")
    by_dept = await scott.execute({"population": "emp", "dimensions": ["emp.deptno"],
                                   "metrics": [{"metric": "avg(sum(emp.sal))", "alias": "a"}],
                                   "order": [{"field": "emp.deptno", "direction": "asc"}]})
    total = await scott.execute({"population": "emp", "metrics": [{"metric": "avg(sum(emp.sal))", "alias": "a"}]})
    assert_rows(response, [*result_rows(by_dept), (None, *result_rows(total)[0])], backend=backend)


@MODULE_LOOP
async def test_in_group_by_it_is_refused_as_any_aggregate_is(scott: SlayerQueryEngine) -> None:
    refusal = await refused(scott, "SELECT 1 AS x FROM scott_model.emp GROUP BY AVG(SUM(sal))", BASE_ERROR)
    assert "GROUP BY" in (getattr(refusal, "clause", None) or str(refusal)).upper()


@MODULE_LOOP
@pytest.mark.parametrize("text", [
    "SELECT deptno, AVG(SUM(sal)) AS a FROM scott_model.emp GROUP BY deptno",
    "SELECT AVG(AGG(sum_sal)) AS a FROM scott_model.emp GROUP BY deptno",
    "SELECT SUM(COUNT(*)) AS n FROM scott_model.emp GROUP BY deptno",
    "SELECT deptno FROM scott_model.emp GROUP BY deptno HAVING AVG(SUM(sal)) > 9000",
], ids=["over an aggregate", "over agg", "over count", "in having"])
async def test_refused_under_ossie_as_an_extension(scott: SlayerQueryEngine, text: str) -> None:
    refusal = await refused(scott, text, OSSIE_L2_ERROR, conformance=OSSIE)
    assert any(word in refusal.construct.upper() for word in ("AVG", "SUM")), refusal.construct
