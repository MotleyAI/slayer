"""Spec: lang/extensions › PER aggregates in two steps, WITH FILL fills a PER key, PARTITION BY EXCLUDING partitions by
the enclosing grain less its keys."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._slayer_sql_fixtures import (
    BASE_ERROR, COLUMN_ERROR, MODULE_LOOP, SUBQUERY_ERROR, SYNTAX_ERROR, Backend, assert_rows, error, refused,
    result_rows, run, scott_engine, scott_fixtures,
)

backend, scott = scott_fixtures()
FILL = "SELECT AVG(COALESCE(AGG(emp_count), 0) PER (deptno WITH FILL FROM ({fill}))) AS a FROM scott_model.emp"
DEPTS = "SELECT deptno FROM scott_model.dept"


def _rounded(response: SlayerResponse) -> list[tuple[Any, ...]]:
    return [tuple(round(float(v), 2) if isinstance(v, (int, float)) or hasattr(v, "as_tuple") else v for v in row)
            for row in result_rows(response)]


# --------------------------------------------------------------------------- #
# PER aggregates in two steps
# --------------------------------------------------------------------------- #
#: Statement → its rows, rounded to two places.
PER_CASES = {
    "one level": ("SELECT deptno, AVG(SUM(sal) PER (job)) AS a FROM scott_model.emp GROUP BY deptno ORDER BY deptno",
                  [(10, 2916.67), (20, 3625.0), (30, 3133.33)]),
    "without group by": ("SELECT MAX(SUM(sal) PER (job)) AS m FROM scott_model.emp", [(8275.0,)]),
    "nested per": ("SELECT AVG(MAX(SUM(sal) PER (job)) PER (deptno)) AS a FROM scott_model.emp", [(5533.33,)]),
    "an expression over measures": ("SELECT AVG(AGG(sum_sal) - AGG(emp_count) PER (deptno)) AS a FROM scott_model.emp",
                                    [(9670.33,)]),
    "per grouping set": ("SELECT deptno, AVG(SUM(sal) PER (job)) AS a FROM scott_model.emp GROUP BY ROLLUP (deptno) "
                         "ORDER BY deptno NULLS LAST", [(10, 2916.67), (20, 3625.0), (30, 3133.33), (None, 5805.0)]),
    "a key already grouped": ("SELECT deptno, SUM(SUM(sal) PER (deptno)) AS s FROM scott_model.emp GROUP BY deptno "
                              "ORDER BY deptno", [(10, 8750.0), (20, 10875.0), (30, 9400.0)]),
    "a qualified key": ("SELECT e.deptno, AVG(SUM(e.sal) PER (e.job)) AS a FROM scott_model.emp e GROUP BY e.deptno "
                        "ORDER BY e.deptno", [(10, 2916.67), (20, 3625.0), (30, 3133.33)]),
    # An explicit partition_by keeps its grain: the department payrolls, not the job payrolls (5805).
    "an explicit grain is kept": ("SELECT AVG(SUM(sal, partition_by=[deptno]) PER (job)) AS a FROM scott_model.emp",
                                  [(9675.0,)]),
    # Job payrolls in job order: 6000, 4150, 8275, 5000, 5600; the largest step is 4125.
    "a window over the per's cells": (
        "SELECT MAX(SUM(sal) - LAG(SUM(sal)) OVER (ORDER BY job) PER (job)) AS m FROM scott_model.emp", [(4125.0,)]),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(PER_CASES))
async def test_per(scott: SlayerQueryEngine, name: str) -> None:
    text, rows = PER_CASES[name]
    assert _rounded(await run(scott, text)) == rows


def _not_syntax(refusal: Exception) -> Exception:
    """A form the grammar reads is refused by its meaning, not as text that is no statement."""
    assert not isinstance(refusal, error(SYNTAX_ERROR)), refusal
    return refusal


@MODULE_LOOP
async def test_per_over_no_aggregate_is_refused(scott: SlayerQueryEngine) -> None:
    refusal = _not_syntax(await refused(scott, "SELECT AVG(sal PER (job)) FROM scott_model.emp", BASE_ERROR))
    assert "PER" in str(refusal).upper()


@MODULE_LOOP
async def test_per_outside_an_aggregate_call_is_refused(scott: SlayerQueryEngine) -> None:
    refusal = await refused(scott, "SELECT deptno, AGG(sum_sal) PER (job) FROM scott_model.emp GROUP BY deptno",
                            BASE_ERROR)
    assert "PER" in str(refusal).upper()


@MODULE_LOOP
async def test_an_unknown_per_key_is_an_unknown_column(scott: SlayerQueryEngine) -> None:
    refusal = await refused(scott, "SELECT AVG(SUM(sal) PER (nosuch)) AS a FROM scott_model.emp", COLUMN_ERROR)
    assert refusal.name == "nosuch"


# --------------------------------------------------------------------------- #
# WITH FILL fills a PER key
# --------------------------------------------------------------------------- #
#: Fill query → the average department headcount it gives; department 40 counts as 0 only when filled.
FILLS = {
    "from a subquery": (DEPTS, 3.5),
    "duplicates and a null": (f"{DEPTS} UNION ALL {DEPTS} UNION ALL SELECT NULL", 3.5),
    "no rows fill nothing": (f"{DEPTS} WHERE deptno > 100", 4.67),
    "only nulls": ("SELECT CAST(NULL AS INTEGER) AS deptno", 4.67),
    "after its order and limit": (f"{DEPTS} ORDER BY deptno DESC LIMIT 1", 3.5),
    "its limit keeps only present keys": (f"{DEPTS} ORDER BY deptno LIMIT 1", 4.67),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(FILLS))
async def test_with_fill_from_a_query(scott: SlayerQueryEngine, name: str) -> None:
    fill, value = FILLS[name]
    assert _rounded(await run(scott, FILL.format(fill=fill))) == [(value,)]


@MODULE_LOOP
async def test_without_fill(scott: SlayerQueryEngine) -> None:
    response = await run(scott, "SELECT AVG(COALESCE(AGG(emp_count), 0) PER (deptno)) AS a FROM scott_model.emp")
    assert _rounded(response) == [(4.67,)]


@MODULE_LOOP
async def test_with_fill_from_a_fields_own_values(scott: SlayerQueryEngine) -> None:
    response = await run(scott, "SELECT AVG(COALESCE(AGG(emp_count), 0) PER (dept.deptno WITH FILL)) AS a "
                                "FROM scott_model.emp")
    assert _rounded(response) == [(3.5,)]


@MODULE_LOOP
async def test_with_fill_from_a_field(scott: SlayerQueryEngine) -> None:
    response = await run(scott, "SELECT AVG(COALESCE(AGG(emp_count), 0) PER (deptno WITH FILL FROM dept.deptno)) AS a "
                                "FROM scott_model.emp")
    assert _rounded(response) == [(3.5,)]


@MODULE_LOOP
async def test_a_fill_adds_no_statement_row(scott: SlayerQueryEngine) -> None:
    """Each job averages its headcount over all four departments."""
    response = await run(scott, "SELECT job, AVG(COALESCE(AGG(emp_count), 0) PER (deptno WITH FILL FROM "
                                f"({DEPTS}))) AS a FROM scott_model.emp GROUP BY job ORDER BY job")
    assert _rounded(response) == [("ANALYST", 0.5), ("CLERK", 1.0), ("MANAGER", 0.75), ("PRESIDENT", 0.25),
                                  ("SALESMAN", 1.0)]


async def test_a_spine_bucket_fills_from_the_spine(backend: Backend, tmp_path: Path) -> None:
    """Hires in 1980, 1981, 1982 and 1987: eight years in the spine's bounds, fourteen hires."""
    async with scott_engine(backend, tmp_path) as engine:
        emp = await engine.storage.get_dataset("emp")
        assert emp is not None
        await engine.storage.save_dataset(emp.model_copy(update={"default_time_dimension": "hiredate"}))
        response = await run(engine, "SELECT AVG(COALESCE(AGG(emp_count), 0) PER (date_trunc('year', "
                                     "time_spine.timestamp) WITH FILL)) AS a FROM scott_model.emp "
                                     "WHERE time_spine.timestamp >= DATE '1980-01-01' "
                                     "AND time_spine.timestamp < DATE '1988-01-01'")
    assert _rounded(response) == [(1.75,)]


@MODULE_LOOP
async def test_a_fields_bucket_fills_from_its_own_values(scott: SlayerQueryEngine) -> None:
    """Hires in 1980, 1981, 1982 and 1987 only: no year between them is filled."""
    response = await run(scott, "SELECT AVG(COALESCE(AGG(emp_count), 0) PER (date_trunc('year', hiredate) WITH FILL)) "
                                "AS a FROM scott_model.emp")
    assert _rounded(response) == [(3.5,)]


@MODULE_LOOP
async def test_with_fill_from_an_expressions_own_values(scott: SlayerQueryEngine) -> None:
    response = await run(scott, "SELECT AVG(COALESCE(AGG(emp_count), 0) PER (dept.deptno * 1 WITH FILL)) AS a "
                                "FROM scott_model.emp")
    assert _rounded(response) == [(3.5,)]


@MODULE_LOOP
@pytest.mark.parametrize(("text", "name"), [
    ("SELECT AVG(COALESCE(AGG(emp_count), 0) PER (1 WITH FILL)) AS a FROM scott_model.emp", BASE_ERROR),
    (FILL.format(fill="SELECT deptno, dname FROM scott_model.dept"), SUBQUERY_ERROR),
    ("SELECT AVG(COALESCE(AGG(e.emp_count), 0) PER (e.deptno WITH FILL FROM (SELECT d.deptno FROM scott_model.dept d "
     "WHERE d.deptno > e.sal))) AS a FROM scott_model.emp e", BASE_ERROR),
    ("SELECT AVG(COALESCE(AGG(emp_count), 0) PER (deptno WITH FILL FROM 1)) AS a FROM scott_model.emp", BASE_ERROR),
], ids=["no home", "two columns", "correlated", "from no field"])
async def test_a_refused_fill(scott: SlayerQueryEngine, text: str, name: str) -> None:
    refusal = _not_syntax(await refused(scott, text, name))
    assert "FILL" in str(refusal).upper()


# --------------------------------------------------------------------------- #
# PARTITION BY EXCLUDING
# --------------------------------------------------------------------------- #
EXCLUDING = ("SELECT deptno, job, AGG(sum_sal) AS s, SUM(AGG(sum_sal)) OVER (PARTITION BY EXCLUDING {keys}) AS t "
             "FROM scott_model.emp GROUP BY {group} ORDER BY {group}")
DEPT_TOTAL = {10: 8750, 20: 10875, 30: 9400}


@MODULE_LOOP
async def test_a_department_total_on_each_job_row(scott: SlayerQueryEngine) -> None:
    rows = result_rows(await run(scott, EXCLUDING.format(keys="job", group="deptno, job")))
    assert len(rows) == 9
    assert all(float(t) == DEPT_TOTAL[deptno] for deptno, _job, _s, t in rows)


@MODULE_LOOP
async def test_excluding_applies_to_the_whole_list(scott: SlayerQueryEngine) -> None:
    rows = result_rows(await run(scott, EXCLUDING.format(keys="job, deptno", group="deptno, job")))
    assert {float(t) for *_, t in rows} == {29025.0}


@MODULE_LOOP
async def test_excluding_over_the_groups_having_keeps(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, "SELECT deptno, job, AGG(sum_sal) AS s, SUM(AGG(sum_sal)) OVER (PARTITION BY EXCLUDING "
                                "job) AS t FROM scott_model.emp GROUP BY deptno, job HAVING COUNT(*) > 1 "
                                "ORDER BY deptno, job")
    assert_rows(response, [(20, "ANALYST", 6000, 7900), (20, "CLERK", 1900, 7900), (30, "SALESMAN", 5600, 5600)],
                backend=backend)


KEYED = ("SELECT deptno AS d, job, AGG(sum_sal) AS s, SUM(AGG(sum_sal)) OVER (PARTITION BY EXCLUDING {keys}) AS t "
         "FROM scott_model.emp GROUP BY deptno, job {having} ORDER BY 1, 2")


@MODULE_LOOP
@pytest.mark.parametrize("keys", ["job", "emp.job", "job || ''", "mgr"])
async def test_excluding_reads_its_keys_alike_over_the_groups_having_keeps(scott: SlayerQueryEngine,
                                                                          keys: str) -> None:
    plain = result_rows(await run(scott, KEYED.format(keys=keys, having="")))
    assert result_rows(await run(scott, KEYED.format(keys=keys, having="HAVING COUNT(*) > 0"))) == plain


@MODULE_LOOP
@pytest.mark.parametrize("keys", ["nosuch.job", "nosuch || ''"])
async def test_an_unbound_excluded_key_is_refused_over_the_groups_having_keeps(scott: SlayerQueryEngine,
                                                                              keys: str) -> None:
    await refused(scott, KEYED.format(keys=keys, having="HAVING COUNT(*) > 0"), COLUMN_ERROR)


@MODULE_LOOP
async def test_an_excluded_select_alias_reads_its_item_over_the_groups_having_keeps(scott: SlayerQueryEngine) -> None:
    written = result_rows(await run(scott, KEYED.format(keys="deptno", having="HAVING COUNT(*) > 0")))
    assert written
    assert result_rows(await run(scott, KEYED.format(keys="d", having="HAVING COUNT(*) > 0"))) == written


@MODULE_LOOP
async def test_excluding_leaves_keys_out_of_each_grouping_sets_grain(scott: SlayerQueryEngine) -> None:
    rows = result_rows(await run(scott, "SELECT deptno, job, AGG(sum_sal) AS s, SUM(AGG(sum_sal)) OVER (PARTITION BY "
                                        "EXCLUDING job) AS t FROM scott_model.emp GROUP BY ROLLUP (deptno, job)"))
    assert {(deptno, float(t)) for deptno, _job, _s, t in rows} == {*((d, float(t)) for d, t in DEPT_TOTAL.items()),
                                                                     (None, 29025.0)}


@MODULE_LOOP
async def test_a_key_outside_the_grain_changes_nothing(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, "SELECT deptno, AGG(sum_sal) AS s, SUM(AGG(sum_sal)) OVER (PARTITION BY EXCLUDING job) "
                                "AS t FROM scott_model.emp GROUP BY deptno ORDER BY deptno")
    assert_rows(response, [(d, s, s) for d, s in DEPT_TOTAL.items()], backend=backend)


@MODULE_LOOP
async def test_a_key_outside_the_grain_still_binds(scott: SlayerQueryEngine) -> None:
    refusal = await refused(scott, "SELECT deptno, SUM(AGG(sum_sal)) OVER (PARTITION BY EXCLUDING nosuch) AS t "
                                   "FROM scott_model.emp GROUP BY deptno", COLUMN_ERROR)
    assert refusal.name == "nosuch"


@MODULE_LOOP
async def test_a_row_level_window_refuses_excluding(scott: SlayerQueryEngine) -> None:
    refusal = _not_syntax(await refused(scott, "SELECT ename, SUM(sal) OVER (PARTITION BY EXCLUDING job) AS t "
                                               "FROM scott_model.emp", BASE_ERROR))
    assert "EXCLUDING" in str(refusal).upper()
