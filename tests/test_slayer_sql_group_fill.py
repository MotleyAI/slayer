"""Spec: lang/extensions › WITH FILL fills a GROUP BY key (the scott model)."""

from __future__ import annotations

from typing import Any

import pytest

from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._slayer_sql_fixtures import (
    BASE_ERROR, MODULE_LOOP, OSSIE, OSSIE_L2_ERROR, SUBQUERY_ERROR, SYNTAX_ERROR, refused, result_rows, run,
    scott_fixtures,
)

backend, scott = scott_fixtures()
DEPTS = "SELECT deptno FROM scott_model.dept"
FROM_DEPTS = f"WITH FILL FROM ({DEPTS})"
BY_DEPT = "SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp GROUP BY deptno {fill} ORDER BY deptno"
ROLLUP = ("SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp {where}GROUP BY ROLLUP (deptno {fill}) "
          "ORDER BY deptno NULLS LAST")
CUBE = ("SELECT deptno, job, GROUPING(deptno) AS g, AGG(emp_count) AS n FROM scott_model.emp "
        "GROUP BY CUBE (deptno {fill}, job)")
EVERY_DEPT = [(10, 3), (20, 5), (30, 6), (40, 0)]
JOBS = ("ANALYST", "CLERK", "MANAGER", "PRESIDENT", "SALESMAN")


def _rows(response: SlayerResponse) -> list[tuple[Any, ...]]:
    return [tuple(row) for row in result_rows(response)]


@MODULE_LOOP
async def test_every_department_as_a_row(scott: SlayerQueryEngine) -> None:
    assert _rows(await run(scott, BY_DEPT.format(fill=FROM_DEPTS))) == EVERY_DEPT
    related = ("SELECT dept.deptno, AGG(emp_count) AS n FROM scott_model.emp GROUP BY dept.deptno {fill} "
               "ORDER BY 1")
    assert _rows(await run(scott, related.format(fill="WITH FILL"))) == EVERY_DEPT
    assert _rows(await run(scott, BY_DEPT.format(fill=""))) == EVERY_DEPT[:3]
    assert _rows(await run(scott, related.format(fill=""))) == EVERY_DEPT[:3]


@MODULE_LOOP
async def test_a_fields_own_values(scott: SlayerQueryEngine) -> None:
    assert _rows(await run(scott, BY_DEPT.format(fill="WITH FILL"))) == EVERY_DEPT[:3]


@MODULE_LOOP
async def test_a_fill_from_a_field_takes_the_statements_filters(scott: SlayerQueryEngine) -> None:
    text = ("SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp WHERE dept.loc <> 'BOSTON' "
            "GROUP BY deptno {fill} ORDER BY deptno")
    assert _rows(await run(scott, text.format(fill="WITH FILL FROM dept.deptno"))) == EVERY_DEPT[:3]
    assert _rows(await run(scott, text.format(fill=FROM_DEPTS))) == EVERY_DEPT


@MODULE_LOOP
async def test_an_expressions_own_values(scott: SlayerQueryEngine) -> None:
    text = ("SELECT dept.deptno * 1 AS d, AGG(emp_count) AS n FROM scott_model.emp GROUP BY dept.deptno * 1 WITH FILL "
            "ORDER BY 1")
    assert _rows(await run(scott, text)) == EVERY_DEPT


@MODULE_LOOP
async def test_a_filled_key_in_rollup(scott: SlayerQueryEngine) -> None:
    rows = _rows(await run(scott, ROLLUP.format(where="", fill=FROM_DEPTS)))
    assert rows == [*EVERY_DEPT, (None, 14)]


@MODULE_LOOP
async def test_a_filled_key_in_cube(scott: SlayerQueryEngine) -> None:
    filled = _rows(await run(scott, CUBE.format(fill=FROM_DEPTS)))
    plain = _rows(await run(scott, CUBE.format(fill="")))
    assert sorted((r for r in filled if r[2] == 1), key=repr) == sorted((r for r in plain if r[2] == 1), key=repr)
    dept_40 = {(job, n) for deptno, job, g, n in filled if g == 0 and deptno == 40}
    assert dept_40 == {(None, 0), *((job, 0) for job in JOBS)}
    assert len({(deptno, job) for deptno, job, g, _n in filled if g == 0 and job is not None}) == 4 * len(JOBS)


@MODULE_LOOP
async def test_an_empty_input(scott: SlayerQueryEngine) -> None:
    rows = _rows(await run(scott, ROLLUP.format(where="WHERE deptno = 99 ", fill=FROM_DEPTS)))
    assert rows == [(10, 0), (20, 0), (30, 0), (40, 0), (None, 0)]


@MODULE_LOOP
async def test_with_fill_before_trailing_settings(scott: SlayerQueryEngine) -> None:
    text = (f"SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp GROUP BY deptno {FROM_DEPTS} "
            "WITH (time_zone = 'UTC')")
    assert sorted(_rows(await run(scott, text))) == EVERY_DEPT


#: Statement → the typed error it fails with.
MALFORMED = {
    "a bare with": ("SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp GROUP BY deptno WITH", SYNTAX_ERROR),
    "from without parentheses": (f"SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp GROUP BY deptno "
                                 f"WITH FILL FROM {DEPTS}", SYNTAX_ERROR),
    "from a literal": ("SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp GROUP BY deptno WITH FILL FROM 1",
                       SYNTAX_ERROR),
    "two columns": ("SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp GROUP BY deptno WITH FILL FROM "
                    "(SELECT deptno, dname FROM scott_model.dept)", SUBQUERY_ERROR),
    "correlated": ("SELECT e.deptno, AGG(e.emp_count) AS n FROM scott_model.emp e GROUP BY e.deptno WITH FILL FROM "
                   "(SELECT d.deptno FROM scott_model.dept d WHERE d.deptno > e.sal)", BASE_ERROR),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(MALFORMED))
async def test_malformed_and_refused_fills(scott: SlayerQueryEngine, name: str) -> None:
    assert _rows(await run(scott, BY_DEPT.format(fill=FROM_DEPTS))) == EVERY_DEPT
    text, error = MALFORMED[name]
    refusal = await refused(scott, text, error)
    if name in ("a bare with", "correlated"):
        assert "FILL" in str(refusal).upper(), refusal


@MODULE_LOOP
async def test_group_by_with_fill_is_refused_under_ossie(scott: SlayerQueryEngine) -> None:
    assert _rows(await run(scott, BY_DEPT.format(fill=FROM_DEPTS))) == EVERY_DEPT
    refusal = await refused(scott, BY_DEPT.format(fill=FROM_DEPTS), OSSIE_L2_ERROR, conformance=OSSIE)
    assert "FILL" in refusal.construct.upper(), refusal.construct
