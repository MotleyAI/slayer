"""Spec: lang/extensions › WITH FILL fills a GROUP BY key (the scott model)."""

from __future__ import annotations

from typing import Any

import pytest

from slayer.core.errors import PartitionKeyError
from slayer.core.syntax import SqlQuery, parse_statement, render_statement
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.lang import to_slayer_sql
from tests._slayer_sql_fixtures import (
    BASE_ERROR, MEASURE_ERROR, MODULE_LOOP, OSSIE, OSSIE_L2_ERROR, SUBQUERY_ERROR, SYNTAX_ERROR, error, refused,
    result_rows, run, scott_fixtures,
)
from tests._slayer_sql_printing import holds

backend, scott = scott_fixtures()
DEPTS = "SELECT deptno FROM scott_model.dept"
FROM_DEPTS = f"WITH FILL FROM ({DEPTS})"
FROM_FIELD = "WITH FILL FROM dept.deptno"
#: The fix a refused fill field names.
FILL_FIX = "WITH FILL FROM (<query>)"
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


@MODULE_LOOP
async def test_parentheses_after_from(scott: SlayerQueryEngine) -> None:
    assert _rows(await run(scott, BY_DEPT.format(fill=f"WITH FILL FROM (({DEPTS}))"))) == EVERY_DEPT
    rows = _rows(await run(scott, BY_DEPT.format(fill="WITH FILL FROM (dept.deptno)")))
    assert rows == _rows(await run(scott, BY_DEPT.format(fill=FROM_FIELD))) == EVERY_DEPT


@MODULE_LOOP
async def test_a_fill_field_before_trailing_settings_and_in_rollup(scott: SlayerQueryEngine) -> None:
    text = (f"SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp GROUP BY deptno {FROM_FIELD} "
            "WITH (time_zone = 'UTC')")
    assert sorted(_rows(await run(scott, text))) == EVERY_DEPT
    assert _rows(await run(scott, ROLLUP.format(where="", fill=FROM_FIELD))) == [*EVERY_DEPT, (None, 14)]


#: Fill fields that parse as one expression, each written back as written.
FILL_FIELDS = ["(dept.deptno)", "([10, 20])", "(order)", "{v}", "dept.deptno::int", "dept.deptno + 1", "1",
               "select.x", "(with.x)"]


@pytest.mark.parametrize("field", FILL_FIELDS)
def test_a_fill_field_parses_and_is_written_back_unchanged(field: str) -> None:
    written = render_statement(parse_statement(BY_DEPT.format(fill=f"WITH FILL FROM {field}")))
    assert holds(written, f"GROUP BY deptno WITH FILL FROM {field} ORDER BY"), written
    assert render_statement(parse_statement(written)) == written


def test_doubled_parentheses_around_a_query_open_a_fill_query() -> None:
    statement = parse_statement(BY_DEPT.format(fill=f"WITH FILL FROM (({DEPTS}))"))
    assert isinstance(statement, SqlQuery)
    (element,) = statement.body.group_by.elements
    assert element.fill_from is not None
    assert element.fill_field is None


@pytest.mark.parametrize("query", [DEPTS, f"WITH d AS ({DEPTS}) SELECT deptno FROM d"], ids=["select", "with"])
def test_from_a_bare_query_start_is_a_syntax_error(query: str) -> None:
    text = BY_DEPT.format(fill=f"WITH FILL FROM {query}")
    with pytest.raises(error(SYNTAX_ERROR)):
        parse_statement(text)


#: Statement → the typed error it fails with.
MALFORMED = {
    "a bare with": ("SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp GROUP BY deptno WITH", SYNTAX_ERROR),
    "from without parentheses": (f"SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp GROUP BY deptno "
                                 f"WITH FILL FROM {DEPTS}", SYNTAX_ERROR),
    "from a literal": ("SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp GROUP BY deptno WITH FILL FROM 1",
                       MEASURE_ERROR),
    "from an expression": ("SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp GROUP BY deptno "
                           "WITH FILL FROM dept.deptno + 1", MEASURE_ERROR),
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
    if name in ("a bare with", "correlated", "from a literal", "from an expression"):
        assert "FILL" in str(refusal).upper(), refusal
    if error == MEASURE_ERROR:
        assert FILL_FIX in refusal.hint, refusal


@MODULE_LOOP
@pytest.mark.parametrize("field", ["1", "emp_count", "emp_count + 1", "emp.emp_count"])
async def test_a_group_by_key_and_a_per_key_refuse_a_fill_field_alike(scott: SlayerQueryEngine, field: str) -> None:
    per = f"SELECT AVG(COALESCE(AGG(emp_count), 0) PER (deptno WITH FILL FROM {field})) AS a FROM scott_model.emp"
    group = await refused(scott, BY_DEPT.format(fill=f"WITH FILL FROM {field}"), MEASURE_ERROR)
    keyed = await refused(scott, per, MEASURE_ERROR)
    assert (group.construct, group.hint) == (keyed.construct, keyed.hint)
    assert FILL_FIX in group.hint, group


#: A JSON fill whose values are no field → what its statement groups by.
NO_FIELD = {
    "a list": ("fill(emp.deptno, [10, 20])", "GROUP BY emp.deptno WITH FILL FROM ([10, 20])"),
    "an expression": ("fill(emp.deptno, dept.deptno + 1)", "GROUP BY emp.deptno WITH FILL FROM dept.deptno + 1"),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(NO_FIELD))
async def test_a_fill_whose_values_are_no_field_is_refused_when_read(scott: SlayerQueryEngine, name: str) -> None:
    dimension, held = NO_FIELD[name]
    query = {"population": "emp", "dimensions": [dimension], "metrics": ["count(*)"]}
    with pytest.raises(PartitionKeyError):
        await scott.execute(query)
    text = to_slayer_sql(query)
    assert holds(text, held), text
    refusal = await refused(scott, text, MEASURE_ERROR)
    assert "FILL" in str(refusal).upper(), refusal
    assert FILL_FIX in refusal.hint, refusal


@MODULE_LOOP
async def test_group_by_with_fill_is_refused_under_ossie(scott: SlayerQueryEngine) -> None:
    assert _rows(await run(scott, BY_DEPT.format(fill=FROM_DEPTS))) == EVERY_DEPT
    refusal = await refused(scott, BY_DEPT.format(fill=FROM_DEPTS), OSSIE_L2_ERROR, conformance=OSSIE)
    assert "FILL" in refusal.construct.upper(), refusal.construct
