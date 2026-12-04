"""Spec: lang/set-operations › UNION, INTERSECT and EXCEPT with standard SQL's rows, positional typed columns, and
the refusal over an unevaluated measure."""

from __future__ import annotations

import datetime
from collections.abc import AsyncGenerator
from decimal import Decimal

import pytest
import pytest_asyncio

from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2243_fixtures import dataset, document_text, field
from tests._ossie_gate import IN_PROCESS, Approx
from tests._ossie_gate_fixtures import Kind, Table
from tests._slayer_sql_fixtures import Backend
from tests._slayer_sql_fixtures import (
    CONFORMANCES, MEASURE_ERROR, MODULE_LOOP, SET_OPERATION_ERROR, assert_rows, refused, run, scott_engine,
    scott_fixtures,
)

backend, scott = scott_fixtures()

#: Two relations of one shape with repeated rows and repeated all-NULL rows.
_ROWS: tuple[tuple[str, Kind], ...] = (("a", "INT"), ("b", "TEXT"))
LEFT = Table(name="ms_left", columns=(("id", "INT"), *_ROWS),
             rows=((1, 1, "x"), (2, 1, "x"), (3, 1, "x"), (4, None, None), (5, None, None), (6, 2, None)))
RIGHT = Table(name="ms_right", columns=(("id", "INT"), *_ROWS),
              rows=((1, 1, "x"), (2, None, None), (3, None, None), (4, None, None), (5, 2, None)))
EVENTS = Table(name="ms_events", columns=(("id", "INT"), ("ts", "TIMESTAMP")),
               rows=((1, datetime.datetime(1981, 11, 17, 10, 30)),))
_FIELDS = [field("id", datatype="Integer"), field("a", datatype="Integer"), field("b")]
MS_MODEL = document_text(name="ms_model", datasets=[
    dataset("ms_left", primary_key=["id"], fields=_FIELDS),
    dataset("ms_right", primary_key=["id"], fields=_FIELDS),
    dataset("ms_events", primary_key=["id"], fields=[field("id", datatype="Integer"),
                                                    field("ts", datatype="DateTime")]),
])


@pytest_asyncio.fixture(scope="module", loop_scope="module", name="multisets", params=IN_PROCESS)
async def multisets(request: pytest.FixtureRequest,
                    tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[tuple[str, SlayerQueryEngine]]:
    name: Backend = request.param
    async with scott_engine(name, tmp_path_factory.mktemp(f"ms_{name}"), tables=[LEFT, RIGHT, EVENTS],
                            documents=[MS_MODEL]) as engine:
        yield name, engine


def _near(value: float) -> Approx:
    return Approx(value=value, tolerance=0.005)


# --------------------------------------------------------------------------- #
# Set operators return standard SQL's rows
# --------------------------------------------------------------------------- #
A12 = ("SELECT 'avg payroll per dept' AS metric, AVG(CAST(dept_sal AS DOUBLE)) AS amount "
       "FROM (SELECT deptno, AGG(sum_sal) AS dept_sal FROM scott_model.emp GROUP BY deptno) AS d "
       "UNION ALL SELECT 'avg salary per emp', AGG(avg_sal) FROM scott_model.emp ORDER BY metric")


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_an_aggregate_over_agg_values_beside_a_grand_total(scott: SlayerQueryEngine, backend: str,
                                                                 conformance: str) -> None:
    response = await run(scott, A12, conformance=conformance)
    assert response.columns == ["metric", "amount"]
    assert_rows(response, [("avg payroll per dept", _near(9675.00)), ("avg salary per emp", _near(2073.21))],
                backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize(("operator", "want"), [
    ("INTERSECT ALL", [(10,), (20,), (20,), (30,)]),
    ("EXCEPT ALL", [(10,)] * 2 + [(20,)] * 3 + [(30,)] * 5),
], ids=["intersect all", "except all"])
async def test_all_operators_keep_multiplicities(scott: SlayerQueryEngine, backend: str, operator: str,
                                                 want: list[tuple[int]], conformance: str) -> None:
    response = await run(scott, f"SELECT deptno FROM scott_model.emp {operator} SELECT deptno FROM scott_model.emp "
                                "WHERE job = 'CLERK' ORDER BY deptno", conformance=conformance)
    assert_rows(response, want, backend=backend)


DISTINCT_FORMS = {
    "SELECT deptno FROM scott_model.emp EXCEPT SELECT deptno FROM scott_model.emp WHERE job = 'CLERK'": [],
    "SELECT deptno FROM scott_model.emp EXCEPT DISTINCT SELECT deptno FROM scott_model.dept": [],
    "SELECT deptno FROM scott_model.dept EXCEPT SELECT deptno FROM scott_model.emp": [(40,)],
    "SELECT deptno FROM scott_model.emp INTERSECT SELECT deptno FROM scott_model.emp WHERE job = 'CLERK' "
    "ORDER BY deptno": [(10,), (20,), (30,)],
    "SELECT job FROM scott_model.emp WHERE deptno = 20 UNION ALL SELECT job FROM scott_model.emp WHERE deptno = 10 "
    "ORDER BY job": [("ANALYST",), ("ANALYST",), ("CLERK",), ("CLERK",), ("CLERK",), ("MANAGER",), ("MANAGER",),
                     ("PRESIDENT",)],
    "SELECT job FROM scott_model.emp WHERE deptno = 20 UNION DISTINCT SELECT job FROM scott_model.emp "
    "WHERE deptno = 10 ORDER BY job": [("ANALYST",), ("CLERK",), ("MANAGER",), ("PRESIDENT",)],
    "SELECT job FROM scott_model.emp UNION SELECT dname FROM scott_model.dept ORDER BY 1 LIMIT 3 OFFSET 1": [
        ("ANALYST",), ("CLERK",), ("MANAGER",)],
}


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("text", sorted(DISTINCT_FORMS))
async def test_each_operator_and_quantifier(scott: SlayerQueryEngine, backend: str, text: str,
                                            conformance: str) -> None:
    assert_rows(await run(scott, text, conformance=conformance), DISTINCT_FORMS[text], backend=backend,
                ordered="ORDER BY" in text)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_intersect_binds_tighter_than_union(scott: SlayerQueryEngine, backend: str, conformance: str) -> None:
    response = await run(scott, "SELECT deptno FROM scott_model.dept UNION SELECT deptno FROM scott_model.emp "
                                "WHERE job = 'PRESIDENT' INTERSECT SELECT deptno FROM scott_model.emp "
                                "WHERE job = 'ANALYST' ORDER BY deptno", conformance=conformance)
    assert_rows(response, [(10,), (20,), (30,), (40,)], backend=backend)


PARENTHESISED = {
    "(SELECT deptno FROM scott_model.dept UNION SELECT deptno FROM scott_model.emp WHERE job = 'PRESIDENT') "
    "INTERSECT SELECT deptno FROM scott_model.emp WHERE job = 'ANALYST' ORDER BY deptno": [(20,)],
    "SELECT deptno FROM scott_model.emp WHERE job = 'PRESIDENT' UNION (SELECT deptno FROM scott_model.dept "
    "INTERSECT SELECT deptno FROM scott_model.emp WHERE job = 'ANALYST') ORDER BY deptno": [(10,), (20,)],
    "SELECT deptno FROM scott_model.dept EXCEPT SELECT deptno FROM scott_model.emp WHERE job = 'CLERK' "
    "UNION SELECT deptno FROM scott_model.emp WHERE job = 'PRESIDENT' ORDER BY deptno": [(10,), (40,)],
    "SELECT deptno FROM scott_model.dept EXCEPT (SELECT deptno FROM scott_model.emp WHERE job = 'CLERK' "
    "UNION SELECT deptno FROM scott_model.emp WHERE job = 'PRESIDENT') ORDER BY deptno": [(40,)],
}


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("text", sorted(PARENTHESISED))
async def test_parentheses_group_as_written(scott: SlayerQueryEngine, backend: str, text: str,
                                            conformance: str) -> None:
    assert_rows(await run(scott, text, conformance=conformance), PARENTHESISED[text], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_parenthesised_body_takes_its_own_order_and_limit(scott: SlayerQueryEngine, backend: str,
                                                                  conformance: str) -> None:
    response = await run(scott, "(SELECT ename FROM scott_model.emp ORDER BY sal DESC, ename LIMIT 2) UNION ALL "
                                "(SELECT ename FROM scott_model.emp ORDER BY sal, ename LIMIT 1) ORDER BY ename",
                         conformance=conformance)
    assert_rows(response, [("FORD",), ("KING",), ("SMITH",)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_the_final_order_by_takes_an_ordinal(scott: SlayerQueryEngine, backend: str, conformance: str) -> None:
    response = await run(scott, "SELECT dname, deptno FROM scott_model.dept UNION SELECT job, deptno "
                                "FROM scott_model.emp WHERE job = 'PRESIDENT' ORDER BY 2 DESC, 1 LIMIT 2",
                         conformance=conformance)
    assert_rows(response, [("OPERATIONS", 40), ("SALES", 30)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_nulls_compare_equal(scott: SlayerQueryEngine, backend: str, conformance: str) -> None:
    response = await run(scott, "SELECT comm FROM scott_model.emp INTERSECT SELECT comm FROM scott_model.emp "
                                "WHERE deptno = 10", conformance=conformance)
    assert_rows(response, [(None,)], backend=backend)


MULTISETS = {
    "INTERSECT ALL": [(1, "x"), (None, None), (None, None), (2, None)],
    "EXCEPT ALL": [(1, "x"), (1, "x")],
    "INTERSECT": [(1, "x"), (None, None), (2, None)],
    "EXCEPT": [],
    "UNION": [(1, "x"), (None, None), (2, None)],
    "UNION ALL": [(1, "x")] * 4 + [(None, None)] * 5 + [(2, None)] * 2,
}


@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("operator", sorted(MULTISETS))
async def test_repeated_null_rows_count_as_equal_rows(multisets: tuple[str, SlayerQueryEngine],
                                                      operator: str, conformance: str) -> None:
    name, engine = multisets
    response = await run(engine, f"SELECT a, b FROM ms_model.ms_left {operator} SELECT a, b FROM ms_model.ms_right",
                         conformance=conformance)
    assert_rows(response, MULTISETS[operator], backend=name, ordered=False)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("text", [
    "WITH u AS (SELECT deptno FROM scott_model.dept WHERE loc = 'DALLAS' UNION SELECT deptno FROM scott_model.emp "
    "WHERE job = 'PRESIDENT') SELECT deptno FROM u ORDER BY deptno",
    "SELECT deptno FROM (SELECT deptno FROM scott_model.dept WHERE loc = 'DALLAS' UNION SELECT deptno "
    "FROM scott_model.emp WHERE job = 'PRESIDENT') AS u ORDER BY deptno",
    "SELECT DISTINCT deptno FROM scott_model.emp WHERE deptno IN (SELECT deptno FROM scott_model.dept "
    "WHERE loc = 'DALLAS' UNION SELECT deptno FROM scott_model.emp WHERE job = 'PRESIDENT') ORDER BY deptno",
], ids=["cte", "derived table", "subquery"])
async def test_a_set_operation_wherever_a_query_is(scott: SlayerQueryEngine, backend: str, text: str,
                                                   conformance: str) -> None:
    assert_rows(await run(scott, text, conformance=conformance), [(10,), (20,)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_an_aggregate_over_a_set_operation(scott: SlayerQueryEngine, backend: str, conformance: str) -> None:
    response = await run(scott, "SELECT COUNT(*) AS n FROM (SELECT job FROM scott_model.emp UNION "
                                "SELECT dname FROM scott_model.dept) t", conformance=conformance)
    assert_rows(response, [(9,)], backend=backend)


@pytest.mark.parametrize("conformance", CONFORMANCES)
# --------------------------------------------------------------------------- #
# A set operation's columns are positional and typed once
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_integer_and_decimal_unify(scott: SlayerQueryEngine, backend: str, conformance: str) -> None:
    response = await run(scott, "SELECT deptno AS x FROM scott_model.dept WHERE deptno = 10 UNION ALL "
                                "SELECT 1.5 FROM scott_model.dept WHERE deptno = 10", conformance=conformance)
    assert response.columns == ["x"]
    assert_rows(response, [(10,), (Decimal("1.5"),)], backend=backend, ordered=False)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_the_first_inputs_names_and_a_constant_first(scott: SlayerQueryEngine, backend: str,
                                                           conformance: str) -> None:
    response = await run(scott, "SELECT 1 AS x, dname AS y FROM scott_model.dept WHERE deptno = 10 UNION ALL "
                                "SELECT 1.5, loc FROM scott_model.dept WHERE deptno = 10", conformance=conformance)
    assert response.columns == ["x", "y"]
    assert_rows(response, [(1, "ACCOUNTING"), (Decimal("1.5"), "NEW YORK")], backend=backend, ordered=False)


@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_date_and_timestamp_unify(multisets: tuple[str, SlayerQueryEngine], conformance: str) -> None:
    name, engine = multisets
    response = await run(engine, "SELECT hiredate AS t FROM scott_model.emp WHERE ename = 'KING' UNION ALL "
                                 "SELECT ts FROM ms_model.ms_events ORDER BY t", conformance=conformance)
    assert_rows(response, [(datetime.datetime(1981, 11, 17),), (datetime.datetime(1981, 11, 17, 10, 30),)],
                backend=name)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_an_all_null_column_takes_the_other_inputs_type(scott: SlayerQueryEngine, backend: str,
                                                              conformance: str) -> None:
    response = await run(scott, "SELECT NULL AS d FROM scott_model.dept WHERE deptno = 10 UNION ALL "
                                "SELECT hiredate FROM scott_model.emp WHERE ename = 'KING' ORDER BY d NULLS FIRST",
                         conformance=conformance)
    assert_rows(response, [(None,), (datetime.date(1981, 11, 17),)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize(("text", "operator", "position"), [
    ("SELECT deptno FROM scott_model.dept UNION SELECT dname FROM scott_model.dept", "UNION", 1),
    ("SELECT deptno, dname FROM scott_model.dept UNION SELECT deptno FROM scott_model.dept", "UNION", None),
    ("SELECT deptno, loc FROM scott_model.dept INTERSECT ALL SELECT deptno, hiredate FROM scott_model.emp",
     "INTERSECT", 2),
    ("SELECT deptno FROM scott_model.dept EXCEPT SELECT deptno, job FROM scott_model.emp", "EXCEPT", None),
], ids=["types", "count", "types at column 2", "count under except"])
async def test_incompatible_inputs_are_refused(scott: SlayerQueryEngine, text: str, operator: str,
                                               position: int | None, conformance: str) -> None:
    refusal = await refused(scott, text, SET_OPERATION_ERROR, conformance=conformance)
    assert operator in refusal.construct.upper()
    assert refusal.position == position


# --------------------------------------------------------------------------- #
# A set operation over an unevaluated measure is refused
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize(("text", "operator"), [
    ("SELECT AGG(s) FROM (SELECT sum_sal AS s FROM scott_model.emp UNION ALL SELECT sum_sal FROM scott_model.emp) t",
     "UNION ALL"),
    ("WITH u AS (SELECT deptno, sum_sal FROM scott_model.emp INTERSECT SELECT deptno, sum_sal "
     "FROM scott_model.emp) SELECT deptno, AGG(sum_sal) FROM u GROUP BY deptno", "INTERSECT"),
], ids=["derived table", "cte"])
async def test_measures_in_a_subquerys_set_operation_are_refused(scott: SlayerQueryEngine, text: str, operator: str,
                                                                 conformance: str) -> None:
    refusal = await refused(scott, text, MEASURE_ERROR, conformance=conformance)
    assert operator in refusal.construct.upper()
    assert "sum_sal" in str(refusal)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_evaluated_or_projected_away_passes(scott: SlayerQueryEngine, backend: str, conformance: str) -> None:
    response = await run(scott, "SELECT deptno FROM scott_model.emp UNION SELECT deptno FROM scott_model.dept "
                                "ORDER BY deptno", conformance=conformance)
    assert_rows(response, [(10,), (20,), (30,), (40,)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_evaluated_measures_in_each_input_pass(scott: SlayerQueryEngine, backend: str, conformance: str) -> None:
    response = await run(scott, "SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp GROUP BY deptno UNION ALL "
                                "SELECT NULL, AGG(emp_count) FROM scott_model.emp ORDER BY deptno NULLS LAST",
                         conformance=conformance)
    assert_rows(response, [(10, 3), (20, 5), (30, 6), (None, 14)], backend=backend)
