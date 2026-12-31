"""Spec: lang/set-operations › UNION, INTERSECT and EXCEPT with standard SQL's rows, positional typed columns, the
refusal over an unevaluated measure, and the set query a set operation converts to."""

from __future__ import annotations

import datetime
import re
from collections.abc import AsyncGenerator
from decimal import Decimal
from typing import Any

import pytest
import pytest_asyncio

from slayer.core.errors import SlayerError
from slayer.core.query import query_list_entry
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.engine.slayer_sql import convert
from tests._dev2243_fixtures import dataset, document_text, field
from tests._ossie_gate import IN_PROCESS, Approx
from tests._ossie_gate_fixtures import Kind, Table
from tests._slayer_sql_fixtures import Backend
from tests._slayer_sql_fixtures import (
    CONFORMANCES, MEASURE_ERROR, MODULE_LOOP, SET_OPERATION_ERROR, UNSUPPORTED_ERROR, assert_rows, refused,
    result_rows, run, scott_engine, scott_fixtures,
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


# --------------------------------------------------------------------------- #
# A set operation converts to a set query over the stages it names
# --------------------------------------------------------------------------- #
_A = "a AS (SELECT DISTINCT deptno FROM scott_model.emp WHERE job = 'CLERK')"
_B = "b AS (SELECT DISTINCT deptno FROM scott_model.emp WHERE job = 'ANALYST')"
_C = "c AS (SELECT DISTINCT deptno FROM scott_model.emp WHERE job = 'PRESIDENT')"
AB = f"WITH {_A}, {_B} "
ABC = f"WITH {_A}, {_B}, {_C} "
GENERATED = re.compile(r"sql_stage_\d+")


async def entries(engine: SlayerQueryEngine, text: str, *, conformance: str) -> list[dict[str, Any]]:
    """The query list ``text`` converts to, each entry dumped without its unset or default fields."""
    conversion = await convert(engine, text, conformance=conformance, data_source=None)
    return [query_list_entry(q).model_dump(mode="json", exclude_none=True, exclude_defaults=True)
            for q in conversion.queries]


def _sets(got: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [e for e in got if "operation" in e]


def _stages(got: list[dict[str, Any]]) -> list[str]:
    return [e["name"] for e in got if "operation" not in e and "name" in e]


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_operands_that_are_ctes(scott: SlayerQueryEngine, backend: str, conformance: str) -> None:
    text = AB + "SELECT * FROM a UNION SELECT * FROM b ORDER BY deptno"
    got = await entries(scott, text, conformance=conformance)
    assert [e.get("name") for e in got] == ["a", "b", None]
    final = got[-1]
    assert (final["operation"], final["inputs"], [o["field"] for o in final["order"]]) == ("union", ["a", "b"],
                                                                                           ["deptno"])
    response = await run(scott, text, conformance=conformance)
    assert response.columns == ["deptno"]
    assert_rows(response, [(10,), (20,), (30,)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("operand", [
    "SELECT deptno FROM scott_model.dept", "SELECT DISTINCT * FROM a", "SELECT * FROM a WHERE deptno > 10",
    "SELECT deptno AS d FROM a", "(SELECT * FROM a LIMIT 1)",
], ids=["a dataset", "distinct", "a filter", "a renamed column", "a limit"])
async def test_operands_that_are_not_a_whole_cte(scott: SlayerQueryEngine, operand: str,
                                                 conformance: str) -> None:
    got = await entries(scott, AB + f"{operand} UNION SELECT * FROM b", conformance=conformance)
    first, second = got[-1]["inputs"]
    assert second == "b"
    assert GENERATED.fullmatch(first), first
    assert first in _stages(got)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_chain_of_one_operator_is_one_set_query(scott: SlayerQueryEngine, backend: str,
                                                        conformance: str) -> None:
    text = ABC + "SELECT * FROM a EXCEPT SELECT * FROM c EXCEPT SELECT * FROM b"
    got = await entries(scott, text, conformance=conformance)
    assert [(s["operation"], s["inputs"]) for s in _sets(got)] == [("except", ["a", "c", "b"])]
    assert "operation" in got[-1]
    assert_rows(await run(scott, text, conformance=conformance), [(30,)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("body", [
    "SELECT * FROM a EXCEPT SELECT * FROM c EXCEPT ALL SELECT * FROM b",
    "(SELECT * FROM a EXCEPT SELECT * FROM c) EXCEPT SELECT * FROM b",
], ids=["a differing all", "parentheses"])
async def test_a_chain_that_changes_starts_another_set_query(scott: SlayerQueryEngine, backend: str,
                                                             body: str, conformance: str) -> None:
    got = await entries(scott, ABC + body, conformance=conformance)
    first, final = _sets(got)
    assert final is got[-1]
    assert GENERATED.fullmatch(first["name"]), first
    assert (first["operation"], first.get("all", False), first["inputs"]) == ("except", False, ["a", "c"])
    assert (final["operation"], final["inputs"]) == ("except", [first["name"], "b"])
    assert final.get("all", False) == ("EXCEPT ALL" in body)
    assert_rows(await run(scott, ABC + body, conformance=conformance), [(30,)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_intersect_inside_a_union(scott: SlayerQueryEngine, backend: str, conformance: str) -> None:
    text = ABC + "SELECT * FROM a UNION SELECT * FROM b INTERSECT SELECT * FROM c"
    got = await entries(scott, text, conformance=conformance)
    assert [e.get("name") for e in got[:3]] == ["a", "b", "c"]
    assert len(got) == 5
    intersect, union = got[3:]
    assert GENERATED.fullmatch(intersect["name"]), intersect
    assert (intersect["operation"], intersect["inputs"]) == ("intersect", ["b", "c"])
    assert (union.get("name"), union["operation"], union["inputs"]) == (None, "union", ["a", intersect["name"]])
    assert_rows(await run(scott, text, conformance=conformance), [(10,), (20,), (30,)], backend=backend,
                ordered=False)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_cte_that_is_a_set_operation(scott: SlayerQueryEngine, backend: str, conformance: str) -> None:
    text = f"WITH {_A}, {_B}, u AS (SELECT * FROM a UNION ALL SELECT * FROM b) SELECT count(*) AS n FROM u"
    got = await entries(scott, text, conformance=conformance)
    assert _sets(got) == [{"name": "u", "operation": "union", "all": True, "inputs": ["a", "b"]}]
    assert got[-1]["population"] == "u"
    assert_rows(await run(scott, text, conformance=conformance), [(4,)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_the_name_setting_names_the_final_set_query(scott: SlayerQueryEngine, conformance: str) -> None:
    got = await entries(scott, AB + "SELECT * FROM a UNION SELECT * FROM b WITH (name = 'u')",
                        conformance=conformance)
    assert (got[-1].get("name"), got[-1]["operation"], got[-1]["inputs"]) == ("u", "union", ["a", "b"])


@MODULE_LOOP
async def test_another_setting_on_a_set_operation_is_refused(scott: SlayerQueryEngine) -> None:
    refusal = await refused(scott, AB + "SELECT * FROM a UNION SELECT * FROM b WITH (time_zone = 'UTC')",
                            UNSUPPORTED_ERROR)
    assert "WITH" in str(refusal)


@MODULE_LOOP
async def test_extend_on_a_set_operation_is_refused(scott: SlayerQueryEngine) -> None:
    await refused(scott, f"WITH EXTEND emp (METRIC top_sal AS max(sal)), {_A}, {_B} "
                         "SELECT * FROM a UNION SELECT * FROM b", UNSUPPORTED_ERROR)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_inputs_with_other_names(scott: SlayerQueryEngine, backend: str, conformance: str) -> None:
    text = ("WITH a AS (SELECT deptno AS d FROM scott_model.emp), b AS (SELECT deptno AS e, sum_sal "
            "FROM scott_model.emp) SELECT * FROM a UNION SELECT e FROM b ORDER BY d")
    got = await entries(scott, text, conformance=conformance)
    first, second = got[-1]["inputs"]
    assert first == "a"
    assert GENERATED.fullmatch(second), second
    (operand,) = [e for e in got if e.get("name") == second]
    assert len([*operand.get("dimensions", []), *operand.get("time_dimensions", []),
                *operand.get("metrics", [])]) == 1, operand
    response = await run(scott, text, conformance=conformance)
    assert response.columns == ["d"]
    assert_rows(response, [(10,), (20,), (30,)], backend=backend)


@MODULE_LOOP
async def test_a_whole_cte_carrying_a_measure_is_refused(scott: SlayerQueryEngine) -> None:
    """Under ``ossie`` a top-level star over a measure is refused before (lang/set-operations is ``slayer``'s here)."""
    refusal = await refused(scott, "WITH m AS (SELECT deptno, sum_sal FROM scott_model.emp) SELECT * FROM m "
                                   "UNION SELECT * FROM m", MEASURE_ERROR)
    assert "sum_sal" in str(refusal)


#: The typing scenarios' operands: left, right, and what follows the operation.
TYPED = {
    "integer and decimal": ("SELECT deptno AS x FROM scott_model.dept WHERE deptno = 10",
                            "SELECT 1.5 FROM scott_model.dept WHERE deptno = 10", ""),
    "the first input's names": ("SELECT 1 AS x, dname AS y FROM scott_model.dept WHERE deptno = 10",
                                "SELECT 1.5, loc FROM scott_model.dept WHERE deptno = 10", ""),
    "an all-null column": ("SELECT NULL AS d FROM scott_model.dept WHERE deptno = 10",
                           "SELECT hiredate FROM scott_model.emp WHERE ename = 'KING'", " ORDER BY d NULLS FIRST"),
    "incompatible types": ("SELECT deptno FROM scott_model.dept", "SELECT dname FROM scott_model.dept", ""),
    "incompatible counts": ("SELECT deptno, dname FROM scott_model.dept", "SELECT deptno FROM scott_model.dept", ""),
    "incompatible types at column 2": ("SELECT deptno, loc FROM scott_model.dept",
                                       "SELECT deptno, hiredate FROM scott_model.emp", ""),
}


async def _outcome(engine: SlayerQueryEngine, text: str, *, conformance: str) -> tuple[Any, ...]:
    """The columns and rows ``text`` returns, or its error's type and position."""
    try:
        response = await run(engine, text, conformance=conformance)
    except SlayerError as error:
        return "error", type(error).__name__, getattr(error, "position", None)
    return "rows", response.columns, sorted(result_rows(response), key=repr)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("operator", ["UNION ALL", "INTERSECT", "EXCEPT"])
@pytest.mark.parametrize("name", sorted(TYPED))
async def test_types_and_counts_through_cte_operands(scott: SlayerQueryEngine, name: str, operator: str,
                                                     conformance: str) -> None:
    left, right, tail = TYPED[name]
    in_place = await _outcome(scott, f"{left} {operator} {right}{tail}", conformance=conformance)
    through_ctes = await _outcome(scott, f"WITH l AS ({left}), r AS ({right}) SELECT * FROM l {operator} "
                                         f"SELECT * FROM r{tail}", conformance=conformance)
    assert through_ctes == in_place


CORRELATED = {
    "a chain of three in an EXISTS": (
        ABC + "SELECT dname FROM scott_model.dept AS d WHERE EXISTS (SELECT 1 FROM (SELECT * FROM a UNION "
              "SELECT * FROM b UNION SELECT * FROM c) AS t WHERE t.deptno = d.deptno) ORDER BY dname",
        [("ACCOUNTING",), ("RESEARCH",), ("SALES",)]),
    "a scalar count": (
        AB + "SELECT dname, (SELECT count(*) FROM (SELECT * FROM a UNION ALL SELECT * FROM b) AS t "
             "WHERE t.deptno = d.deptno) AS n FROM scott_model.dept AS d ORDER BY dname",
        [("ACCOUNTING", 1), ("OPERATIONS", 0), ("RESEARCH", 2), ("SALES", 1)]),
}


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("name", sorted(CORRELATED))
async def test_a_set_operation_in_a_correlated_subquery(scott: SlayerQueryEngine, backend: str, name: str,
                                                        conformance: str) -> None:
    """Every operand keeps a stage of its own, and a chain converts pair by pair."""
    text, want = CORRELATED[name]
    sets = _sets(await entries(scott, text, conformance=conformance))
    assert sets
    for entry in sets:
        assert len(entry["inputs"]) == 2, entry
        assert not {"a", "b", "c"} & set(entry["inputs"]), entry
    assert_rows(await run(scott, text, conformance=conformance), want, backend=backend)
