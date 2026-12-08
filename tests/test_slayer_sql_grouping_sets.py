"""Spec: lang/grouping-sets › GROUPING SETS, ROLLUP, CUBE and GROUPING(), each measure evaluated per set."""

from __future__ import annotations

import datetime
from typing import Any

import pytest
import sqlglot
from sqlglot import exp

from slayer.engine.query_engine import SlayerQueryEngine
from slayer.lang import lower
from tests._ossie_gate import Approx
from tests._slayer_sql_fixtures import (
    COLUMN_ERROR, CONFORMANCES, GROUPING_ERROR, MEASURE_ERROR, MODULE_LOOP, assert_rows, refused, run, scott_fixtures,
)

backend, scott = scott_fixtures()


def _near(value: float) -> Approx:
    return Approx(value=value, tolerance=0.005)


# --------------------------------------------------------------------------- #
# A grouping-set statement returns the union of its grouped branches
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_rollup_is_not_an_average_of_averages(scott: SlayerQueryEngine, backend: str, conformance: str) -> None:
    response = await run(scott, "SELECT deptno, AGG(emp_count) AS emp_count, AGG(avg_sal) AS avg_sal "
                                "FROM scott_model.emp GROUP BY ROLLUP (deptno) ORDER BY deptno NULLS LAST",
                         conformance=conformance)
    assert response.columns == ["deptno", "emp_count", "avg_sal"]
    assert_rows(response, [(10, 3, _near(2916.67)), (20, 5, _near(2175.00)), (30, 6, _near(1566.67)),
                           (None, 14, _near(2073.21))], backend=backend)


PLAIN_BESIDE_ROLLUP = [
    (10, "CLERK", 1), (10, "MANAGER", 1), (10, "PRESIDENT", 1), (10, None, 3),
    (20, "ANALYST", 2), (20, "CLERK", 2), (20, "MANAGER", 1), (20, None, 5),
    (30, "CLERK", 1), (30, "MANAGER", 1), (30, "SALESMAN", 4), (30, None, 6),
]


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_plain_key_beside_rollup(scott: SlayerQueryEngine, backend: str, conformance: str) -> None:
    response = await run(scott, "SELECT deptno, job, AGG(emp_count) AS n FROM scott_model.emp "
                                "GROUP BY deptno, ROLLUP (job) ORDER BY deptno, job NULLS LAST",
                         conformance=conformance)
    assert_rows(response, PLAIN_BESIDE_ROLLUP, backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_the_empty_set_over_an_empty_input(scott: SlayerQueryEngine, backend: str, conformance: str) -> None:
    response = await run(scott, "SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp WHERE deptno = 40 "
                                "GROUP BY GROUPING SETS ((deptno), ())", conformance=conformance)
    assert_rows(response, [(None, 0)], backend=backend)


CUBE_ROWS = [
    (10, "CLERK", 1), (10, "MANAGER", 1), (10, "PRESIDENT", 1), (10, None, 3),
    (20, "ANALYST", 2), (20, "CLERK", 2), (20, "MANAGER", 1), (20, None, 5),
    (30, "CLERK", 1), (30, "MANAGER", 1), (30, "SALESMAN", 4), (30, None, 6),
    (None, "ANALYST", 2), (None, "CLERK", 4), (None, "MANAGER", 3), (None, "PRESIDENT", 1), (None, "SALESMAN", 4),
    (None, None, 14),
]


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_cube_gives_every_subset(scott: SlayerQueryEngine, backend: str, conformance: str) -> None:
    response = await run(scott, "SELECT deptno, job, AGG(emp_count) AS n FROM scott_model.emp "
                                "GROUP BY CUBE (deptno, job) ORDER BY deptno NULLS LAST, job NULLS LAST",
                         conformance=conformance)
    assert_rows(response, CUBE_ROWS, backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_composite_element_counts_as_one(scott: SlayerQueryEngine, backend: str, conformance: str) -> None:
    """``ROLLUP ((deptno, job), mgr)`` gives ``(deptno, job, mgr)``, ``(deptno, job)`` and ``()``."""
    response = await run(scott, "SELECT deptno, job, mgr, AGG(emp_count) AS n FROM scott_model.emp "
                                "GROUP BY ROLLUP ((deptno, job), mgr)", conformance=conformance)
    assert_rows(response, [
        (10, "CLERK", 7782, 1), (10, "MANAGER", 7839, 1), (10, "PRESIDENT", None, 1), (20, "ANALYST", 7566, 2),
        (20, "CLERK", 7788, 1), (20, "CLERK", 7902, 1), (20, "MANAGER", 7839, 1), (30, "CLERK", 7698, 1),
        (30, "MANAGER", 7839, 1), (30, "SALESMAN", 7698, 4),
        (10, "CLERK", None, 1), (10, "MANAGER", None, 1), (10, "PRESIDENT", None, 1), (20, "ANALYST", None, 2),
        (20, "CLERK", None, 2), (20, "MANAGER", None, 1), (30, "CLERK", None, 1), (30, "MANAGER", None, 1),
        (30, "SALESMAN", None, 4), (None, None, None, 14),
    ], backend=backend, ordered=False)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_the_empty_grouping_inside_grouping_sets(scott: SlayerQueryEngine, backend: str,
                                                       conformance: str) -> None:
    response = await run(scott, "SELECT AGG(emp_count) AS n FROM scott_model.emp GROUP BY GROUPING SETS (())",
                         conformance=conformance)
    assert_rows(response, [(14,)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_having_applies_to_each_set(scott: SlayerQueryEngine, backend: str, conformance: str) -> None:
    response = await run(scott, "SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp GROUP BY ROLLUP (deptno) "
                                "HAVING AGG(emp_count) > 4 ORDER BY deptno NULLS LAST", conformance=conformance)
    assert_rows(response, [(20, 5), (30, 6), (None, 14)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_order_by_and_limit_apply_to_the_whole_result(scott: SlayerQueryEngine, backend: str,
                                                            conformance: str) -> None:
    response = await run(scott, "SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp "
                                "GROUP BY GROUPING SETS ((deptno), ()) ORDER BY n DESC LIMIT 2",
                         conformance=conformance)
    assert_rows(response, [(None, 14), (30, 6)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_an_absent_key_is_a_typed_null(scott: SlayerQueryEngine, backend: str, conformance: str) -> None:
    """The set that lacks ``hiredate`` comes first; the column stays one date column."""
    response = await run(scott, "SELECT hiredate, AGG(emp_count) AS n FROM scott_model.emp WHERE deptno = 10 "
                                "GROUP BY GROUPING SETS ((), (hiredate)) ORDER BY hiredate NULLS FIRST",
                         conformance=conformance)
    assert response.columns == ["hiredate", "n"]
    assert_rows(response, [(None, 3), (datetime.date(1981, 6, 9), 1), (datetime.date(1981, 11, 17), 1),
                           (datetime.date(1982, 1, 23), 1)], backend=backend)
    tree = sqlglot.parse_one(response.sql or "", read=backend)
    typed_nulls = [n for n in tree.find_all(exp.Cast, exp.Date) if isinstance(n.this, exp.Null)]
    assert typed_nulls, response.sql


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("text", [
    "SELECT deptno FROM scott_model.emp GROUP BY ROLLUP (deptno, sum_sal)",
    "SELECT deptno FROM scott_model.emp GROUP BY GROUPING SETS ((deptno), (sum_sal))",
    "SELECT deptno FROM scott_model.emp GROUP BY CUBE (deptno, AGG(sum_sal))",
], ids=["rollup", "grouping sets", "cube of agg"])
async def test_a_measure_in_a_grouping_set_is_refused(scott: SlayerQueryEngine, text: str, conformance: str) -> None:
    refusal = await refused(scott, text, MEASURE_ERROR, conformance=conformance)
    assert "sum_sal" in refusal.construct
    assert refusal.clause == "GROUP BY"


# --------------------------------------------------------------------------- #
# GROUPING tells a set's NULL from a stored NULL
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_grouping_of_one_key(scott: SlayerQueryEngine, backend: str, conformance: str) -> None:
    response = await run(scott, "SELECT deptno, GROUPING(deptno) AS g, AGG(emp_count) AS n FROM scott_model.emp "
                                "GROUP BY GROUPING SETS ((deptno), ()) ORDER BY deptno NULLS LAST",
                         conformance=conformance)
    assert_rows(response, [(10, 0, 3), (20, 0, 5), (30, 0, 6), (None, 1, 14)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_grouping_of_two_keys(scott: SlayerQueryEngine, backend: str, conformance: str) -> None:
    response = await run(scott, "SELECT deptno, job, GROUPING(deptno, job) AS g FROM scott_model.emp "
                                "GROUP BY deptno, ROLLUP (job)", conformance=conformance)
    assert_rows(response, [(d, j, 0 if j is not None else 1) for d, j, _ in PLAIN_BESIDE_ROLLUP], backend=backend,
                ordered=False)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_grouping_puts_the_leftmost_argument_in_the_most_significant_bit(scott: SlayerQueryEngine,
                                                                               backend: str, conformance: str) -> None:
    response = await run(scott, "SELECT deptno, job, GROUPING(job, deptno) AS g FROM scott_model.emp "
                                "GROUP BY CUBE (deptno, job)", conformance=conformance)
    want = [(d, j, (j is None) * 2 + (d is None)) for d, j, _ in CUBE_ROWS]
    assert_rows(response, want, backend=backend, ordered=False)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_grouping_of_three_keys_tells_a_stored_null(scott: SlayerQueryEngine, backend: str,
                                                          conformance: str) -> None:
    """KING's stored NULL ``mgr`` reads 0; the rolled-up ``mgr`` reads 1."""
    response = await run(scott, "SELECT deptno, job, mgr, GROUPING(deptno, job, mgr) AS g FROM scott_model.emp "
                                "WHERE deptno = 10 GROUP BY ROLLUP ((deptno, job), mgr)", conformance=conformance)
    assert_rows(response, [
        (10, "CLERK", 7782, 0), (10, "MANAGER", 7839, 0), (10, "PRESIDENT", None, 0),
        (10, "CLERK", None, 1), (10, "MANAGER", None, 1), (10, "PRESIDENT", None, 1), (None, None, None, 7),
    ], backend=backend, ordered=False)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_grouping_of_a_non_key_is_refused(scott: SlayerQueryEngine, conformance: str) -> None:
    refusal = await refused(scott, "SELECT GROUPING(sal) FROM scott_model.emp GROUP BY ROLLUP (deptno)",
                            GROUPING_ERROR, conformance=conformance)
    assert "GROUPING(sal)" in refusal.construct


# --------------------------------------------------------------------------- #
# An absent key reads NULL outside aggregates, in HAVING and ORDER BY too
# --------------------------------------------------------------------------- #
ABSENT = {
    "aggregate-input-keeps-row-values": (
        "SELECT deptno, SUM(deptno) AS s FROM scott_model.emp GROUP BY ROLLUP (deptno) ORDER BY deptno NULLS LAST",
        [(10, 30), (20, 100), (30, 180), (None, 310)]),
    "a-key-holding-another-key": (
        "SELECT deptno, COALESCE(deptno, 0) AS c, COUNT(*) AS n FROM scott_model.emp "
        "GROUP BY ROLLUP (deptno, COALESCE(deptno, 0)) ORDER BY deptno NULLS LAST, c NULLS LAST",
        [(10, 10, 3), (10, None, 3), (20, 20, 5), (20, None, 5), (30, 30, 6), (30, None, 6), (None, None, 14)]),
    "having-reads-the-absent-key": (
        "SELECT deptno, COUNT(*) AS n FROM scott_model.emp GROUP BY ROLLUP (deptno) HAVING deptno IS NULL",
        [(None, 14)]),
    "order-by-an-expression": (
        "SELECT deptno, COUNT(*) AS n FROM scott_model.emp GROUP BY ROLLUP (deptno) ORDER BY COUNT(*) + 1, deptno",
        [(10, 3), (20, 5), (30, 6), (None, 14)]),
    "order-by-an-expression-beside-a-like-named-alias": (
        "SELECT deptno AS _order_1, COUNT(*) AS n FROM scott_model.emp GROUP BY ROLLUP (deptno) "
        "ORDER BY COUNT(*) + 1 DESC NULLS LAST", [(None, 14), (30, 6), (20, 5), (10, 3)]),
    "order-by-an-expression-beside-a-like-named-star-column": (
        "WITH t AS (SELECT deptno AS _order_1 FROM scott_model.emp) SELECT *, COUNT(*) AS n FROM t "
        "GROUP BY ROLLUP (_order_1) ORDER BY COUNT(*) + 1 DESC NULLS LAST", [(None, 14), (30, 6), (20, 5), (10, 3)]),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(ABSENT))
async def test_an_absent_key_in_each_clause(scott: SlayerQueryEngine, backend: str, name: str) -> None:
    text, want = ABSENT[name]
    assert_rows(await run(scott, text), want, backend=backend)


@MODULE_LOOP
async def test_each_branch_binds_each_distinct_key_once(scott: SlayerQueryEngine,
                                                        monkeypatch: pytest.MonkeyPatch) -> None:
    absent: list[int] = []
    init = lower._SelectLowering.__init__

    def spy(self: Any, *args: Any, **kwargs: Any) -> None:
        absent.append(len(kwargs.get("absent", ())))
        init(self, *args, **kwargs)

    monkeypatch.setattr(lower._SelectLowering, "__init__", spy)
    await run(scott, "SELECT deptno, job, mgr, COUNT(*) AS n FROM scott_model.emp GROUP BY CUBE (deptno, job, mgr)")
    assert [n for n in absent if n] == [3] * 8


@MODULE_LOOP
async def test_an_ordinal_past_the_select_list_is_refused_beside_a_hidden_order_item(scott: SlayerQueryEngine) -> None:
    refusal = await refused(scott, "SELECT deptno, COUNT(*) AS n FROM scott_model.emp GROUP BY ROLLUP (deptno) "
                                   "ORDER BY COUNT(*) + 1, 3", COLUMN_ERROR)
    assert "ORDER BY 3" in str(refusal)


@MODULE_LOOP
@pytest.mark.parametrize("text", [
    "SELECT deptno AS _order_1, COUNT(*) AS n FROM scott_model.emp GROUP BY ROLLUP (deptno) ORDER BY COUNT(*) + 1",
    "WITH t AS (SELECT deptno AS _order_1 FROM scott_model.emp) SELECT *, COUNT(*) AS n FROM t "
    "GROUP BY ROLLUP (_order_1) ORDER BY COUNT(*) + 1",
], ids=["alias", "star"])
async def test_a_hidden_order_item_leaves_the_result_names_as_written(scott: SlayerQueryEngine, text: str) -> None:
    assert (await run(scott, text)).columns == ["_order_1", "n"]
