"""Spec: lang/measures › AGG over an aggregate expression counts the rows it reads once, a measure a subquery defines
counts its defining rows through a join, an ordinary aggregate over rows a join may have repeated is warned, and the
AGG refusals; queries/attribution-modes › error mode refuses such an aggregate in a statement."""

from __future__ import annotations

import json
import re
from collections.abc import AsyncGenerator
from typing import Any

import pytest
import pytest_asyncio
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.core.enums import DataType
from slayer.core.models import Aggregation, DatasetField, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.mcp.server import create_mcp_server
from tests._dev2501_fixtures import error
from tests._mcp_results import text_blocks
from tests._ossie_gate_fixtures import QUERY_DS, Placement, Table
from tests._repeated_rows import (
    REPEATED_ROWS_ERROR, SELF_JOIN_ON, assert_names, assert_none, assert_one, repeated, warning_text,
)
from tests._slayer_sql_fixtures import (
    CONFORMANCES, MEASURE_ERROR, MODULE_LOOP, OSSIE, SLAYER, Backend, assert_rows, refused, result_rows, run,
    scott_engine, scott_fixtures, seal_database,
)

backend, scott = scott_fixtures()
J = f"scott_model.emp e JOIN scott_model.emp m ON {SELF_JOIN_ON}"


def _rounded(rows: list[tuple[Any, ...]], places: int = 2) -> list[tuple[Any, ...]]:
    return [tuple(round(float(v), places) if isinstance(v, (int, float)) and not isinstance(v, bool) else v
                  for v in row) for row in rows]


def _numbers(response: Any) -> list[tuple[Any, ...]]:
    return _rounded([tuple(float(v) if v is not None and not isinstance(v, str) else v for v in row)
                     for row in result_rows(response)])


# --------------------------------------------------------------------------- #
# AGG over an aggregate expression counts the rows it reads once
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_agg_of_an_aggregate_through_a_self_join(scott: SlayerQueryEngine) -> None:
    response = await run(scott, "SELECT AGG(SUM(m.sal)) AS s, AGG(AVG(m.sal)) AS a, AGG(COUNT(m.empno)) AS n, "
                                f"AGG(SUM(m.sal) / COUNT(m.empno)) AS r FROM {J}")
    assert _numbers(response) == [(19275, 3212.5, 6, 3212.5)]
    assert response.warnings == []


MEASURE_ON_THE_RELATION = (
    f"SELECT e.job, AGG(m.rev) AS s FROM scott_model.emp e JOIN (SELECT *, METRIC(SUM(sal)) AS rev "
    f"FROM scott_model.emp) m ON {SELF_JOIN_ON} GROUP BY e.job ORDER BY e.job")


@MODULE_LOOP
@pytest.mark.parametrize("text", [
    f"SELECT e.job, AGG(SUM(m.sal)) AS s FROM {J} GROUP BY e.job ORDER BY e.job", MEASURE_ON_THE_RELATION,
], ids=["agg of an aggregate", "the measure defined on the relation"])
async def test_equal_to_the_measure_defined_on_the_relation(scott: SlayerQueryEngine, backend: str,
                                                            text: str) -> None:
    assert_rows(await run(scott, text), [("ANALYST", 2975), ("CLERK", 11300), ("MANAGER", 5000),
                                         ("SALESMAN", 2850)], backend=backend)


@MODULE_LOOP
async def test_agg_of_an_aggregate_over_several_relations(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, "SELECT AGG(SUM(m.sal + 0 * e.sal)) AS pairs, AGG(SUM(m.sal)) AS m, COUNT(*) AS n "
                                f"FROM {J} CROSS JOIN scott_model.dept d")
    assert_rows(response, [(43650, 19275, 52)], backend=backend)


@MODULE_LOOP
async def test_agg_of_an_aggregate_with_filter_in_having_and_in_order_by(scott: SlayerQueryEngine,
                                                                        backend: str) -> None:
    response = await run(scott, "SELECT e.job, AGG(SUM(m.sal) FILTER (WHERE m.job = 'MANAGER')) AS s "
                                f"FROM {J} GROUP BY e.job HAVING AGG(COUNT(m.empno)) > 1 "
                                "ORDER BY AGG(SUM(m.sal)) DESC")
    assert_rows(response, [("CLERK", 5300)], backend=backend)


@MODULE_LOOP
async def test_agg_of_an_aggregate_over_one_relation(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, "SELECT deptno, AGG(SUM(sal)) AS s FROM scott_model.emp GROUP BY deptno "
                                "ORDER BY deptno")
    assert_rows(response, [(10, 8750), (20, 10875), (30, 9400)], backend=backend)


#: A dataset ``xemp`` over scott's ``emp`` with the custom aggregation ``total``.
def _xemp(backend: str) -> SlayerDataset:
    return SlayerDataset(name="xemp", source=Placement(engine=backend).source("scott", "emp"), data_source=QUERY_DS,
                         fields=[DatasetField(name="empno", datatype=DataType.INTEGER),
                                 DatasetField(name="mgr", datatype=DataType.INTEGER),
                                 DatasetField(name="sal", datatype=DataType.DECIMAL)], primary_key=["empno"],
                         aggregations=[Aggregation(name="total", expression="SUM({value})")])


def _xmax(backend: str) -> SlayerDataset:
    """``total`` defined differently from ``xemp``'s."""
    return _xemp(backend).model_copy(update={
        "name": "xmax", "aggregations": [Aggregation(name="total", expression="MAX({value})")]})


NOTES = Table(name="notes", columns=(("id", "INT"), ("n", "INT")), rows=((1, 10), (2, 20)))


def _notes() -> SlayerDataset:
    """No measure column."""
    return SlayerDataset(name="notes", source="notes", data_source=QUERY_DS, primary_key=["id"],
                         fields=[DatasetField(name="id", datatype=DataType.INTEGER),
                                 DatasetField(name="n", datatype=DataType.INTEGER)])


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def wide(backend: Backend, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with scott_engine(backend, tmp_path_factory.mktemp(f"wide_{backend}"), tables=[NOTES],
                            datasets=[_xemp(backend), _xmax(backend), _notes()]) as engine:
        yield engine


@MODULE_LOOP
async def test_agg_of_a_custom_aggregation(wide: SlayerQueryEngine, backend: str) -> None:
    response = await run(wide, f"SELECT AGG(total(m.sal)) AS t FROM xemp e JOIN xemp m ON {SELF_JOIN_ON}")
    assert_rows(response, [(19275,)], backend=backend)


# --------------------------------------------------------------------------- #
# A measure a subquery defines counts its defining rows through a join
# --------------------------------------------------------------------------- #
def _beside(select: str) -> str:
    return (f"SELECT AGG(m.rev) FROM scott_model.emp e JOIN (SELECT {select}, METRIC(SUM(sal)) AS rev "
            f"FROM scott_model.emp) m ON {SELF_JOIN_ON}")


DEFINED = {
    "beside a key": _beside("empno"),
    "beside the field it sums": _beside("empno, sal"),
    "beside it aliased and as itself": _beside("empno, sal AS pay, sal"),
    "beside every field": _beside("*"),
    "in a cte": (f"WITH m AS (SELECT empno, sal, METRIC(SUM(sal)) AS rev FROM scott_model.emp) "
                 f"SELECT AGG(m.rev) FROM scott_model.emp e JOIN m ON {SELF_JOIN_ON}"),
}


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("name", sorted(DEFINED))
async def test_a_measure_a_subquery_defines_counts_its_rows_once(scott: SlayerQueryEngine, backend: str, name: str,
                                                                 conformance: str) -> None:
    assert_rows(await run(scott, DEFINED[name], conformance=conformance), [(19275,)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize(("text", "value"), [
    ("SELECT AGG(m.rev) FROM scott_model.emp e JOIN (SELECT empno, METRIC(AGG(sum_sal) + SUM(sal)) AS rev "
     f"FROM scott_model.emp) m ON {SELF_JOIN_ON}", 38550),
    ("SELECT AGG(d.n) FROM scott_model.emp e JOIN (SELECT deptno, METRIC(COUNT(loc)) AS n FROM scott_model.dept) d "
     "ON e.deptno = d.deptno", 3),
    ("SELECT AGG(m.rev) FROM scott_model.emp e JOIN (SELECT empno, METRIC(SUM(sal)) AS rev FROM scott_model.emp "
     f"ORDER BY empno LIMIT 100) m ON {SELF_JOIN_ON}", 19275),
    ("SELECT AGG(m.rev) FROM (SELECT empno, METRIC(SUM(sal)) AS rev FROM scott_model.emp) m "
     f"JOIN scott_model.emp e ON {SELF_JOIN_ON}", 19275),
], ids=["a derived definition", "a count", "a limited subquery", "the subquery on the left"])
async def test_a_subquery_measure_through_a_join(scott: SlayerQueryEngine, backend: str, text: str,
                                                 value: int) -> None:
    assert_rows(await run(scott, text), [(value,)], backend=backend)


@MODULE_LOOP
async def test_a_subquery_measure_over_a_relation_with_no_measure_columns(wide: SlayerQueryEngine,
                                                                          backend: str) -> None:
    response = await run(wide, "SELECT AGG(t.s) FROM notes a JOIN (SELECT id, METRIC(SUM(n)) AS s FROM notes) t "
                               "ON t.id <= a.id")
    assert_rows(response, [(30,)], backend=backend)


# --------------------------------------------------------------------------- #
# An ordinary aggregate over rows a join may have repeated is warned
# --------------------------------------------------------------------------- #
NAIVE = f"SELECT SUM(m.sal) AS naive, AGG(m.sum_sal) AS m_sal FROM {J}"


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_an_ordinary_aggregate_beside_a_measure(scott: SlayerQueryEngine, backend: str,
                                                      conformance: str) -> None:
    response = await run(scott, NAIVE, conformance=conformance)
    assert_rows(response, [(43650, 19275)], backend=backend)
    fix = "AGG(SUM(m.sal))" if conformance == SLAYER else "METRIC"
    assert_one(response.warnings, alias="m", texts=("SUM(m.sal)", "naive", SELF_JOIN_ON, fix))


@MODULE_LOOP
@pytest.mark.parametrize("text", [
    f"WITH j AS (SELECT m.sal FROM {J}) SELECT SUM(sal) AS s FROM j",
    f"WITH j AS (SELECT m.sal FROM {J}), k AS (SELECT sal FROM j) SELECT SUM(sal) AS s FROM k",
], ids=["one cte", "a further cte"])
async def test_an_ordinary_aggregate_through_a_cte(scott: SlayerQueryEngine, backend: str, text: str) -> None:
    response = await run(scott, text)
    assert_rows(response, [(43650,)], backend=backend)
    assert_one(response.warnings, texts=("SUM(sal)", SELF_JOIN_ON))


@MODULE_LOOP
async def test_one_warning_per_aggregate(scott: SlayerQueryEngine) -> None:
    response = await run(scott, "SELECT SUM(m.sal) AS a, AVG(m.sal) AS b, MAX(m.sal) AS c, "
                                f"COUNT(DISTINCT m.empno) AS d, COUNT(*) AS n FROM {J}")
    assert _numbers(response) == [(43650, 3357.69, 5000, 6, 13)]
    found = repeated(response.warnings)
    assert len(found) == 2, [warning_text(w) for w in response.warnings]
    assert {("SUM(m.sal)" in warning_text(w), "AVG(m.sal)" in warning_text(w)) for w in found} == {
        (True, False), (False, True)}


@MODULE_LOOP
async def test_a_join_that_repeats_nothing_the_aggregate_reads(scott: SlayerQueryEngine, backend: str) -> None:
    dept = "scott_model.emp e JOIN scott_model.dept d ON e.deptno = d.deptno"
    quiet = await run(scott, f"SELECT SUM(e.sal) AS s, COUNT(*) AS n FROM {dept}")
    assert_rows(quiet, [(29025, 14)], backend=backend)
    assert_none(quiet.warnings)
    warned = await run(scott, f"SELECT SUM(d.deptno) AS s FROM {dept}")
    assert_rows(warned, [(310,)], backend=backend)
    assert_one(warned.warnings, alias="d", texts=("SUM(d.deptno)",))


@MODULE_LOOP
async def test_a_null_safe_join_on_a_primary_key_repeats_nothing(scott: SlayerQueryEngine, backend: str) -> None:
    quiet = await run(scott, "SELECT SUM(e.sal) AS s, COUNT(*) AS n FROM scott_model.emp e "
                             "JOIN scott_model.dept d ON e.deptno IS NOT DISTINCT FROM d.deptno")
    assert_rows(quiet, [(29025, 14)], backend=backend)
    assert_none(quiet.warnings)


@MODULE_LOOP
async def test_a_custom_aggregation_is_duplicate_sensitive(wide: SlayerQueryEngine, backend: str) -> None:
    response = await run(wide, f"SELECT total(m.sal) AS t FROM xemp e JOIN xemp m ON {SELF_JOIN_ON}")
    assert_rows(response, [(43650,)], backend=backend)
    assert_one(response.warnings, alias="m", texts=("total(m.sal)",))


@MODULE_LOOP
async def test_a_custom_aggregation_two_relations_define_differently_is_refused(wide: SlayerQueryEngine) -> None:
    with pytest.raises(error("SlayerError")):
        await run(wide, f"SELECT total(m.sal) AS t FROM xemp e JOIN xmax m ON {SELF_JOIN_ON}")


DEPT = "scott_model.emp e JOIN scott_model.dept d ON e.deptno = d.deptno"
BY_JOB = [("ANALYST", 40), ("CLERK", 80), ("MANAGER", 60), ("PRESIDENT", 10), ("SALESMAN", 120)]


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_grouping_key_names_its_column_bare_or_qualified(scott: SlayerQueryEngine, backend: str,
                                                                  conformance: str) -> None:
    response = await run(scott, f"SELECT e.job, SUM(d.deptno) AS s FROM {DEPT} GROUP BY job",
                         conformance=conformance)
    assert_rows(response, BY_JOB, backend=backend, ordered=False)


@MODULE_LOOP
async def test_a_grouping_key_names_the_joins_column_before_a_select_alias(scott: SlayerQueryEngine) -> None:
    """Grouped by ``e.sal``'s twelve values, not by the item ``sal``'s one."""
    response = await run(scott, f"SELECT e.sal * 0 AS sal, SUM(d.deptno) AS total FROM {DEPT} GROUP BY sal")
    assert len(result_rows(response)) == 12


@MODULE_LOOP
async def test_a_grouping_key_naming_two_of_the_joins_columns_is_refused(scott: SlayerQueryEngine) -> None:
    """``deptno`` is a column of both relations: no select alias of that name stands in for it."""
    await refused(scott, f"SELECT e.sal * 0 AS deptno, SUM(d.deptno) AS total FROM {DEPT} GROUP BY deptno",
                  "SlayerSqlColumnError")


@MODULE_LOOP
async def test_a_subquery_reads_the_joins_column_by_its_bare_name(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, "SELECT e.deptno, SUM(d.deptno) AS s, (SELECT x.dname FROM scott_model.dept x "
                                f"WHERE x.deptno = empno - EMPNO + 10) AS dn FROM {DEPT} "
                                "WHERE e.job = 'PRESIDENT' GROUP BY e.deptno, e.empno")
    assert_rows(response, [(10, 10, "ACCOUNTING")], backend=backend)


@MODULE_LOOP
async def test_agg_of_no_aggregate_beside_a_naked_aggregate_is_refused_under_native_names(
        scott: SlayerQueryEngine) -> None:
    with pytest.raises(error("AggArgumentError")):
        await run(scott, f"SELECT SUM(d.deptno) AS s, AGG(e.sal + 1) AS a FROM {DEPT} {NATIVE}")


@MODULE_LOOP
@pytest.mark.parametrize(("item", "written"), [
    ("SUM(d.dname) AS s", "d.dname"), ("sum(e.sal, partition_by=d.loc) AS s", "d.loc"),
    ("SUM(e.sal) + e.comm AS s", "e.comm"),
], ids=["an aggregation not allowed", "a partition key", "a row-level field"])
async def test_a_refusal_names_a_raw_row_column_as_written(scott: SlayerQueryEngine, item: str,
                                                           written: str) -> None:
    with pytest.raises(error("SlayerError")) as raised:
        await run(scott, f"SELECT e.job, SUM(d.deptno) AS n, {item} FROM {DEPT} GROUP BY e.job")
    text = str(raised.value)
    assert written in text, text
    assert re.search(r"\b_r\d+\b", text) is None, text


@MODULE_LOOP
async def test_a_warning_keeps_a_string_that_spells_an_added_column(scott: SlayerQueryEngine) -> None:
    response = await run(scott, f"SELECT SUM(m.sal) FILTER (WHERE m.job = '_r1') AS s FROM {J}")
    assert_one(response.warnings, alias="m", texts=("m.job = '_r1'",))


R = f"(SELECT e.job AS ejob, e.ename AS ename, m.sal AS msal, m.job AS mjob FROM {J}) j"
RP = f"(SELECT m.dept.dname AS mdname, m.sal AS msal FROM {J}) j"
#: Name → (a statement over the join, the same statement over the join's rows as a raw-row subquery).
CLAUSES = {
    "group by and having": (f"SELECT e.job, SUM(m.sal) AS s FROM {J} GROUP BY e.job HAVING SUM(m.sal) > 6000",
                            f"SELECT j.ejob, SUM(j.msal) AS s FROM {R} GROUP BY j.ejob HAVING SUM(j.msal) > 6000"),
    "order by, limit and offset": (
        f"SELECT e.job, SUM(m.sal) AS s FROM {J} GROUP BY e.job ORDER BY SUM(m.sal) DESC LIMIT 2 OFFSET 1",
        f"SELECT j.ejob, SUM(j.msal) AS s FROM {R} GROUP BY j.ejob ORDER BY SUM(j.msal) DESC LIMIT 2 OFFSET 1"),
    "select distinct": (f"SELECT DISTINCT SUM(m.sal) AS s FROM {J} GROUP BY e.job",
                        f"SELECT DISTINCT SUM(j.msal) AS s FROM {R} GROUP BY j.ejob"),
    "rollup": (f"SELECT e.job, SUM(m.sal) AS s FROM {J} GROUP BY ROLLUP (e.job)",
               f"SELECT j.ejob, SUM(j.msal) AS s FROM {R} GROUP BY ROLLUP (j.ejob)"),
    "filter": (f"SELECT e.job, SUM(m.sal) FILTER (WHERE m.job = 'MANAGER') AS s FROM {J} GROUP BY e.job",
               f"SELECT j.ejob, SUM(j.msal) FILTER (WHERE j.mjob = 'MANAGER') AS s FROM {R} GROUP BY j.ejob"),
    "a window over it": (f"SELECT e.job, SUM(SUM(m.sal)) OVER () AS t FROM {J} GROUP BY e.job",
                         f"SELECT j.ejob, SUM(SUM(j.msal)) OVER () AS t FROM {R} GROUP BY j.ejob"),
    "qualify": (f"SELECT e.job, SUM(m.sal) AS s FROM {J} GROUP BY e.job "
                "QUALIFY RANK() OVER (ORDER BY SUM(m.sal) DESC) = 1",
                f"SELECT j.ejob, SUM(j.msal) AS s FROM {R} GROUP BY j.ejob "
                "QUALIFY RANK() OVER (ORDER BY SUM(j.msal) DESC) = 1"),
    "a path beyond an alias": (f"SELECT m.dept.dname AS dn, SUM(m.sal) AS s FROM {J} GROUP BY m.dept.dname",
                               f"SELECT j.mdname AS dn, SUM(j.msal) AS s FROM {RP} GROUP BY j.mdname"),
    "a branch of union all": (f"SELECT SUM(m.sal) AS s FROM {J} UNION ALL SELECT SUM(sal) AS s FROM scott_model.emp",
                              f"SELECT SUM(j.msal) AS s FROM {R} UNION ALL SELECT SUM(sal) AS s FROM scott_model.emp"),
    "a star over it in a subquery": (
        f"SELECT * FROM (SELECT e.job, SUM(m.sal) AS s FROM {J} GROUP BY e.job) t",
        f"SELECT * FROM (SELECT j.ejob, SUM(j.msal) AS s FROM {R} GROUP BY j.ejob) t"),
    "no group by beside a plain field": (f"SELECT e.job, SUM(m.sal) AS s FROM {J}",
                                         f"SELECT j.ejob, SUM(j.msal) AS s FROM {R}"),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(CLAUSES))
async def test_every_clause_keeps_sqls_rows(scott: SlayerQueryEngine, backend: str, name: str) -> None:
    joined_text, raw_text = CLAUSES[name]
    response = await run(scott, joined_text)
    oracle = await run(scott, raw_text)
    assert_rows(response, result_rows(oracle), backend=backend, ordered="ORDER BY" in joined_text)
    assert repeated(response.warnings), [warning_text(w) for w in response.warnings]


# --------------------------------------------------------------------------- #
# Subqueries beside an aggregate over a written join
# --------------------------------------------------------------------------- #
LOWEST = "(SELECT MIN(sal) FROM scott_model.emp)"


@MODULE_LOOP
async def test_having_compares_a_count_once_aggregate_with_a_scalar_subquery(scott: SlayerQueryEngine,
                                                                            backend: str) -> None:
    response = await run(scott, f"SELECT e.job, MAX(m.sal) AS s FROM {J} GROUP BY e.job HAVING MAX(m.sal) > {LOWEST} "
                                "ORDER BY 1")
    assert_rows(response, [("ANALYST", 2975), ("CLERK", 3000), ("MANAGER", 5000), ("SALESMAN", 2850)],
                backend=backend)
    text = " ".join(warning_text(w) for w in response.warnings)
    assert "sql_stage" not in text, text
    assert "__slayer" not in text, text
    assert_none(response.warnings)


@MODULE_LOOP
@pytest.mark.parametrize(("text", "rows"), [
    (f"SELECT e.job, SUM(m.sal) AS s, (SELECT COUNT(*) FROM scott_model.dept) AS n FROM {J} GROUP BY e.job",
     [("ANALYST", 5950, 4), ("CLERK", 11300, 4), ("MANAGER", 15000, 4), ("SALESMAN", 11400, 4)]),
    (f"SELECT e.job, SUM(m.sal) AS s FROM {J} GROUP BY e.job HAVING SUM(m.sal) > {LOWEST}",
     [("ANALYST", 5950), ("CLERK", 11300), ("MANAGER", 15000), ("SALESMAN", 11400)]),
    (f"SELECT e.deptno, SUM(m.sal) AS s, (SELECT d.dname FROM scott_model.dept d WHERE d.deptno = e.deptno) AS dn "
     f"FROM {J} GROUP BY e.deptno",
     [(10, 7450, "ACCOUNTING"), (20, 16950, "RESEARCH"), (30, 19250, "SALES")]),
    (f"SELECT e.job, SUM(m.sal) AS s FROM {J} WHERE EXISTS (SELECT 1 FROM scott_model.dept d "
     "WHERE d.deptno = e.deptno) GROUP BY e.job",
     [("ANALYST", 5950), ("CLERK", 11300), ("MANAGER", 15000), ("SALESMAN", 11400)]),
], ids=["a scalar subquery beside it", "a scalar subquery in having", "a correlated subquery beside it",
        "a subquery in where"])
async def test_a_naked_aggregate_beside_a_subquery_keeps_sqls_rows(scott: SlayerQueryEngine, backend: str,
                                                                  text: str, rows: list) -> None:
    response = await run(scott, text)
    assert_rows(response, rows, backend=backend, ordered=False)
    assert_one(response.warnings, alias="m", texts=("SUM(m.sal)", "'s'", "AGG(SUM(m.sal))"))


@MODULE_LOOP
@pytest.mark.parametrize("text", [
    "SELECT job AS j, SUM(sal) AS s, (SELECT COUNT(*) FROM scott_model.dept) AS n FROM scott_model.emp "
    "GROUP BY job ORDER BY 1",
    f"SELECT e.job, SUM(m.sal) AS s, (SELECT COUNT(*) FROM scott_model.dept) AS n FROM {J} GROUP BY e.job ORDER BY 1",
], ids=["one relation", "a written join"])
async def test_ordering_by_an_item_beside_a_scalar_subquery_deprecates_nothing(scott: SlayerQueryEngine,
                                                                              text: str) -> None:
    response = await run(scott, text)
    jobs = [row[0] for row in result_rows(response)]
    assert jobs == sorted(jobs)
    assert len(jobs) >= 4
    assert [w for w in response.warnings if w.kind == "deprecated_input"] == []


# --------------------------------------------------------------------------- #
# native_names changes no aggregate's value over a written join
# --------------------------------------------------------------------------- #
NATIVE = "WITH (native_names = TRUE)"


@MODULE_LOOP
async def test_a_naked_aggregate_keeps_sqls_rows_under_native_names(scott: SlayerQueryEngine, backend: str) -> None:
    text = f"SELECT e.job, sum(m.sal) AS n FROM {J} GROUP BY 1 ORDER BY 1"
    flagged, plain = await run(scott, f"{text} {NATIVE}"), await run(scott, text)
    assert_rows(flagged, result_rows(plain), backend=backend)
    assert_rows(flagged, [("ANALYST", 5950), ("CLERK", 11300), ("MANAGER", 15000), ("SALESMAN", 11400)],
                backend=backend)
    assert_one(flagged.warnings, alias="m", texts=("sum(m.sal)", "n", SELF_JOIN_ON, "AGG(sum(m.sal))"))


@MODULE_LOOP
async def test_agg_of_an_aggregate_counts_once_under_native_names(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, "SELECT sum(m.sal) AS naive, AGG(sum(m.sal)) AS once, AGG(m.sum_sal) AS m_sal, "
                                f"AGG(count(*)) AS n FROM {J} {NATIVE}")
    assert_rows(response, [(43650, 19275, 19275, 13)], backend=backend)
    assert_one(response.warnings, alias="m", texts=("sum(m.sal)", "naive"))


@MODULE_LOOP
async def test_agg_of_an_aggregate_alone_under_native_names(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, f"SELECT e.job, AGG(sum(m.sal)) AS s FROM {J} GROUP BY 1 "
                                f"HAVING AGG(count(m.empno)) > 1 ORDER BY 1 {NATIVE}")
    assert_rows(response, [("CLERK", 11300)], backend=backend)
    assert_none(response.warnings)


@MODULE_LOOP
async def test_error_mode_refuses_a_naked_sum_under_native_names(scott: SlayerQueryEngine) -> None:
    text = f"SELECT sum(m.sal) AS naive FROM {J} WITH (native_names = TRUE, to_many_handling = 'error')"
    with pytest.raises(error(REPEATED_ROWS_ERROR)) as raised:
        await run(scott, text)
    assert_names({"error": str(raised.value)}, texts=("sum(m.sal)", "naive", "AGG(sum(m.sal))"))
    assert "_rows" not in str(raised.value)
    assert "_r1" not in str(raised.value)


# --------------------------------------------------------------------------- #
# Error mode refuses an aggregate over rows a join may have repeated
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_error_mode_refuses_a_naked_sum_over_a_join(scott: SlayerQueryEngine) -> None:
    text = f"SELECT SUM(m.sal) AS naive FROM {J} WITH (to_many_handling = 'error')"
    with pytest.MonkeyPatch.context() as patch:
        seal_database(patch)
        with pytest.raises(error(REPEATED_ROWS_ERROR)) as raised:
            await run(scott, text)
    assert_names({"error": str(raised.value)}, texts=("SUM(m.sal)", "naive", SELF_JOIN_ON, "AGG(SUM(m.sal))"))


@MODULE_LOOP
async def test_error_mode_runs_the_fix(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, f"SELECT m.job, AGG(SUM(m.sal)) AS s, MAX(m.sal) AS top FROM {J} GROUP BY m.job "
                                "ORDER BY m.job WITH (to_many_handling = 'error')")
    assert_rows(response, [("ANALYST", 6000, 3000), ("MANAGER", 8275, 2975), ("PRESIDENT", 5000, 5000)],
                backend=backend)


# --------------------------------------------------------------------------- #
# Every output format
# --------------------------------------------------------------------------- #
@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def store(backend: Backend, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[Any]:
    async with scott_engine(backend, tmp_path_factory.mktemp(f"surfaces_{backend}")) as engine:
        yield engine.storage


WARNING_TEXTS = ("SUM(m.sal)", "naive", SELF_JOIN_ON, "AGG(SUM(m.sal))")


@MODULE_LOOP
@pytest.mark.parametrize("fmt", ["json", "markdown"])
async def test_the_mcp_query_tool_carries_the_warning(store: Any, fmt: str) -> None:
    server = create_mcp_server(storage=store, _seed_help=False)
    reply = await server.call_tool(name="query", arguments={"sql": NAIVE, "format": fmt})
    text = "\n".join(block.text for block in text_blocks(reply))
    if fmt == "json":
        payload = json.loads(text)
        assert isinstance(payload, dict), text
        assert_one(payload.get("warnings"), alias="m", texts=WARNING_TEXTS)
    else:
        assert_names({"reply": text}, texts=WARNING_TEXTS)


@MODULE_LOOP
async def test_rest_carries_the_warning(store: Any) -> None:
    with TestClient(create_app(storage=store)) as client:
        response = client.post("/sql", json={"sql": NAIVE})
    assert response.status_code == 200, response.text
    assert_one(response.json().get("warnings"), alias="m", texts=WARNING_TEXTS)


# --------------------------------------------------------------------------- #
# AGG refusals: an argument with no meaning, and AGG of an aggregate under ossie
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_agg_of_an_aggregate_is_refused_under_ossie(scott: SlayerQueryEngine) -> None:
    refusal = await refused(scott, f"SELECT AGG(SUM(m.sal)) FROM {J}", MEASURE_ERROR, conformance=OSSIE)
    assert "sum(m.sal)" in refusal.construct.lower()
    assert "slayer" in str(refusal).lower()


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize(("text", "construct"), [
    ("SELECT AGG(sal + 1) FROM scott_model.emp", "sal + 1"),
    (f"SELECT AGG(m.sal) FROM {J}", "m.sal"),
    (f"SELECT AGG(AGG(SUM(m.sal))) FROM {J}", "AGG(SUM(m.sal))"),
    (f"SELECT AGG(METRIC(SUM(m.sal))) FROM {J}", "METRIC(SUM(m.sal))"),
], ids=["an expression holding no aggregate", "a field of an alias", "another agg", "metric"])
async def test_agg_with_no_meaning_stays_refused(scott: SlayerQueryEngine, text: str, construct: str,
                                                 conformance: str) -> None:
    refusal = await refused(scott, text, MEASURE_ERROR, conformance=conformance)
    assert construct.lower() in refusal.construct.lower()
