"""The converter keeps what a statement writes: aliases, stage names, order entries and filter conjuncts."""

from __future__ import annotations

import pytest

from slayer.engine.query_engine import SlayerQueryEngine
from tests._slayer_sql_fixtures import MODULE_LOOP, assert_rows, converted, run, scott_fixtures

backend, scott = scott_fixtures()


def _aliases(query: dict) -> list[str]:
    entries = [*query.get("dimensions", []), *query.get("time_dimensions", []), *query.get("metrics", [])]
    return [e["alias"] for e in entries if isinstance(e, dict) and "alias" in e]


@MODULE_LOOP
async def test_aliases_only_where_written(scott: SlayerQueryEngine) -> None:
    [query] = await converted(scott, "SELECT emp.deptno, date_trunc('year', emp.hiredate), sum(emp.sal) AS s "
                                     "FROM scott_model.emp GROUP BY 1, 2")
    assert query["dimensions"] == ["emp.deptno"]
    assert "alias" not in query["time_dimensions"][0]
    assert _aliases(query) == ["s"]


@MODULE_LOOP
async def test_an_alias_is_synthesised_only_on_a_result_key_collision(scott: SlayerQueryEngine, backend: str) -> None:
    text = "SELECT emp.deptno, emp.deptno FROM scott_model.emp WHERE emp.deptno = 10"
    [query] = await converted(scott, text)
    fields = [d if isinstance(d, str) else d["field"] for d in query["dimensions"]]
    assert fields == ["emp.deptno", "emp.deptno"]
    assert _aliases(query) == []
    response = await run(scott, text)
    assert response.columns == ["deptno", "deptno_1"]
    assert_rows(response, [(10, 10), (10, 10), (10, 10)], backend=backend)


@MODULE_LOOP
async def test_two_different_items_sharing_an_alias_get_a_synthesised_one(scott: SlayerQueryEngine,
                                                                          backend: str) -> None:
    text = "SELECT emp.deptno AS d, emp.empno AS d FROM scott_model.emp WHERE emp.empno = 7782"
    [query] = await converted(scott, text)
    aliases = _aliases(query)
    assert aliases[0] == "d"
    assert len(set(a.casefold() for a in aliases)) == 2
    assert_rows(await run(scott, text), [(10, 7782)], backend=backend)


@pytest.mark.parametrize(("text", "want"), [
    ("SELECT emp.deptno WITH (label = 'a'), emp.deptno FROM scott_model.emp WHERE emp.empno = 7782", [(10, 10)]),
    ("SELECT emp.empno AS deptno, emp.deptno FROM scott_model.emp WHERE emp.empno = 7782", [(7782, 10)]),
    ("SELECT emp.deptno, emp.empno AS deptno FROM scott_model.emp WHERE emp.empno = 7782", [(10, 7782)]),
    ("SELECT sum(emp.sal) WITH (label = 'a'), sum(emp.sal) FROM scott_model.emp WHERE emp.empno = 7782",
     [(2450.0, 2450.0)]),
])
@MODULE_LOOP
async def test_items_sharing_a_result_name_run(scott: SlayerQueryEngine, backend: str, text: str,
                                              want: list[tuple]) -> None:
    assert_rows(await run(scott, text), want, backend=backend)


@MODULE_LOOP
async def test_no_converted_query_carries_a_synthetic_alias(scott: SlayerQueryEngine) -> None:
    queries = await converted(scott, "WITH s AS (SELECT emp.deptno, sum(emp.sal) AS t FROM scott_model.emp GROUP BY 1) "
                                     "SELECT s.deptno, max(s.t) AS m FROM s GROUP BY 1 ORDER BY 2 DESC")
    assert not [a for q in queries for a in _aliases(q) if a.startswith("_")]
    assert queries[-1]["order"][0]["field"] == "m"


@MODULE_LOOP
async def test_a_stage_takes_its_ctes_name(scott: SlayerQueryEngine, backend: str) -> None:
    text = ("WITH totals AS (SELECT emp.deptno, sum(emp.sal) AS t FROM scott_model.emp GROUP BY 1) "
            "SELECT max(totals.t) AS m FROM totals")
    *stages, _final = await converted(scott, text)
    assert [s["name"] for s in stages] == ["totals"]
    assert_rows(await run(scott, text), [(10875,)], backend=backend)


@MODULE_LOOP
async def test_a_field_only_cte_is_a_stage(scott: SlayerQueryEngine, backend: str) -> None:
    text = ("WITH s AS (SELECT emp.deptno, emp.sal FROM scott_model.emp) SELECT s.deptno, sum(s.sal) AS t FROM s "
            "GROUP BY 1 ORDER BY 1")
    *stages, _final = await converted(scott, text)
    assert [s["name"] for s in stages] == ["s"]
    assert_rows(await run(scott, text), [(10, 8750), (20, 10875), (30, 9400)], backend=backend)


@MODULE_LOOP
async def test_stages_are_emitted_once_in_with_order_read_or_not(scott: SlayerQueryEngine) -> None:
    *stages, _final = await converted(scott, (
        "WITH a AS (SELECT emp.deptno, sum(emp.sal) AS t FROM scott_model.emp GROUP BY 1), "
        "unread AS (SELECT DISTINCT emp.job FROM scott_model.emp), b AS (SELECT a.deptno FROM a WHERE a.t > 9000) "
        "SELECT b.deptno FROM b ORDER BY 1"))
    assert [s["name"] for s in stages] == ["a", "unread", "b"]


@MODULE_LOOP
async def test_a_cte_carrying_a_measure_still_composes(scott: SlayerQueryEngine, backend: str) -> None:
    text = "WITH s AS (SELECT deptno, sum_sal FROM scott_model.emp) SELECT deptno, AGG(sum_sal) AS t FROM s GROUP BY 1"
    assert len(await converted(scott, text)) == 1
    assert_rows(await run(scott, text), [(10, 8750), (20, 10875), (30, 9400)], backend=backend, ordered=False)


@MODULE_LOOP
@pytest.mark.parametrize(("order", "field"), [
    ("ORDER BY d", "d"), ("ORDER BY 1", "d"), ("ORDER BY emp.job", "emp.job"), ("ORDER BY 2", "emp.job"),
    ("ORDER BY sum(emp.sal)", "sum(emp.sal)"),
], ids=["alias", "aliased ordinal", "native text", "unaliased ordinal", "an unselected expression"])
async def test_an_order_entry_keeps_the_written_field(scott: SlayerQueryEngine, order: str, field: str) -> None:
    [query] = await converted(scott, f"SELECT emp.deptno AS d, emp.job, AGG(emp.emp_count) AS n FROM scott_model.emp "
                                     f"GROUP BY 1, 2 {order}")
    assert query["order"][0]["field"] == field


@MODULE_LOOP
async def test_one_filter_entry_per_conjunct(scott: SlayerQueryEngine) -> None:
    [query] = await converted(scott, "SELECT emp.deptno, sum(emp.sal) AS s FROM scott_model.emp "
                                     "WHERE emp.job <> 'CLERK' AND (emp.sal > 1000 OR emp.comm > 0) GROUP BY 1 "
                                     "HAVING sum(emp.sal) > 5000 AND AGG(emp.emp_count) > 1")
    assert len(query["filters"]) == 4


@MODULE_LOOP
async def test_an_expression_of_a_grouping_key_is_a_metric(scott: SlayerQueryEngine) -> None:
    [query] = await converted(scott, "SELECT deptno, deptno + 1 AS n FROM scott_model.emp GROUP BY 1")
    assert (query["dimensions"], query["metrics"]) == (["emp.deptno"], [{"metric": "emp.deptno + 1", "alias": "n"}])


@MODULE_LOOP
async def test_a_root_less_literal_grouping_key_is_a_dimension(scott: SlayerQueryEngine) -> None:
    [query] = await converted(scott, "SELECT 'all' AS k, sum(emp.sal, partition_by=[]) AS v GROUP BY 1")
    assert query["dimensions"] == [{"field": "'all'", "alias": "k"}]
