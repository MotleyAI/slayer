"""Spec: queries/joined-relations › an aggregation counts the rows of the aliases it reads once, a field of an alias is
determined by that alias, an aggregation over rows a join may have repeated is warned; queries/attribution-modes ›
error mode refuses it (semantics Axiom 16)."""

from __future__ import annotations

import json
import re
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.core.errors import SlayerError
from slayer.core.models import SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.mcp.server import create_mcp_server
from tests._dev1841_fixtures import associated_warnings
from tests._dev2501_fixtures import error, join, joined, self_join
from tests._mcp_results import text_blocks
from tests._ossie_gate_fixtures import QUERY_DS
from tests._repeated_rows import REPEATED_ROWS_ERROR, SELF_JOIN_ON, assert_names, assert_none, assert_one
from tests._slayer_sql_fixtures import MODULE_LOOP, Backend, assert_rows, result_rows, scott_engine, scott_fixtures
from tests._slayer_sql_unnest_fixtures import lists_only

backend, scott = scott_fixtures()


def _q(population: Any, **rest: Any) -> dict[str, Any]:
    return {"population": population, **rest}


def _asc(*fields: str) -> list[dict[str, str]]:
    return [{"field": f, "direction": "asc"} for f in fields]


def _rounded(rows: list[tuple[Any, ...]], places: int = 2) -> list[tuple[Any, ...]]:
    return [tuple(round(float(v), places) if isinstance(v, (int, float)) and not isinstance(v, bool) else v
                  for v in row) for row in rows]


# --------------------------------------------------------------------------- #
# An aggregation counts the rows of the aliases it reads once
# --------------------------------------------------------------------------- #
SELF_JOIN_TOTALS = [("inner", (13, 24025, 6, 19275)), ("left", (14, 29025, 6, 19275)),
                    ("right", (13, 24025, 14, 29025)), ("full", (14, 29025, 14, 29025)),
                    ("cross", (14, 29025, 14, 29025))]


@MODULE_LOOP
@pytest.mark.parametrize(("kind", "row"), SELF_JOIN_TOTALS)
async def test_a_plain_sum_beside_a_metric(scott: SlayerQueryEngine, backend: str, kind: str, row: tuple) -> None:
    plain = await scott.execute(_q(self_join(kind), metrics=["count(e.empno)", "sum(e.sal)", "count(m.empno)",
                                                             "sum(m.sal)"]))
    metrics = await scott.execute(_q(self_join(kind), metrics=["e.emp_count", "e.sum_sal", "m.emp_count",
                                                               "m.sum_sal"]))
    assert_rows(plain, [row], backend=backend)
    assert_rows(metrics, [row], backend=backend)
    assert_none(plain.warnings)


@MODULE_LOOP
async def test_grouped_by_another_aliases_field(scott: SlayerQueryEngine) -> None:
    response = await scott.execute(_q(self_join("inner"), dimensions=["e.job"], metrics=["sum(m.sal)", "avg(m.sal)"],
                                      order=_asc("e.job")))
    assert _rounded(result_rows(response)) == [("ANALYST", 2975, 2975), ("CLERK", 11300, 2825),
                                               ("MANAGER", 5000, 5000), ("SALESMAN", 2850, 2850)]


@MODULE_LOOP
async def test_joint_rows(scott: SlayerQueryEngine, backend: str) -> None:
    """The thirteen employee-manager pairs once each, the six managers once each, and the joined rows."""
    population = joined("emp", "e", join("inner", "emp", "m", on=SELF_JOIN_ON), join("cross", "dept", "d"))
    response = await scott.execute(_q(population, metrics=["sum(m.sal + 0 * e.sal)", "sum(m.sal)", "count(*)"]))
    assert_rows(response, [(43650, 19275, 52)], backend=backend)


@MODULE_LOOP
async def test_a_null_padded_combination(scott: SlayerQueryEngine, backend: str) -> None:
    """KING's combination is null-padded on ``m``: its sum is NULL and is not counted."""
    response = await scott.execute(_q(self_join("left"), metrics=["count(e.empno + m.empno)", "count(e.empno)"]))
    assert_rows(response, [(13, 14)], backend=backend)


@MODULE_LOOP
async def test_a_value_merged_from_two_aliases(scott: SlayerQueryEngine, backend: str) -> None:
    """Fourteen employee-department pairs and department 40 alone."""
    population = joined("emp", "e", join("full", "dept", "d", on="e.deptno = d.deptno"))
    response = await scott.execute(_q(population, metrics=[
        "count(coalesce(e.deptno, d.deptno))", "count_distinct(coalesce(e.deptno, d.deptno))", "count(e.empno)",
        "count(d.deptno)"]))
    assert_rows(response, [(15, 4, 14, 4)], backend=backend)


async def test_a_stored_query_changes_its_figure(backend: Backend, tmp_path: Path) -> None:
    stage = SlayerQuery.model_validate({"name": "mgr_pay", **_q(self_join("inner"), metrics=[
        {"metric": "sum(m.sal)", "alias": "pay"}])})
    async with scott_engine(backend, tmp_path) as engine:
        await engine.storage.save_dataset(SlayerDataset(name="mgr_pay", data_source=QUERY_DS, source_queries=[stage]))
        response = await engine.execute({"population": "mgr_pay", "dimensions": ["mgr_pay.pay"]})
    assert_rows(response, [(19275,)], backend=backend)


# --------------------------------------------------------------------------- #
# A field of an alias is determined by that alias
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("mode", [None, "error"])
async def test_a_metric_by_its_own_aliases_field(scott: SlayerQueryEngine, backend: str, mode: str | None) -> None:
    query = _q(self_join("inner"), dimensions=["m.job"], metrics=["m.sum_sal", "m.emp_count", "sum(m.sal)"],
               order=_asc("m.job"), **({"to_many_handling": mode} if mode else {}))
    response = await scott.execute(query)
    assert_rows(response, [("ANALYST", 6000, 2, 6000), ("MANAGER", 8275, 3, 8275), ("PRESIDENT", 5000, 1, 5000)],
                backend=backend)
    assert response.warnings == []


@MODULE_LOOP
async def test_a_metric_by_another_aliases_field_associates(scott: SlayerQueryEngine) -> None:
    response = await scott.execute(_q(self_join("inner"), dimensions=["e.job"], metrics=["m.sum_sal"]))
    assert len(response.data) == 4
    (warning,) = associated_warnings(response)
    assert "e.job" in warning.dimensions


@MODULE_LOOP
async def test_a_metric_by_another_aliases_field_is_refused_under_error(scott: SlayerQueryEngine) -> None:
    query = _q(self_join("inner"), dimensions=["e.job"], metrics=["m.sum_sal"], to_many_handling="error")
    with pytest.raises(error("AssociationError")) as raised:
        await scott.execute(query)
    assert "e.job" in str(raised.value)


# --------------------------------------------------------------------------- #
# An aggregation over rows a join may have repeated is warned
# --------------------------------------------------------------------------- #
#: The thirteen employee-manager pairs as raw rows: ``ename`` and the manager's salary.
PAIRS = {"name": "s", "population": self_join("inner"), "distinct_dimension_values": False,
         "dimensions": ["e.ename", {"field": "m.sal", "alias": "m_sal"}]}


@MODULE_LOOP
async def test_a_plain_sum_over_a_joined_stage(scott: SlayerQueryEngine, backend: str) -> None:
    response = await scott.execute([PAIRS, _q("s", metrics=["sum(s.m_sal)", "s.m.sum_sal", "count(*)"])])
    assert_rows(response, [(43650, 19275, 13)], backend=backend)
    assert_one(response.warnings, alias="m", texts=("sum(s.m_sal)", SELF_JOIN_ON, "sum(m.sal)"))


@MODULE_LOOP
async def test_through_a_further_stage_a_limit_and_a_union(scott: SlayerQueryEngine, backend: str) -> None:
    further = {"name": "t", "population": "s", "dimensions": ["s.m_sal"], "distinct_dimension_values": False,
               "limit": 100}
    union = {"name": "u", "operation": "union", "all": True, "inputs": ["t", "t"]}
    for reader, total in ((_q("t", metrics=["sum(t.m_sal)"]), 43650), (_q("u", metrics=["sum(u.m_sal)"]), 87300)):
        response = await scott.execute([PAIRS, further, union, reader])
        assert_rows(response, [(total,)], backend=backend)
        assert_one(response.warnings, alias="m", texts=(SELF_JOIN_ON,))


_ROWS = {"name": "t", "population": "s", "dimensions": ["s.m_sal"], "distinct_dimension_values": False}
_NONE = {**_ROWS, "name": "z", "filters": ["s.m_sal < 0"]}
_DISTINCT = {"name": "d", "population": "s", "dimensions": ["s.m_sal"]}
#: Every employee's salary, no join behind it: ``3000`` twice.
_PLAIN = {"name": "p", "population": "emp", "dimensions": [{"field": "emp.sal", "alias": "m_sal"}],
          "distinct_dimension_values": False}


@MODULE_LOOP
@pytest.mark.parametrize(("operation", "inputs", "total", "warned"), [
    ("intersect", ["t", "t"], 43650, True), ("except", ["t", "z"], 43650, True),
    ("intersect", ["t", "d"], 16275, False), ("except", ["d", "t"], None, False),
    ("intersect", ["t", "p"], 19275, True), ("intersect", ["p", "t"], 19275, True),
], ids=["intersect all", "except all", "intersect all with distinct rows", "except all from distinct rows",
        "intersect all with unmarked duplicates", "intersect all, the unmarked input first"])
async def test_a_set_operation_keeping_duplicates_remembers(scott: SlayerQueryEngine, backend: str, operation: str,
                                                            inputs: list, total: Any, warned: bool) -> None:
    combined = {"name": "u", "operation": operation, "all": True, "inputs": inputs}
    response = await scott.execute([PAIRS, _ROWS, _NONE, _DISTINCT, _PLAIN, combined,
                                    _q("u", metrics=["sum(u.m_sal)"])])
    assert_rows(response, [(total,)], backend=backend)
    if warned:
        assert_one(response.warnings, alias="m", texts=(SELF_JOIN_ON,))
    else:
        assert_none(response.warnings)


@MODULE_LOOP
@pytest.mark.parametrize("stage", [
    {"name": "g", "population": "s", "dimensions": ["s.m_sal"], "metrics": [{"metric": "count(*)", "alias": "n"}]},
    {"name": "g", "population": "s", "dimensions": ["s.m_sal"]},
    [{"name": "a", "population": "s", "dimensions": ["s.m_sal"], "distinct_dimension_values": False},
     {"name": "g", "operation": "union", "inputs": ["a", "a"]}],
], ids=["grouped", "distinct", "union"])
async def test_a_stage_that_forgets(scott: SlayerQueryEngine, backend: str, stage: Any) -> None:
    """The five distinct manager salaries."""
    stages = stage if isinstance(stage, list) else [stage]
    response = await scott.execute([PAIRS, *stages, _q("g", metrics=["sum(g.m_sal)"])])
    assert_rows(response, [(16275,)], backend=backend)
    assert_none(response.warnings)


@MODULE_LOOP
async def test_a_join_that_repeats_nothing_the_aggregation_reads(scott: SlayerQueryEngine, backend: str) -> None:
    """``deptno`` is ``dept``'s primary key, so the join repeats no row of ``e``."""
    stage = {"name": "s", "population": joined("emp", "e", join("inner", "dept", "d", on="e.deptno = d.deptno")),
             "distinct_dimension_values": False, "dimensions": ["e.sal", "d.deptno"]}
    response = await scott.execute([stage, _q("s", metrics=["sum(s.sal)", "sum(s.deptno)"])])
    assert_rows(response, [(29025, 310)], backend=backend)
    assert_one(response.warnings, alias="d", texts=("sum(s.deptno)", "e.deptno = d.deptno"))


def _raw(population: Any, *dimensions: Any, name: str = "s") -> dict[str, Any]:
    return {"name": name, "population": population, "distinct_dimension_values": False,
            "dimensions": list(dimensions)}


@MODULE_LOOP
async def test_either_of_two_joins_on_a_key_pins_its_row(scott: SlayerQueryEngine, backend: str) -> None:
    """``b`` and ``c`` each equal ``a``'s primary key: either alone matches one row of ``a``."""
    stage = _raw(joined("emp", "a", join("inner", "emp", "b", on="a.empno = b.empno"),
                        join("inner", "emp", "c", on="a.empno = c.empno")), "b.sal")
    response = await scott.execute([stage, _q("s", metrics=["sum(s.sal)"])])
    assert_rows(response, [(29025,)], backend=backend)
    assert_none(response.warnings)


@MODULE_LOOP
async def test_a_one_row_stage_repeats_no_row_of_the_other_alias(scott: SlayerQueryEngine, backend: str) -> None:
    stage = _raw(joined("emp", "e", join("cross", "t", "t")), "e.sal", "t.lo")
    quiet = await scott.execute([LOWEST, stage, _q("s", metrics=["sum(s.sal)"])])
    assert_rows(quiet, [(29025,)], backend=backend)
    assert_none(quiet.warnings)
    warned = await scott.execute([LOWEST, stage, _q("s", metrics=["sum(s.lo)"])])
    assert_rows(warned, [(11200,)], backend=backend)
    assert_one(warned.warnings, alias="t", texts=("sum(s.lo)",))


@MODULE_LOOP
async def test_a_null_safe_join_on_a_null_padded_key_may_repeat(scott: SlayerQueryEngine, backend: str) -> None:
    """Every department is null-padded on ``b``, so ``KING`` (no manager) matches all four."""
    stage = _raw(joined("dept", "x", join("left", "emp", "b", on="x.deptno = b.empno"),
                        join("inner", "emp", "c", on="b.empno is not distinct from c.mgr")), "c.sal")
    response = await scott.execute([stage, _q("s", metrics=["sum(s.sal)", "count(*)"])])
    assert_rows(response, [(20000, 4)], backend=backend)
    assert_one(response.warnings, alias="c", texts=("sum(s.sal)",))


@MODULE_LOOP
@pytest.mark.parametrize(("stages", "metric", "total", "wrong"), [
    ([PAIRS, _raw("s", {"field": "2 * s.m_sal", "alias": "twice"}, name="k")], "sum(k.twice)", 87300, "sum(m.sal)"),
    ([_raw(joined("emp", "e", join("inner", "dept", "d", on="e.deptno = d.deptno")), "e.sal", "d.deptno", name="k")],
     "sum(k.sal + k.deptno)", 29335, "d.deptno)"),
], ids=["a column computed over a stage", "beside a column the join does not repeat"])
async def test_the_fix_spells_only_an_aggregation_the_relation_can_read(
        scott: SlayerQueryEngine, backend: str, stages: list, metric: str, total: int, wrong: str) -> None:
    response = await scott.execute([*stages, _q("k", metrics=[metric])])
    assert_rows(response, [(total,)], backend=backend)
    fix = assert_one(response.warnings, texts=(metric,)).fix
    assert wrong not in fix, fix
    assert "the same aggregation" in fix, fix


#: The six managers' own rows, as ``m_sal``.
MANAGERS = {"name": "own", "population": "emp", "distinct_dimension_values": False,
            "dimensions": [{"field": "emp.sal", "alias": "m_sal"}],
            "filter": ["emp.empno IN (7566, 7698, 7782, 7788, 7839, 7902)"]}
SILENT = ["min({c})", "max({c})", "count_distinct({c})", "count_distinct_approx({c})", "sum_distinct({c})",
          "avg_distinct({c})", "first({c}, {c})", "last({c}, {c})", "collect({c})"]


@MODULE_LOOP
@pytest.mark.parametrize("call", SILENT, ids=[c.split("(")[0] for c in SILENT])
async def test_an_aggregation_a_repeated_row_cannot_change(scott: SlayerQueryEngine, backend: str, call: str) -> None:
    if call.startswith("collect"):
        lists_only(backend)
    response = await scott.execute([PAIRS, _q("s", metrics=[call.format(c="s.m_sal")])])
    own = await scott.execute([MANAGERS, _q("own", metrics=[call.format(c="own.m_sal")])])
    assert result_rows(response) == result_rows(own)
    assert_none(response.warnings)


@MODULE_LOOP
async def test_array_agg_keeps_the_repeated_rows_and_warns(scott: SlayerQueryEngine, backend: str) -> None:
    lists_only(backend)
    response = await scott.execute([PAIRS, _q("s", metrics=["array_agg(s.m_sal)"])])
    ((values,),) = result_rows(response)
    assert len(list(values)) == 13
    assert_one(response.warnings, alias="m", texts=("array_agg(s.m_sal)",))


async def test_a_stored_query_backed_dataset_forgets(backend: Backend, tmp_path: Path) -> None:
    stage = SlayerQuery.model_validate({**PAIRS, "name": "pairs"})
    async with scott_engine(backend, tmp_path) as engine:
        await engine.storage.save_dataset(SlayerDataset(name="pairs", data_source=QUERY_DS, source_queries=[stage]))
        response = await engine.execute(_q("pairs", metrics=["sum(pairs.m_sal)"]))
    assert_rows(response, [(43650,)], backend=backend)
    assert_none(response.warnings)


@MODULE_LOOP
async def test_count_star_over_a_joined_stage_is_silent(scott: SlayerQueryEngine, backend: str) -> None:
    response = await scott.execute([PAIRS, _q("s", metrics=["count(*)"])])
    assert_rows(response, [(13,)], backend=backend)
    assert_none(response.warnings)


# --------------------------------------------------------------------------- #
# A filter comparing an aggregation counted on another dataset's rows with a one-row stage's value
# --------------------------------------------------------------------------- #
#: The lowest salary, as a one-row stage.
LOWEST = {"name": "t", "population": "emp", "metrics": [{"metric": "min(emp.sal)", "alias": "lo"}]}
OVER_A_ONE_ROW_STAGE = {
    "a related dataset's sum, grouped": (
        _q("dept", dimensions=["dept.dname"], metrics=[{"metric": "sum(emp.sal)", "alias": "s"}],
           filters=["sum(emp.sal) > t.lo"], order=_asc("dept.dname")),
        [("ACCOUNTING", 8750), ("RESEARCH", 10875), ("SALES", 9400)]),
    "a related dataset's sum, ungrouped": (
        _q("dept", metrics=[{"metric": "sum(emp.sal)", "alias": "s"}], filters=["sum(emp.sal) > t.lo"]),
        [(29025,)]),
    "an alias's aggregation by another alias": (
        _q(self_join("inner"), dimensions=["e.job"], metrics=[{"metric": "max(m.sal)", "alias": "s"}],
           filters=["max(m.sal) > t.lo"], order=_asc("e.job")),
        [("ANALYST", 2975), ("CLERK", 3000), ("MANAGER", 5000), ("SALESMAN", 2850)]),
    "an alias's aggregation by its own field": (
        _q(self_join("inner"), dimensions=["m.job"], metrics=[{"metric": "max(m.sal)", "alias": "s"}],
           filters=["max(m.sal) > t.lo"], order=_asc("m.job")),
        [("ANALYST", 3000), ("MANAGER", 2975), ("PRESIDENT", 5000)]),
    "an alias's metric": (
        _q(self_join("inner"), dimensions=["e.job"], metrics=[{"metric": "m.sum_sal", "alias": "s"}],
           filters=["m.sum_sal > t.lo"], order=_asc("e.job")),
        [("ANALYST", 2975), ("CLERK", 11300), ("MANAGER", 5000), ("SALESMAN", 2850)]),
    "an alias's field": (
        _q(self_join("inner"), metrics=[{"metric": "count(*)", "alias": "n"}], filters=["m.sal > t.lo + 2200"]),
        [(3,)]),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(OVER_A_ONE_ROW_STAGE))
async def test_a_filter_reads_a_one_row_stage_beside_an_aggregation_counted_elsewhere(
        scott: SlayerQueryEngine, backend: str, name: str) -> None:
    query, rows = OVER_A_ONE_ROW_STAGE[name]
    assert_rows(await scott.execute([LOWEST, query]), rows, backend=backend)


@MODULE_LOOP
async def test_a_warning_names_a_hidden_aggregation_by_its_alias(scott: SlayerQueryEngine) -> None:
    """The filter's own aggregation is hidden: its warning names it as the query wrote it."""
    response = await scott.execute(_q(self_join("inner"), dimensions=["e.job"],
                                      metrics=[{"metric": "max(m.sal)", "alias": "s"}], filters=["max(m.sal) > e.sal"]))
    text = " ".join(w.human_message() for w in response.warnings)
    assert "__slayer" not in text, text
    assert "m.sal_max" in text, text


# --------------------------------------------------------------------------- #
# Error mode refuses an aggregation over rows a join may have repeated
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_error_mode_refuses_a_query_object_over_a_joined_stage(scott: SlayerQueryEngine) -> None:
    queries = [PAIRS, _q("s", metrics=["sum(s.m_sal)"], to_many_handling="error")]
    with pytest.raises(error(REPEATED_ROWS_ERROR)) as raised:
        await scott.execute(queries)
    assert_names({"error": str(raised.value)}, texts=("sum(s.m_sal)", SELF_JOIN_ON))
    assert re.search(r"\bm\b", str(raised.value).replace(SELF_JOIN_ON, "")), str(raised.value)


@MODULE_LOOP
async def test_error_mode_runs_an_aggregation_the_warning_skips(scott: SlayerQueryEngine, backend: str) -> None:
    response = await scott.execute([PAIRS, _q("s", metrics=["max(s.m_sal)", "count(*)"], to_many_handling="error")])
    assert_rows(response, [(5000, 13)], backend=backend)


def test_the_refusal_is_a_slayer_error() -> None:
    assert issubclass(error(REPEATED_ROWS_ERROR), SlayerError)


# --------------------------------------------------------------------------- #
# The warning on every surface
# --------------------------------------------------------------------------- #
STAGED = [PAIRS, _q("s", metrics=["sum(s.m_sal)"])]


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def store(backend: Backend, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[Any]:
    async with scott_engine(backend, tmp_path_factory.mktemp(f"surfaces_{backend}")) as engine:
        yield engine.storage


@MODULE_LOOP
@pytest.mark.parametrize("fmt", ["json", "markdown"])
async def test_the_mcp_query_tool_carries_the_warning(store: Any, fmt: str) -> None:
    server = create_mcp_server(storage=store, _seed_help=False)
    reply = await server.call_tool(name="query", arguments={"query": STAGED, "format": fmt})
    text = "\n".join(block.text for block in text_blocks(reply))
    assert "43650" in text.replace(",", "")
    if fmt == "json":
        payload = json.loads(text)
        assert isinstance(payload, dict), text
        assert_one(payload.get("warnings"), alias="m", texts=("sum(s.m_sal)", SELF_JOIN_ON))
    else:
        assert_names({"reply": text}, texts=("sum(s.m_sal)", SELF_JOIN_ON))


@MODULE_LOOP
async def test_rest_carries_the_warning(store: Any) -> None:
    with TestClient(create_app(storage=store)) as client:
        response = client.post("/query", json={"queries": STAGED})
    assert response.status_code == 200, response.text
    assert_one(response.json().get("warnings"), alias="m", texts=("sum(s.m_sal)", SELF_JOIN_ON))
