"""Spec: queries/joined-relations › a measure past an alias counts the rows its alias reaches, and queries/multi-stage
› a raw-row stage carries it (semantics Axiom 16), on SQLite and DuckDB."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio

from slayer.core.policy import ColumnFilterRuleset, SessionPolicy
from slayer.core.warnings import ReadPathChangedWarning
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._dev2501_fixtures import DUP, IDS, dept_emp, extra_datasets, join, joined, self_join
from tests._slayer_sql_fixtures import MODULE_LOOP, Backend, assert_rows, converted, run, scott_engine, scott_fixtures

backend, scott = scott_fixtures()

SMITH = "e.mgr = m.empno AND e.ename = 'SMITH'"
DEPT_COUNT = "m.emp_to_dept.dept_count"
#: The saved metric and the same aggregation written by hand.
BOTH = [DEPT_COUNT, "count(m.emp_to_dept.deptno)"]
#: Written by no one, so never announced.
RESTRICTION_KINDS = {"associated", "semi_join_pushed", "broadcast"}

#: Raw rows of ``emp x`` joined to ``dept d``: all fourteen employees.
S1 = {"name": "s1", "population": joined("emp", "x", join("inner", "dept", "d", on="x.deptno = d.deptno")),
      "dimensions": ["x.empno"], "distinct_dimension_values": False}
DEPT_N = [{"dataset": "emp", "metrics": [{"name": "dept_n", "expression": "count(dept.deptno)"},
                                         {"name": "max_dname", "expression": "max(dept.dname)"}]}]
#: ``BOTH``, and a metric of the alias whose own definition reads past it.
EVERY = [*BOTH, "m.dept_n"]
EVERY_IDS = ["saved", "written by hand", "defined past the alias"]
STATEMENT = ("SELECT {select}AGG(m.rev) FROM scott_model.emp e JOIN (SELECT x.empno, x.sum_sal AS rev "
             "FROM scott_model.emp x JOIN scott_model.dept d ON x.deptno = d.deptno) m ON e.mgr = m.empno{rest}")


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def wide(backend: Backend, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    """The scott engine plus the keyless ``dup`` and ``ids``."""
    async with scott_engine(backend, tmp_path_factory.mktemp(f"past_{backend}"), tables=[DUP, IDS],
                            datasets=extra_datasets()) as engine:
        yield engine


def _self(on: str = "e.mgr = m.empno", kind: str = "inner") -> dict[str, Any]:
    return joined("emp", "e", join(kind, "emp", "m", on=on))


def _stage_join(on: str = "e.mgr = m.empno") -> dict[str, Any]:
    return joined("emp", "e", join("inner", "s1", "m", on=on))


def _asc(field: str) -> list[dict[str, str]]:
    return [{"field": field, "direction": "asc"}]


def _unnoticed(response: SlayerResponse) -> SlayerResponse:
    assert not [w for w in response.warnings or [] if isinstance(w, ReadPathChangedWarning)], response.warnings
    return response


async def _run(engine: SlayerQueryEngine, query: Any) -> SlayerResponse:
    return _unnoticed(await engine.execute(query))


def _associated(response: SlayerResponse) -> list[list[str]]:
    return [w.dimensions for w in response.warnings or [] if w.kind == "associated"]


def _unwarned(response: SlayerResponse) -> bool:
    return not [w for w in response.warnings or [] if w.kind in RESTRICTION_KINDS]


# --------------------------------------------------------------------------- #
# The restriction
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize(("on", "row"), [("e.mgr = m.empno", (3, 3)), (SMITH, (1, 1))],
                         ids=["the managers' departments", "a condition in the join"])
async def test_a_stored_relationship_past_an_alias(scott: SlayerQueryEngine, backend: str, on: str,
                                                   row: tuple) -> None:
    response = await _run(scott, {"population": _self(on), "metrics": BOTH})
    assert_rows(response, [row], backend=backend)
    assert _unwarned(response), response.warnings


@MODULE_LOOP
@pytest.mark.parametrize(("on", "row"), [("e.mgr = m.empno", (19275, 6, 19275, 3)), (SMITH, (3000, 1, 3000, 1))],
                         ids=["the managers", "a condition in the join"])
async def test_a_stage_operand_that_itself_joins(scott: SlayerQueryEngine, backend: str, on: str, row: tuple) -> None:
    metrics = ["m.x.sum_sal", "m.x.emp_count", "sum(m.x.sal)", "m.d.dept_count"]
    response = await _run(scott, [S1, {"population": _stage_join(on), "metrics": metrics}])
    assert_rows(response, [row], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("metric", EVERY, ids=EVERY_IDS)
async def test_grouped_by_another_aliass_field(scott: SlayerQueryEngine, backend: str, metric: str) -> None:
    """Each job's employees' managers' departments."""
    response = await _run(scott, {"population": _self(), "dimensions": ["e.job"], "metrics": [metric],
                                  "order": _asc("e.job"), "extensions": DEPT_N})
    assert_rows(response, [("ANALYST", 1), ("CLERK", 3), ("MANAGER", 1), ("SALESMAN", 1)], backend=backend)
    assert _associated(response) == [["e.job"]]


@MODULE_LOOP
async def test_a_stage_operand_grouped_by_another_aliass_field(scott: SlayerQueryEngine, backend: str) -> None:
    query = {"population": _stage_join(), "dimensions": ["e.job"], "metrics": ["m.x.sum_sal", "m.x.emp_count"],
             "order": _asc("e.job")}
    assert_rows(await _run(scott, [S1, query]), [("ANALYST", 2975, 1), ("CLERK", 11300, 4), ("MANAGER", 5000, 1),
                                                 ("SALESMAN", 2850, 1)], backend=backend)


@MODULE_LOOP
async def test_a_stage_operand_filtered_on_another_alias(scott: SlayerQueryEngine, backend: str) -> None:
    query = {"population": _stage_join(), "metrics": ["m.x.sum_sal", "m.x.emp_count"], "filters": ["e.job = 'CLERK'"]}
    assert_rows(await _run(scott, [S1, query]), [(11300, 4)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize(("filters", "count"), [(["e.ename = 'SMITH'"], 1), (["e.deptno = 30", "e.sal > 2900"], 0)],
                         ids=["one filter", "two filters no row passes together"])
async def test_filters_on_another_alias_restrict_jointly(scott: SlayerQueryEngine, backend: str, filters: list[str],
                                                         count: int) -> None:
    response = await _run(scott, {"population": _self(), "metrics": BOTH, "filters": filters})
    assert_rows(response, [(count, count)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize(("on", "condition", "count"), [("e.mgr = m.empno", "m.job = 'CLERK'", 0),
                                                        (SMITH, "m.sal > 1000", 1)],
                         ids=["no clerk manages", "only SMITH's manager is reached"])
async def test_a_filter_on_the_aliass_own_field_keeps_only_the_rows_it_reaches(
        scott: SlayerQueryEngine, backend: str, on: str, condition: str, count: int) -> None:
    """Departments 10, 20 and 30 each have a clerk and an employee paid over 1000."""
    response = await _run(scott, {"population": _self(on), "metrics": BOTH, "filters": [condition]})
    assert_rows(response, [(count, count)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize(("filters", "row"), [(["d.dname = 'SALES'"], (1, 1)), ([], (3, 4))],
                         ids=["filtered", "unfiltered"])
async def test_a_plain_stages_relationship_past_its_alias(scott: SlayerQueryEngine, backend: str, filters: list[str],
                                                          row: tuple) -> None:
    clerks = {"name": "s", "population": "emp", "dimensions": ["emp.empno", "emp.deptno"],
              "distinct_dimension_values": False, "filters": ["emp.job = 'CLERK'"]}
    query = {"population": joined("s", "x", join("inner", "dept", "d", on="x.deptno = d.deptno")),
             "metrics": ["x.dept.dept_count", "x.emp_count"], "filters": filters}
    assert_rows(await _run(scott, [clerks, query]), [row], backend=backend)


# --------------------------------------------------------------------------- #
# Outer joins
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_null_padded_alias_reaches_nothing(scott: SlayerQueryEngine, backend: str) -> None:
    """KING has no manager."""
    response = await _run(scott, {"population": self_join("left"), "dimensions": ["e.job"], "metrics": [DEPT_COUNT],
                                  "order": _asc("e.job")})
    assert_rows(response, [("ANALYST", 1), ("CLERK", 3), ("MANAGER", 1), ("PRESIDENT", 0), ("SALESMAN", 1)],
                backend=backend)


@MODULE_LOOP
async def test_a_left_join_padded_by_its_condition(scott: SlayerQueryEngine, backend: str) -> None:
    """The clerks' managers: CLARK; FORD and SCOTT; BLAKE."""
    population = dept_emp("left", on="e.deptno = d.deptno AND e.job = 'CLERK'")
    response = await _run(scott, {"population": population, "dimensions": ["d.dname"],
                                  "metrics": ["e.emp_to_manager.emp_count"], "order": _asc("d.dname")})
    assert_rows(response, [("ACCOUNTING", 1), ("OPERATIONS", 0), ("RESEARCH", 2), ("SALES", 1)], backend=backend)


@MODULE_LOOP
async def test_a_full_join(scott: SlayerQueryEngine, backend: str) -> None:
    """Department 40 is a row of ``d`` no row of ``e`` reaches."""
    population = joined("emp", "e", join("full", "dept", "d", on="e.deptno = d.deptno"))
    response = await _run(scott, {"population": population, "metrics": ["e.emp_to_dept.dept_count", "d.dept_count"]})
    assert_rows(response, [(3, 4)], backend=backend)


# --------------------------------------------------------------------------- #
# Other homes past an alias
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize(("on", "row"), [("e.mgr = m.empno", (3, "SALES")), (SMITH, (1, "RESEARCH"))],
                         ids=["the managers", "a condition in the join"])
async def test_a_metric_whose_definition_reads_another_dataset(scott: SlayerQueryEngine, backend: str, on: str,
                                                               row: tuple) -> None:
    response = await _run(scott, {"population": _self(on), "metrics": ["m.dept_n", "m.max_dname"],
                                  "extensions": DEPT_N})
    assert_rows(response, [row], backend=backend)


@MODULE_LOOP
async def test_a_relationship_walked_backwards_past_an_alias(scott: SlayerQueryEngine, backend: str) -> None:
    """KING's department is the only one the join reaches; it has three employees."""
    population = dept_emp("inner", on="e.deptno = d.deptno AND e.job = 'PRESIDENT'")
    metrics = ["d.emp.emp_count", "count(d.emp.empno)", "d.emp.sum_sal", "d.dept_count"]
    assert_rows(await _run(scott, {"population": population, "metrics": metrics}), [(3, 3, 8750, 1)],
                backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize(("on", "count"), [("e.id = m.k", 2), ("e.id = m.k AND e.id = 2", 0)],
                         ids=["two equal rows each once", "a condition in the join"])
async def test_a_keyless_carried_alias(wide: SlayerQueryEngine, backend: str, on: str, count: int) -> None:
    stage = {"name": "t", "population": joined("dup", "x", join("inner", "ids", "i", on="i.id = x.k")),
             "dimensions": ["x.k"], "distinct_dimension_values": False}
    query = {"population": joined("ids", "e", join("inner", "t", "m", on=on)), "metrics": ["m.x.n"]}
    assert_rows(await _run(wide, [stage, query]), [(count,)], backend=backend)


async def test_under_a_row_level_policy(backend: Backend, tmp_path: Path) -> None:
    policy = SessionPolicy(ruleset=ColumnFilterRuleset(column="deptno", value=20))
    async with scott_engine(backend, tmp_path, policy=policy) as engine:
        response = await _run(engine, {"population": self_join("left"),
                                       "metrics": ["e.emp_to_dept.dept_count", DEPT_COUNT]})
    assert_rows(response, [(1, 1)], backend=backend)


# --------------------------------------------------------------------------- #
# Attribution, association and modes
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("mode", [{}, {"to_many_handling": "error"}], ids=["default", "error"])
async def test_attributed_by_a_field_on_its_own_path(scott: SlayerQueryEngine, backend: str,
                                                     mode: dict[str, str]) -> None:
    response = await _run(scott, {"population": _self(), "dimensions": ["m.emp_to_dept.dname"],
                                  "metrics": [DEPT_COUNT], "order": _asc("m.emp_to_dept.dname"), **mode})
    assert_rows(response, [("ACCOUNTING", 1), ("RESEARCH", 1), ("SALES", 1)], backend=backend)
    assert _unwarned(response), response.warnings


@MODULE_LOOP
async def test_associated_by_its_aliass_own_field(scott: SlayerQueryEngine, backend: str) -> None:
    response = await _run(scott, {"population": _self(), "dimensions": ["m.job"], "metrics": [DEPT_COUNT],
                                  "order": _asc("m.job")})
    assert_rows(response, [("ANALYST", 1), ("MANAGER", 3), ("PRESIDENT", 1)], backend=backend)
    assert _associated(response) == [["m.job"]]


@MODULE_LOOP
async def test_ungrouped_under_the_error_mode(scott: SlayerQueryEngine, backend: str) -> None:
    response = await _run(scott, {"population": _self(), "metrics": [DEPT_COUNT], "to_many_handling": "error"})
    assert_rows(response, [(3,)], backend=backend)
    assert _unwarned(response), response.warnings


# --------------------------------------------------------------------------- #
# Every position
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("metric", EVERY, ids=EVERY_IDS)
async def test_as_a_filter(scott: SlayerQueryEngine, backend: str, metric: str) -> None:
    response = await _run(scott, {"population": _self(), "dimensions": ["e.job"], "metrics": [metric],
                                  "filters": [f"{metric} > 1"], "extensions": DEPT_N})
    assert_rows(response, [("CLERK", 3)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("metric", EVERY, ids=EVERY_IDS)
async def test_as_an_order_key(scott: SlayerQueryEngine, backend: str, metric: str) -> None:
    response = await _run(scott, {"population": _self(), "dimensions": ["e.job"], "metrics": [metric],
                                  "order": [{"field": metric, "direction": "desc"}], "limit": 1,
                                  "extensions": DEPT_N})
    assert_rows(response, [("CLERK", 3)], backend=backend)


@MODULE_LOOP
async def test_re_aggregated_over_the_cells_of_another_aliass_field(scott: SlayerQueryEngine, backend: str) -> None:
    """The greatest and the total of the cells 1, 3, 1, 1: written by hand, and the saved metric through a stage."""
    cells = "count(m.emp_to_dept.deptno, partition_by=[e.job])"
    by_hand = await _run(scott, {"population": _self(), "metrics": [f"max({cells})", f"sum({cells})"]})
    assert_rows(by_hand, [(3, 6)], backend=backend)
    stage = {"name": "s", "population": _self(), "dimensions": ["e.job"],
             "metrics": [{"metric": DEPT_COUNT, "alias": "c"}]}
    saved = await _run(scott, [stage, {"population": "s", "metrics": ["max(s.c)", "sum(s.c)"]}])
    assert_rows(saved, [(3, 6)], backend=backend)


# --------------------------------------------------------------------------- #
# A statement and its query objects
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize(("select", "rest", "rows"), [
    ("", "", [(19275,)]),
    ("", " AND e.ename = 'SMITH'", [(3000,)]),
    ("e.job, ", " GROUP BY e.job", [("ANALYST", 2975), ("CLERK", 11300), ("MANAGER", 5000), ("SALESMAN", 2850)]),
], ids=["ungrouped", "a condition in the outer ON", "grouped"])
async def test_a_statement_and_its_query_objects_agree(scott: SlayerQueryEngine, backend: str, select: str,
                                                       rest: str, rows: list[tuple]) -> None:
    text = STATEMENT.format(select=select, rest=rest)
    assert_rows(_unnoticed(await run(scott, text)), rows, backend=backend, ordered=False)
    assert_rows(await _run(scott, await converted(scott, text)), rows, backend=backend, ordered=False)


# --------------------------------------------------------------------------- #
# Through raw-row stages
# --------------------------------------------------------------------------- #
def _raw(name: str, population: Any, dimension: str, *filters: str) -> dict[str, Any]:
    return {"name": name, "population": population, "dimensions": [dimension], "distinct_dimension_values": False,
            "filters": list(filters)}


@MODULE_LOOP
async def test_a_stored_relationship_past_a_carried_alias(scott: SlayerQueryEngine, backend: str) -> None:
    stage = _raw("s2", self_join("inner"), "e.ename", "e.ename = 'SMITH'")
    response = await _run(scott, [stage, {"population": "s2", "metrics": ["s2.m.emp_to_dept.dept_count",
                                                                         "s2.m.emp_count"]}])
    assert_rows(response, [(1, 1)], backend=backend)


@MODULE_LOOP
async def test_a_relationship_walked_backwards_past_a_carried_alias(scott: SlayerQueryEngine, backend: str) -> None:
    stage = _raw("s2", dept_emp("inner", on="e.deptno = d.deptno AND e.job = 'PRESIDENT'"), "e.ename")
    response = await _run(scott, [stage, {"population": "s2", "metrics": ["s2.d.emp.emp_count", "s2.d.dept_count"]}])
    assert_rows(response, [(3, 1)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize(("filters", "total"), [((), 19275), (("e.ename = 'SMITH'",), 3000)],
                         ids=["unfiltered", "filtered"])
async def test_a_carried_alias_past_a_carried_alias(scott: SlayerQueryEngine, backend: str, filters: tuple[str, ...],
                                                    total: int) -> None:
    stages = [S1, _raw("s2", _stage_join(), "e.ename", *filters)]
    response = await _run(scott, [*stages, {"population": "s2", "metrics": ["s2.m.x.sum_sal"]}])
    assert_rows(response, [(total,)], backend=backend)


@MODULE_LOOP
async def test_through_a_further_raw_row_stage(scott: SlayerQueryEngine, backend: str) -> None:
    stages = [S1, _raw("s2", _stage_join(), "e.ename"), _raw("s3", "s2", "s2.ename", "s2.ename = 'SMITH'")]
    response = await _run(scott, [*stages, {"population": "s3", "metrics": ["s3.m.x.sum_sal", "s3.m.x.emp_count"]}])
    assert_rows(response, [(3000, 1)], backend=backend)
