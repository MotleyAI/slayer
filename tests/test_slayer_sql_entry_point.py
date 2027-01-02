"""Spec: lang/entry-point › ``execute_slayer_sql`` and its twin run a statement as the native query it converts to."""

from __future__ import annotations

import asyncio
import inspect
from pathlib import Path

import pytest

from slayer.core.errors import SlayerError, UnknownConformanceError
from slayer.core.policy import ColumnFilterRuleset, SessionPolicy
from slayer.engine.query_engine import SlayerQueryEngine
from tests._slayer_sql_fixtures import Backend
from tests._slayer_sql_fixtures import (
    BASE_ERROR, COLUMN_ERROR, MEASURE_ERROR, MODULE_LOOP, OSSIE_L2_ERROR, RELATION_ERROR, SYNTAX_ERROR,
    UNSUPPORTED_ERROR, assert_rows, error, refused, run, scott_engine, scott_fixtures, seal_database,
)

backend, scott = scott_fixtures()
COUNT = "SELECT AGG(emp_count) AS n FROM scott_model.emp"


@MODULE_LOOP
async def test_a_statement_runs(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, COUNT)
    assert response.columns == ["n"]
    assert_rows(response, [(14,)], backend=backend)


@MODULE_LOOP
async def test_the_synchronous_twin_runs_a_statement(scott: SlayerQueryEngine, backend: str) -> None:
    twin = getattr(scott, "execute_slayer_sql_sync")
    response = await asyncio.to_thread(twin, COUNT)
    assert response.columns == ["n"]
    assert_rows(response, [(14,)], backend=backend)


def test_the_signature() -> None:
    for name in ("execute_slayer_sql", "execute_slayer_sql_sync"):
        parameters = inspect.signature(getattr(SlayerQueryEngine, name)).parameters
        assert list(parameters) == ["self", "text", "variables", "parameters", "dry_run", "explain", "data_source",
                                    "conformance", "row_cap", "forgiving"]
        assert {p: parameters[p].default for p in list(parameters)[2:]} == {
            "variables": None, "parameters": None, "dry_run": False, "explain": False, "data_source": None,
            "conformance": "slayer", "row_cap": None, "forgiving": False}
        assert all(parameters[p].kind is inspect.Parameter.KEYWORD_ONLY for p in list(parameters)[3:])


@MODULE_LOOP
async def test_a_dry_run_carries_the_sql_and_reads_nothing(scott: SlayerQueryEngine, monkeypatch: pytest.MonkeyPatch) -> None:
    seal_database(monkeypatch)
    response = await run(scott, COUNT, dry_run=True)
    assert response.sql
    assert "SELECT" in response.sql.upper()
    assert response.data == []


@MODULE_LOOP
async def test_explain_returns_the_plan(scott: SlayerQueryEngine) -> None:
    native = await scott.execute({"population": "emp", "metrics": [{"metric": "AGG(emp.emp_count)", "alias": "n"}]},
                                 explain=True)
    response = await run(scott, COUNT, explain=True)
    assert response.columns == native.columns
    assert response.data


@MODULE_LOOP
@pytest.mark.parametrize("value", ["ossie-l3", "strict", "", "SLAYER-X"])
async def test_an_unknown_conformance_is_refused_before_the_statement_is_read(scott: SlayerQueryEngine,
                                                                              value: str) -> None:
    execute = getattr(scott, "execute_slayer_sql")
    with pytest.MonkeyPatch.context() as patch:
        seal_database(patch)
        with pytest.raises(SlayerError) as raised:
            await execute("not a statement", conformance=value)
    assert not isinstance(raised.value, error(SYNTAX_ERROR))
    assert "'slayer'" in str(raised.value)
    assert "'ossie'" in str(raised.value)


@MODULE_LOOP
async def test_the_native_entry_point_does_not_take_ossie_l2(scott: SlayerQueryEngine) -> None:
    with pytest.raises(UnknownConformanceError) as raised:
        await scott.execute({"population": "emp", "metrics": ["AGG(emp.emp_count)"]}, conformance="ossie-l2")
    assert "'slayer'" in str(raised.value)
    assert "'ossie'" in str(raised.value)


@MODULE_LOOP
async def test_variables_fill_placeholders(scott: SlayerQueryEngine, backend: str) -> None:
    text = "SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE deptno = {d}"
    assert_rows(await run(scott, text, variables={"d": 20}), [(5,)], backend=backend)


# --------------------------------------------------------------------------- #
# A statement runs as a native query
# --------------------------------------------------------------------------- #
async def test_a_session_policy_restricts_a_statement(backend: Backend, tmp_path: Path) -> None:
    policy = SessionPolicy(ruleset=ColumnFilterRuleset(column="deptno", value=10))
    async with scott_engine(backend, tmp_path, policy=policy) as engine:
        assert_rows(await run(engine, COUNT), [(3,)], backend=backend)
        assert_rows(await run(engine, "SELECT deptno FROM (SELECT deptno FROM scott_model.emp) t GROUP BY deptno"),
                    [(10,)], backend=backend)


@MODULE_LOOP
async def test_conversion_is_equivalent_to_the_native_query(scott: SlayerQueryEngine, backend: str) -> None:
    text = "SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp WHERE job = 'CLERK' GROUP BY deptno"
    native = {"population": "emp", "dimensions": ["emp.deptno"], "metrics": [{"metric": "AGG(emp.sum_sal)", "alias": "s"}],
              "filter": ["emp.job = 'CLERK'"]}
    assert (await run(scott, text, dry_run=True)).sql
    assert (await scott.execute(native, dry_run=True)).sql
    want = [(r["emp.deptno"], r["s"]) for r in (await scott.execute(native)).data]
    assert sorted(want) == [(10, 1300), (20, 1900), (30, 950)]
    assert_rows(await run(scott, text), want, backend=backend, ordered=False)


@pytest.mark.parametrize("name", [SYNTAX_ERROR, RELATION_ERROR, COLUMN_ERROR, MEASURE_ERROR, OSSIE_L2_ERROR,
                                  UNSUPPORTED_ERROR])
def test_every_typed_error_is_a_slayer_sql_error(name: str) -> None:
    assert issubclass(error(name), error(BASE_ERROR))
    assert issubclass(error(BASE_ERROR), SlayerError)


@MODULE_LOOP
async def test_a_refused_statement_reads_nothing(scott: SlayerQueryEngine) -> None:
    await refused(scott, "SELECT AGG(sal) FROM scott_model.emp", MEASURE_ERROR)
