"""Spec: lang/entry-point › The engine runs a SLayer SQL statement (``row_cap``).

Whether the outermost query sets a row limit is judged on the converted statement: only the root stage's or set
operation's own limit counts.
"""

from __future__ import annotations

import re

import pytest

from slayer.engine.query_engine import SlayerQueryEngine
from tests._slayer_sql_fixtures import MODULE_LOOP, run, scott_fixtures, seal_database
from tests._slayer_sql_surfaces import assert_not_truncated, assert_truncated, limits_rows_to

backend, scott = scott_fixtures()
BY_EMPNO = "SELECT empno FROM scott_model.emp ORDER BY empno"


@MODULE_LOOP
async def test_a_row_cap_bounds_a_statement_without_a_limit(scott: SlayerQueryEngine) -> None:
    response = await run(scott, BY_EMPNO, row_cap=5)
    assert len(response.data) == 5
    assert [r["empno"] for r in response.data] == [7369, 7499, 7521, 7566, 7654]
    assert_truncated(response.warnings, rows=5)


@MODULE_LOOP
async def test_a_capped_dry_run_limits_to_one_past_the_cap_and_never_warns(scott: SlayerQueryEngine,
                                                                          monkeypatch: pytest.MonkeyPatch) -> None:
    seal_database(monkeypatch)
    response = await run(scott, BY_EMPNO, row_cap=5, dry_run=True)
    assert limits_rows_to(response.sql, 6), response.sql
    assert_not_truncated(response.warnings)


@MODULE_LOOP
async def test_no_row_cap_keeps_every_row(scott: SlayerQueryEngine) -> None:
    response = await run(scott, BY_EMPNO)
    assert len(response.data) == 14
    assert_not_truncated(response.warnings)


@MODULE_LOOP
async def test_a_result_within_the_cap_is_not_truncated(scott: SlayerQueryEngine) -> None:
    response = await run(scott, BY_EMPNO, row_cap=14)
    assert len(response.data) == 14
    assert_not_truncated(response.warnings)


@MODULE_LOOP
@pytest.mark.parametrize(("text", "parameters"), [
    pytest.param(f"{BY_EMPNO} LIMIT 10", None, id="limit"),
    pytest.param(f"{BY_EMPNO} LIMIT $1", [10], id="placeholder limit"),
    pytest.param(f"{BY_EMPNO} FETCH FIRST 10 ROWS ONLY", None, id="fetch"),
    pytest.param(f"{BY_EMPNO} OFFSET 1 LIMIT 10", None, id="offset and limit"),
    pytest.param("SELECT empno FROM scott_model.emp UNION ALL SELECT empno FROM scott_model.emp LIMIT 10", None,
                 id="set operation limit"),
])
async def test_a_statements_own_limit_is_trusted(scott: SlayerQueryEngine, text: str,
                                                 parameters: list[int] | None) -> None:
    response = await run(scott, text, row_cap=5, parameters=parameters)
    assert len(response.data) == 10
    assert_not_truncated(response.warnings)


@MODULE_LOOP
@pytest.mark.parametrize("text", [
    pytest.param("SELECT empno FROM (SELECT empno FROM scott_model.emp ORDER BY empno LIMIT 10) e", id="subquery"),
    pytest.param("SELECT empno FROM scott_model.emp UNION ALL (SELECT empno FROM scott_model.emp LIMIT 1)",
                 id="set operation input"),
    pytest.param(f"{BY_EMPNO} OFFSET 2", id="offset alone"),
    pytest.param("WITH t AS (SELECT empno FROM scott_model.emp ORDER BY empno LIMIT 10) SELECT empno FROM t",
                 id="cte"),
])
async def test_only_the_outermost_limit_counts(scott: SlayerQueryEngine, text: str) -> None:
    response = await run(scott, text, row_cap=5)
    assert len(response.data) == 5
    assert_truncated(response.warnings, rows=5)


@MODULE_LOOP
async def test_a_multi_stage_conversion_is_limited_on_its_final_stage(scott: SlayerQueryEngine) -> None:
    text = "SELECT empno FROM (SELECT empno FROM scott_model.emp ORDER BY empno LIMIT 10) e"
    response = await run(scott, text, row_cap=5, dry_run=True)
    assert response.sql
    limits = re.findall(r"\bLIMIT\s+(\d+)", response.sql, re.IGNORECASE)
    assert limits[-1] == "6", response.sql
    assert "10" in limits[:-1], response.sql


@MODULE_LOOP
async def test_a_statement_answered_without_a_database_is_cut_too(scott: SlayerQueryEngine,
                                                                  monkeypatch: pytest.MonkeyPatch) -> None:
    full = await run(scott, "DESCRIBE scott_model.emp")
    seal_database(monkeypatch)
    response = await run(scott, "DESCRIBE scott_model.emp", row_cap=3)
    assert response.data == full.data[:3]
    assert_truncated(response.warnings, rows=3)


@MODULE_LOOP
async def test_an_explain_plan_is_never_cut(scott: SlayerQueryEngine) -> None:
    response = await run(scott, BY_EMPNO, row_cap=1, explain=True)
    assert limits_rows_to(response.sql, 2), response.sql
    plans =[await run(scott, text, explain=True) for text in (BY_EMPNO, f"{BY_EMPNO} LIMIT 2")]
    (whole,) = [plan for plan in plans if plan.sql == response.sql]
    # Keys only: DuckDB's plan text carries timings.
    assert [sorted(row) for row in response.data] == [sorted(row) for row in whole.data]
    assert_not_truncated(response.warnings)
