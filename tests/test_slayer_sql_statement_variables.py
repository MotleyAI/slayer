"""Spec: lang/statements › Variable placeholders stand where literals do; lang/printer round trips of placeholders."""

from __future__ import annotations

import asyncio
import json
import warnings
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

import slayer.lang
from slayer.core.errors import SlayerError
from slayer.core.models import SlayerDataset
from slayer.core.query import SlayerQuery, extract_placeholder_names
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._ossie_gate_fixtures import QUERY_DS
from tests._query_input_fixtures import refusal
from tests._slayer_sql_doors import DOORS, door_run
from tests._slayer_sql_fixtures import (
    MODULE_LOOP, OSSIE, OSSIE_L2_ERROR, Backend, assert_rows, error, run, scott_engine, scott_fixtures, seal_database,
)
from tests._slayer_sql_roundtrip import round_trip_problem
from tests._slayer_sql_surfaces import scott_store

backend, scott = scott_fixtures()
WARNING_KIND = "variable_in_string"
TEXT = "SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE deptno = $1 AND job <> {j}"
LOOK_ALIKE = "SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE deptno = $1 AND job <> '{j}'"
ECHO = "SELECT {v} AS v FROM scott_model.emp LIMIT 1"
BY_JOB = "SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE job = {j}"
OWN_VARIABLES = f"{BY_JOB} WITH (variables = (j = 'CLERK'))"


def _look_alikes(response: SlayerResponse) -> list[str]:
    """The text of each quoted look-alike warning on ``response``."""
    return [f"{w.model_dump_json()} {w.human_message()}" for w in response.warnings or [] if w.kind == WARNING_KIND]


async def _refusal(engine: SlayerQueryEngine, text: str, **kwargs: Any) -> Exception:
    """``text`` refused before any database is read."""
    with pytest.MonkeyPatch.context() as patch:
        seal_database(patch)
        with pytest.raises((SlayerError, ValueError)) as raised:
            await run(engine, text, **kwargs)
    return raised.value


# --------------------------------------------------------------------------- #
# A placeholder binds a literal of its value's type
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_text_variable(scott: SlayerQueryEngine, backend: str) -> None:
    assert_rows(await run(scott, TEXT, parameters=[10], variables={"j": "CLERK"}), [(2,)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize(("value", "want"), [("007", "007"), (7, 7)], ids=["numeric string", "number"])
async def test_a_numeric_string_is_text(scott: SlayerQueryEngine, value: Any, want: Any) -> None:
    [row] = (await run(scott, ECHO, variables={"v": value})).data
    assert row["v"] == want
    assert type(row["v"]) is type(want)


@MODULE_LOOP
async def test_a_number_and_a_list(scott: SlayerQueryEngine, backend: str) -> None:
    above = await run(scott, "SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE sal > {s}", variables={"s": 1500})
    listed = await run(scott, "SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE job IN ({jobs})",
                       variables={"jobs": ["CLERK", "ANALYST"]})
    assert_rows(above, [(7,)], backend=backend)
    assert_rows(listed, [(6,)], backend=backend)


@MODULE_LOOP
async def test_a_boolean(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, "SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE (sal > 1500) = {b}",
                         variables={"b": True})
    assert_rows(response, [(7,)], backend=backend)


@MODULE_LOOP
async def test_a_hostile_value_stays_one_literal(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, BY_JOB, variables={"j": "CLERK' OR '1'='1"})
    assert_rows(response, [(0,)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize(("variables", "want"), [(None, 4), ({"j": "ANALYST"}, 2)], ids=["own", "overridden"])
async def test_a_statements_own_variables(scott: SlayerQueryEngine, backend: str, variables: dict[str, Any] | None,
                                          want: int) -> None:
    assert_rows(await run(scott, OWN_VARIABLES, variables=variables), [(want,)], backend=backend)


@MODULE_LOOP
async def test_a_ctes_own_variables(scott: SlayerQueryEngine, backend: str) -> None:
    text = (f"WITH c AS ({BY_JOB} WITH (variables = (j = 'CLERK'))) SELECT n FROM c")
    assert_rows(await run(scott, text), [(4,)], backend=backend)


BOSSES = ("SELECT e.ename, m.ename AS boss FROM scott_model.emp e LEFT JOIN scott_model.emp m "
          "ON e.mgr = m.empno AND m.job = {j} ORDER BY 1")


def _native_join(on: str, **variables: Any) -> SlayerQuery:
    return SlayerQuery.model_validate({
        "population": {"dataset": "emp", "alias": "e", "joins": [{"type": "left", "dataset": "emp", "alias": "m",
                                                                  "on": on}]},
        "dimensions": ["e.ename", {"field": "m.ename", "alias": "boss"}], "order": [{"column": "e.ename"}],
        **({"variables": variables} if variables else {})})


@MODULE_LOOP
async def test_a_placeholder_in_a_join_condition(scott: SlayerQueryEngine) -> None:
    bound = await run(scott, BOSSES, variables={"j": "MANAGER"})
    literal = await run(scott, BOSSES.replace("{j}", "'MANAGER'"))
    assert bound.data == literal.data
    assert any(row["boss"] is None for row in bound.data)
    assert any(row["boss"] for row in bound.data)


@MODULE_LOOP
@pytest.mark.parametrize(("on", "variables"), [
    ("e.mgr = m.empno and m.sal > {s}", {"s": 2000}),
    ("e.mgr = m.empno and m.job in ({jobs})", {"jobs": ["MANAGER", "PRESIDENT"]}),
], ids=["number", "list"])
async def test_a_native_join_condition_binds_its_variables(scott: SlayerQueryEngine, on: str,
                                                           variables: dict[str, Any]) -> None:
    literal = on.replace("{s}", "2000").replace("({jobs})", "('MANAGER', 'PRESIDENT')")
    bound = await scott.execute(_native_join(on, **variables))
    assert bound.data == (await scott.execute(_native_join(literal))).data


def test_a_join_conditions_variables_are_reported() -> None:
    assert {"s"} <= extract_placeholder_names(_native_join("e.mgr = m.empno and m.sal > {s}"))


@MODULE_LOOP
async def test_a_placeholder_with_no_value(scott: SlayerQueryEngine) -> None:
    refused = await _refusal(scott, "SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE job = {k}")
    assert "'k'" in str(refused)


@MODULE_LOOP
async def test_a_placeholder_in_a_name_position(scott: SlayerQueryEngine) -> None:
    refused = await _refusal(scott, "SELECT deptno, sum(sal, partition_by={x}) AS s FROM scott_model.emp "
                                    "GROUP BY deptno", variables={"x": "job"})
    assert "literal values" in str(refused)
    assert "inside quotes" not in str(refused)


@MODULE_LOOP
@pytest.mark.parametrize("key", ["plus({x})", "[{x}]", "[deptno, plus({x})]"], ids=["relative", "list", "nested"])
async def test_a_placeholder_inside_a_name_position(scott: SlayerQueryEngine, key: str) -> None:
    refused = await _refusal(scott, f"SELECT deptno, sum(sal, partition_by={key}) AS s FROM scott_model.emp "
                                    "GROUP BY deptno", variables={"x": "deptno"})
    assert "literal values" in str(refused)


@MODULE_LOOP
async def test_a_list_outside_a_list_slot(scott: SlayerQueryEngine) -> None:
    refused = await _refusal(scott, BY_JOB, variables={"j": ["CLERK", "ANALYST"]})
    assert "inside quotes" not in str(refused)
    assert "'{j}'" not in str(refused)


async def test_a_saved_query_backed_datasets_own_placeholder(backend: Backend, tmp_path: Path) -> None:
    clerks = SlayerDataset.model_validate({
        "name": "clerks", "data_source": QUERY_DS, "query_variables": {"j": "ANALYST"},
        "source_queries": [{"population": "emp", "dimensions": ["emp.empno", "emp.deptno"],
                            "filter": ["emp.job = '{j}'"], "distinct_dimension_values": False}]})
    async with scott_engine(backend, tmp_path) as engine:
        await engine.save_dataset(clerks)
        response = await run(engine, "SELECT COUNT(*) AS n FROM clerks", variables={"j": "CLERK"})
        native = await engine.execute({"population": "clerks", "metrics": [{"metric": "count(clerks.*)",
                                                                             "alias": "n"}]},
                                      variables={"j": "CLERK"})
    assert_rows(response, [tuple(row.values()) for row in native.data], backend=backend)
    assert_rows(response, [(4,)], backend=backend)


@MODULE_LOOP
async def test_a_quoted_placeholder_stays_text_under_native_names(scott: SlayerQueryEngine, backend: str) -> None:
    text = "SELECT emp.deptno, sum(emp.sal) FROM scott_model.emp WHERE emp.job = {j} GROUP BY 1 ORDER BY 1"
    flagged = ("SELECT emp.deptno, sum(emp.sal) FROM scott_model.emp WHERE emp.job = '{j}' GROUP BY 1 ORDER BY 1 "
               "WITH (native_names = TRUE)")
    bound = await run(scott, text, variables={"j": "CLERK"})
    assert_rows(bound, [(10, 1300), (20, 1900), (30, 950)], backend=backend)
    with pytest.warns(UserWarning, match=r"\{j\}"):
        quoted = await run(scott, flagged, variables={"j": "CLERK"})
    assert_rows(quoted, [], backend=backend)
    assert len(_look_alikes(quoted)) == 1


@MODULE_LOOP
async def test_ossie_still_refuses_a_placeholder(scott: SlayerQueryEngine) -> None:
    with pytest.raises(error(OSSIE_L2_ERROR)):
        await run(scott, BY_JOB, conformance=OSSIE, variables={"j": "CLERK"})


# --------------------------------------------------------------------------- #
# A quoted look-alike stays text and warns
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_quoted_look_alike_stays_text_and_warns(scott: SlayerQueryEngine, backend: str) -> None:
    with pytest.warns(UserWarning, match=r"\{j\}"):
        given = await run(scott, LOOK_ALIKE, parameters=[10], variables={"j": "CLERK"})
    assert_rows(given, [(3,)], backend=backend)
    [text] = _look_alikes(given)
    assert "'j'" in text or '"j"' in text
    assert "{j}" in text


@MODULE_LOOP
async def test_a_quoted_look_alike_with_no_variable_does_not_warn(scott: SlayerQueryEngine, backend: str) -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        response = await run(scott, LOOK_ALIKE, parameters=[10])
    assert_rows(response, [(3,)], backend=backend)
    assert _look_alikes(response) == []


@MODULE_LOOP
async def test_a_quoted_look_alike_of_a_statements_own_variable_warns(scott: SlayerQueryEngine, backend: str) -> None:
    text = f"{LOOK_ALIKE} WITH (variables = (j = 'CLERK'))"
    with pytest.warns(UserWarning, match=r"\{j\}"):
        response = await run(scott, text, parameters=[10])
    assert_rows(response, [(3,)], backend=backend)
    assert len(_look_alikes(response)) == 1


CTE_LOOK_ALIKE = "WITH c AS ({by_job}{inner}) SELECT n, '{{j}}' AS t FROM c{outer}"


@MODULE_LOOP
async def test_a_look_alike_of_a_ctes_own_variable_in_the_outer_query_does_not_warn(scott: SlayerQueryEngine) -> None:
    text = CTE_LOOK_ALIKE.format(by_job=BY_JOB, inner=" WITH (variables = (j = 'CLERK'))", outer="")
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        response = await run(scott, text)
    assert response.data == [{"n": 4, "t": "{j}"}]
    assert _look_alikes(response) == []


@MODULE_LOOP
async def test_a_look_alike_of_the_outer_querys_variable_warns(scott: SlayerQueryEngine) -> None:
    text = CTE_LOOK_ALIKE.format(by_job=BY_JOB, inner="", outer=" WITH (variables = (j = 'CLERK'))")
    with pytest.warns(UserWarning, match=r"\{j\}"):
        response = await run(scott, text)
    assert response.data == [{"n": 4, "t": "{j}"}]
    assert len(_look_alikes(response)) == 1


@MODULE_LOOP
async def test_one_warning_per_variable(scott: SlayerQueryEngine, backend: str) -> None:
    text = ("SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE job <> '{j}' AND ename <> '{j}' "
            "AND ename <> '{e}'")
    with pytest.warns(UserWarning):
        response = await run(scott, text, variables={"j": "CLERK", "e": "KING"})
    assert_rows(response, [(14,)], backend=backend)
    texts = _look_alikes(response)
    assert len(texts) == 2
    assert sum("{j}" in t for t in texts) == 1
    assert sum("{e}" in t for t in texts) == 1


# --------------------------------------------------------------------------- #
# Every door: MCP, REST, the CLI, the Python client
# --------------------------------------------------------------------------- #
@pytest.fixture(scope="module")
def scott_base(tmp_path_factory: pytest.TempPathFactory) -> Path:
    base = tmp_path_factory.mktemp("statement_variables")
    asyncio.run(scott_store(base))
    return base


@pytest.mark.parametrize("door", DOORS)
async def test_a_text_variable_on_every_door(scott_base: Path, monkeypatch: pytest.MonkeyPatch, door: str) -> None:
    answer = await door_run(door, scott_base, TEXT, monkeypatch=monkeypatch, parameters=[10],
                            variables={"j": "CLERK"})
    assert answer.rows == [{"n": 2}]


@pytest.mark.parametrize("door", DOORS)
async def test_the_look_alike_warning_on_every_door(scott_base: Path, monkeypatch: pytest.MonkeyPatch,
                                                    door: str) -> None:
    given = await door_run(door, scott_base, LOOK_ALIKE, monkeypatch=monkeypatch, parameters=[10],
                           variables={"j": "CLERK"})
    plain = await door_run(door, scott_base, LOOK_ALIKE, monkeypatch=monkeypatch, parameters=[10])
    assert given.rows == plain.rows == [{"n": 3}]
    assert sum("{j}" in w for w in given.warnings) == 1, given.warnings
    assert not [w for w in plain.warnings if "{j}" in w]


@pytest.mark.parametrize("door", DOORS)
async def test_a_numeric_string_is_text_on_every_door(scott_base: Path, monkeypatch: pytest.MonkeyPatch,
                                                      door: str) -> None:
    answer = await door_run(door, scott_base, ECHO, monkeypatch=monkeypatch, variables={"v": "007"})
    assert answer.rows == [{"v": "007"}]


# --------------------------------------------------------------------------- #
# The statement-value marker is not query input
# --------------------------------------------------------------------------- #
def test_the_statement_value_marker_is_not_query_input() -> None:
    key = getattr(slayer.lang, "STATEMENT_VALUES_KEY")
    with pytest.raises(ValidationError) as raised:
        SlayerQuery.model_validate({"population": "emp", "metrics": ["count(emp.*)"], key: True})
    found, _ = refusal(raised.value)
    assert key in str(found)


@MODULE_LOOP
async def test_a_native_query_carrying_the_marker_is_refused(scott: SlayerQueryEngine) -> None:
    key = getattr(slayer.lang, "STATEMENT_VALUES_KEY")
    with pytest.MonkeyPatch.context() as patch:
        seal_database(patch)
        with pytest.raises(ValueError) as raised:  # noqa: PT011 — the one UnknownKeyError inside is asserted
            await scott.execute({"population": "emp", "metrics": ["count(emp.*)"], key: True})
    found, _ = refusal(raised.value)
    assert key in str(found)


# --------------------------------------------------------------------------- #
# lang/printer: a native query's placeholders survive a round trip
# --------------------------------------------------------------------------- #
PRINTED = {
    "a bare placeholder": ({"population": "emp", "metrics": ["count(emp.*)"], "filters": ["emp.sal > {s}"]},
                           {"s": 1500}),
    "a quoted placeholder": ({"population": "emp", "metrics": ["count(emp.*)"], "filters": ["emp.job = '{j}'"]},
                             {"j": "CLERK"}),
    "a regex brace": ({"population": "emp", "dimensions": ["emp.ename"],
                       "filters": ["regexp_like(emp.ename, '^[A-Z]{4}$')"]}, None),
    "an IN list": ({"population": "emp", "metrics": ["count(emp.*)"], "filters": ["emp.job IN ({jobs})"]},
                   {"jobs": ["CLERK", "ANALYST"]}),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", PRINTED)
async def test_a_printed_placeholder_round_trips(scott: SlayerQueryEngine, name: str) -> None:
    query, variables = PRINTED[name]
    assert await round_trip_problem(scott, query, variables=variables) is None


def test_the_printed_cases_are_valid_queries() -> None:
    for query, _ in PRINTED.values():
        assert json.dumps(SlayerQuery.model_validate(query).model_dump(mode="json", exclude_none=True))
