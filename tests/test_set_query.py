"""Spec: queries/set-operations › a set query combines other stages of a query list."""

from __future__ import annotations

import re
from collections.abc import Generator
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from slayer.api.server import create_app
from slayer.core.errors import SlayerError
from slayer.core.models import SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from tests._ossie_gate_fixtures import QUERY_DS
from tests._slayer_sql_fixtures import Backend, MODULE_LOOP, assert_rows, run, scott_engine, scott_fixtures
from tests._slayer_sql_harvest import strict_round_trip

backend, scott = scott_fixtures()


@pytest.fixture(autouse=True)
def _through_slayer_sql() -> Generator[None]:
    """Every query a test runs prints as a SLayer SQL statement returning its rows and SQL (lang/printer)."""
    with strict_round_trip(rows=True):
        yield


def _stage(name: str, job: str, *, alias: str = "deptno") -> dict[str, Any]:
    return {"name": name, "population": "emp", "dimensions": [{"field": "emp.deptno", "alias": alias}],
            "filter": [f"emp.job = '{job}'"]}


CLERKS = _stage("a", "CLERK")
ANALYSTS = _stage("b", "ANALYST")
PRESIDENT = _stage("c", "PRESIDENT")


def _set(operation: str, *inputs: str, **extra: Any) -> dict[str, Any]:
    return {"operation": operation, "inputs": list(inputs), **extra}


def _column(response: Any, name: str) -> list[Any]:
    assert response.columns == [name], response.columns
    return [row[name] for row in response.data]


# --------------------------------------------------------------------------- #
# A set query combines other stages
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_union_of_two_stages(scott: SlayerQueryEngine) -> None:
    response = await scott.execute([CLERKS, ANALYSTS, _set("union", "a", "b", order=[{"field": "deptno"}])])
    assert _column(response, "deptno") == [10, 20, 30]


@MODULE_LOOP
async def test_runtime_variables_reach_the_stages_of_a_final_set_query(scott: SlayerQueryEngine) -> None:
    clerks = {**CLERKS, "filter": ["emp.job = '{job}'"]}
    response = await scott.execute([clerks, ANALYSTS, _set("union", "a", "b", order=[{"field": "deptno"}])],
                                   variables={"job": "PRESIDENT"})
    assert _column(response, "deptno") == [10, 20]


@MODULE_LOOP
async def test_a_set_query_as_a_population(scott: SlayerQueryEngine, backend: str) -> None:
    response = await scott.execute([CLERKS, ANALYSTS, _set("union", "a", "b", name="u", all=True),
                                    {"population": "u", "metrics": [{"metric": "count(*)", "alias": "n"}]}])
    assert_rows(response, [(4,)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize(("operation", "all_rows", "want"), [
    ("union", False, [10, 20, 30]),
    ("union", True, [10, 20, 20, 20, 20, 30]),
    ("intersect", False, [20]),
    ("intersect", True, [20, 20]),
    ("except", False, [10, 30]),
    ("except", True, [10, 30]),
], ids=["union", "union all", "intersect", "intersect all", "except", "except all"])
async def test_each_operation_over_raw_rows(scott: SlayerQueryEngine, operation: str, all_rows: bool,
                                             want: list[int]) -> None:
    """Raw-row stages keep duplicates: clerks are in 10, 20, 20, 30; analysts in 20, 20."""
    raw = [{**CLERKS, "distinct_dimension_values": False}, {**ANALYSTS, "distinct_dimension_values": False}]
    response = await scott.execute([*raw, _set(operation, "a", "b", all=all_rows, order=[{"field": "deptno"}])])
    assert _column(response, "deptno") == want


@MODULE_LOOP
async def test_inputs_combine_left_to_right(scott: SlayerQueryEngine) -> None:
    response = await scott.execute([CLERKS, ANALYSTS, PRESIDENT,
                                    _set("union", "a", "b", name="ab"),
                                    _set("except", "ab", "c", order=[{"field": "deptno"}])])
    assert _column(response, "deptno") == [20, 30]
    three = await scott.execute([CLERKS, ANALYSTS, PRESIDENT, _set("except", "a", "c", "b", order=[{"field": "deptno"}])])
    assert _column(three, "deptno") == [30]


@MODULE_LOOP
async def test_order_limit_and_offset_apply_after_the_operation(scott: SlayerQueryEngine) -> None:
    response = await scott.execute([CLERKS, ANALYSTS, _set("union", "a", "b", order=[
        {"field": "deptno", "direction": "desc"}], limit=2, offset=1)])
    assert _column(response, "deptno") == [20, 10]


@MODULE_LOOP
async def test_columns_take_the_first_inputs_names(scott: SlayerQueryEngine) -> None:
    response = await scott.execute([CLERKS, _stage("b", "ANALYST", alias="dept"),
                                    _set("union", "a", "b", order=[{"field": "deptno"}])])
    assert _column(response, "deptno") == [10, 20, 30]


@MODULE_LOOP
async def test_a_set_query_population_has_no_relationships(scott: SlayerQueryEngine) -> None:
    union = _set("union", "a", "b", name="u")
    with pytest.raises(SlayerError) as raised:
        await scott.execute([CLERKS, ANALYSTS, union, {"population": "u", "dimensions": ["u.dept.dname"]}])
    assert "dept" in str(raised.value)
    assert re.search(r"\bu\b", str(raised.value).replace("u.dept", "")), raised.value


# --------------------------------------------------------------------------- #
# Validation
# --------------------------------------------------------------------------- #
#: A bad set query → a text its error names.
BAD = {
    "an unknown input": (_set("union", "a", "nosuch"), "nosuch"),
    "one input": (_set("union", "a"), "input"),
    "no inputs": (_set("union"), "input"),
    "an unknown operation": (_set("join", "a", "b"), "join"),
    "an unknown key": ({**_set("union", "a", "b"), "bogus": 1}, "bogus"),
    "a key a set query does not read": ({**_set("union", "a", "b"), "dimensions": ["a.deptno"]}, "dimensions"),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(BAD))
async def test_a_bad_set_query_fails_naming_it(scott: SlayerQueryEngine, name: str) -> None:
    entry, named = BAD[name]
    with pytest.raises((ValidationError, SlayerError)) as raised:
        await scott.execute([CLERKS, ANALYSTS, {**entry, "name": "u"},
                             {"population": "u", "metrics": [{"metric": "count(*)", "alias": "n"}]}])
    assert named in str(raised.value)
    assert "Unknown key 'operation'" not in str(raised.value)


@MODULE_LOOP
async def test_an_input_cycle_is_refused(scott: SlayerQueryEngine) -> None:
    cycle = [_set("union", "a", "v", name="u"), _set("union", "u", "b", name="v")]
    with pytest.raises((ValidationError, SlayerError, ValueError)) as raised:
        await scott.execute([CLERKS, ANALYSTS, *cycle,
                             {"population": "v", "metrics": [{"metric": "count(*)", "alias": "n"}]}])
    assert "cycle" in str(raised.value).lower()
    assert "Unknown key 'operation'" not in str(raised.value)


@MODULE_LOOP
async def test_an_input_may_be_a_later_entry(scott: SlayerQueryEngine, backend: str) -> None:
    """Entries resolve by dependency, as stages do."""
    response = await scott.execute([_set("union", "a", "b", name="u", all=True), CLERKS, ANALYSTS,
                                    {"population": "u", "metrics": [{"metric": "count(*)", "alias": "n"}]}])
    assert_rows(response, [(4,)], backend=backend)


# --------------------------------------------------------------------------- #
# Stored query lists and surfaces
# --------------------------------------------------------------------------- #
def _stored(name: str) -> SlayerDataset:
    return SlayerDataset.model_validate({"name": name, "data_source": QUERY_DS,
                                         "source_queries": [CLERKS, ANALYSTS, _set("union", "a", "b", all=True)]})


async def test_a_stored_set_query_is_read_as_a_population(backend: Backend, tmp_path: Path) -> None:
    async with scott_engine(backend, tmp_path) as engine:
        await engine.save_dataset(_stored("clerk_or_analyst_depts"))
        response = await engine.execute({"population": "clerk_or_analyst_depts",
                                         "dimensions": ["clerk_or_analyst_depts.deptno"],
                                         "metrics": [{"metric": "count(*)", "alias": "n"}],
                                         "order": [{"field": "clerk_or_analyst_depts.deptno"}]})
        assert_rows(response, [(10, 1), (20, 2), (30, 1)], backend=backend)


async def test_slayer_sql_reads_a_stored_set_query_as_a_relation(backend: Backend, tmp_path: Path) -> None:
    async with scott_engine(backend, tmp_path) as engine:
        await engine.save_dataset(_stored("clerk_or_analyst_depts"))
        response = await run(engine, "SELECT deptno, count(*) AS n FROM clerk_or_analyst_depts GROUP BY deptno "
                                     "ORDER BY deptno")
        assert_rows(response, [(10, 1), (20, 2), (30, 1)], backend=backend)


def test_a_dataset_accepts_a_set_query_in_its_source_queries() -> None:
    assert len(_stored("u").source_queries or []) == 3


async def test_the_rest_list_body_accepts_a_set_query(backend: Backend, tmp_path: Path) -> None:
    async with scott_engine(backend, tmp_path) as engine:
        client = TestClient(create_app(storage=engine.storage))
        response = client.post("/query", json={"queries": [CLERKS, ANALYSTS, _set("union", "a", "b")],
                                               "dry_run": True})
        assert response.status_code == 200, response.text
        assert "union" in response.json()["sql"].lower()
