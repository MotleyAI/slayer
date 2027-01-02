"""The round-trip harness of ``lang/printer``: a query carrying state its JSON form does not hold compares as that
form reloaded; the harvest skips runtime-only row filters, emits no telemetry, and stays out of call-counting spies."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

import tests.test_law_stage_dataset_parity as parity
from slayer.core.query import SlayerQuery
from tests._dev2219_fixtures import m, q, shop
from tests._inferred_host_fixtures import observing, payer_engine
from tests._otel_helpers import OtelCapture
from tests._slayer_sql_fixtures import scott_engine
from tests._slayer_sql_harvest import ENV, harvesting, paused
from tests._slayer_sql_roundtrip import round_trip_problem

BY_DEPT = SlayerQuery.model_validate({"population": "emp", "dimensions": ["emp.deptno"]})
ROW_FILTERS = {"emp": ["deptno = 10"]}
readings = parity.readings


def _ignore(_problem: str) -> None:
    """A harvest whose problems are not this test's subject."""


# --------------------------------------------------------------------------- #
# The comparison
# --------------------------------------------------------------------------- #
async def test_a_query_with_runtime_row_filters_compares_as_its_json_form_reloaded(tmp_path: Path) -> None:
    filtered = BY_DEPT.with_row_filters(ROW_FILTERS)
    assert "row_filters" not in filtered.model_dump(mode="json")
    async with scott_engine("duckdb", tmp_path) as engine:
        assert await round_trip_problem(engine, BY_DEPT) is None
        assert await round_trip_problem(engine, filtered) is None


# --------------------------------------------------------------------------- #
# The harvest
# --------------------------------------------------------------------------- #
INNER = '''
import slayer.lang
from slayer.core.query import SlayerQuery
from tests._slayer_sql_fixtures import scott_engine

QUERY = SlayerQuery.model_validate({"population": "emp", "dimensions": ["emp.deptno"]})


def unprintable(*args, **kwargs):
    return "SELECT nosuch FROM nowhere"


async def test_runs_a_query(tmp_path, monkeypatch):
    monkeypatch.setattr(slayer.lang, "to_slayer_sql", unprintable, raising=False)
    query = QUERY.with_row_filters(ROW_FILTERS) if ROW_FILTERS else QUERY
    async with scott_engine("duckdb", tmp_path) as engine:
        assert (await engine.execute(query)).data
'''


def _harvested(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch, *,
               row_filters: dict[str, list[str]]) -> pytest.RunResult:
    """An inner session under the harvest, its one test running an unprintable query under ``row_filters``."""
    monkeypatch.setenv(ENV, "1")
    pytester.makeini("[pytest]\nasyncio_mode = auto\nmarkers =\n    no_slayer_sql_harvest: opt out\n")
    pytester.makepyfile(test_inner=f"ROW_FILTERS = {row_filters!r}\n{INNER}")
    with paused():  # the inner session's queries are not this session's
        return pytester.runpytest("-p", "tests._slayer_sql_harvest", "-p", "no:cacheprovider")


def test_the_harvest_skips_a_query_with_runtime_row_filters(pytester: pytest.Pytester,
                                                            monkeypatch: pytest.MonkeyPatch) -> None:
    _harvested(pytester, monkeypatch, row_filters=ROW_FILTERS).assert_outcomes(passed=1)


def test_the_harvest_round_trips_the_same_query_without_them(pytester: pytest.Pytester,
                                                             monkeypatch: pytest.MonkeyPatch) -> None:
    _harvested(pytester, monkeypatch, row_filters={}).assert_outcomes(failed=1)


async def test_a_harvest_dry_run_emits_no_spans(otel_env: OtelCapture, tmp_path: Path) -> None:
    problems: list[str] = []
    async with scott_engine("duckdb", tmp_path) as engine:
        with harvesting(problems.append):
            assert (await engine.execute(BY_DEPT)).data
    assert problems == []
    assert otel_env.span_names().count("slayer.query") == 1


# --------------------------------------------------------------------------- #
# Spies on engine internals count the test's own run only
# --------------------------------------------------------------------------- #
#: Root-less, so inference reads it too.
ORDERS_BY_CUSTOMER: dict[str, Any] = {"dimensions": ["orders.customer_id"],
                                      "metrics": [m("sum(orders.amount)", "total")]}


async def _planning(*, harvested: bool) -> tuple[int, int, int]:
    """The binds, planning attempts and row plans the planning spy counts for one run."""
    with pytest.MonkeyPatch.context() as patch, observing(patch) as seen:
        async with payer_engine("duckdb") as engine:
            seen.reset()
            if harvested:
                with harvesting(_ignore):
                    await engine.execute(ORDERS_BY_CUSTOMER)
            else:
                await engine.execute(ORDERS_BY_CUSTOMER)
        return seen.binds, seen.attempts, len(seen.row_plans)


async def test_the_planning_spy_ignores_the_harvest() -> None:
    assert await _planning(harvested=True) == await _planning(harvested=False)


async def test_the_readings_spy_ignores_the_harvest(readings: Any) -> None:
    query = q(**ORDERS_BY_CUSTOMER)
    async with shop("sqlite") as engine:
        await engine.execute(query)
        plain = len(readings.inference), len(readings.binding)
        readings.inference.clear()
        readings.binding.clear()
        with harvesting(_ignore):
            await engine.execute(query)
        harvested = len(readings.inference), len(readings.binding)
    assert harvested == plain
