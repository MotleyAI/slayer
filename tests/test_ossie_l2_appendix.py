"""Spec: compatibility/ossie-compliance › Appendix A returns its rows, on SQLite and DuckDB.

The server engines run the same examples in ``tests/integration/test_integration_ossie_gate.py``.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator

import pytest
import pytest_asyncio

import tests._ossie_l2_appendix as appendix
import tests._ossie_l2_differential as differential
from slayer.core.errors import SlayerError
from slayer.engine.query_engine import SlayerQueryEngine
from tests._ossie_gate import IN_PROCESS, TIER1, declaration_problems, mark_cell, multiset_problem
from tests._ossie_gate_fixtures import FileProvider, file_provider
from tests._ossie_gate_suite import JOINED_RELATIONS
from tests._slayer_sql_fixtures import CONFORMANCES, MODULE_LOOP

NAMES = ["A.1", "A.2", "A.3", "A.4", "A.5", "A.6.inner", "A.6.left", "A.7", "A.7.joined"]


def _example(name: str) -> appendix.Example:
    return next(e for e in appendix.EXAMPLES if e.name == name)


def _table(name: str) -> list[dict[str, object]]:
    table = next(t for t in appendix.APPENDIX_TABLES if t.name == name)
    return [dict(zip([c for c, _ in table.columns], row)) for row in table.rows]


@pytest.fixture(scope="module", params=IN_PROCESS)
def provider(request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory) -> FileProvider:
    return file_provider(request.param, tmp_path_factory.mktemp(f"appendix_{request.param}"), appendix.APPENDIX_TABLES)


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def engine(provider: FileProvider,
                 tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with appendix.appendix_engine(provider, tmp_path_factory.mktemp("appendix_engine")) as opened:
        yield opened


# --------------------------------------------------------------------------- #
# The fixture and the stated rows
# --------------------------------------------------------------------------- #
def test_the_examples_are_a1_to_a7() -> None:
    assert [e.name for e in appendix.EXAMPLES] == NAMES


def test_the_fixture_holds_what_the_examples_need() -> None:
    """An order with several items, an order with no state, a region with sales and no tickets."""
    items = [i["order_id"] for i in _table("order_items")]
    assert any(items.count(o["order_id"]) > 1 for o in _table("orders"))
    assert any(o["state_id"] is None for o in _table("orders"))
    ticketed = {t["region"] for t in _table("tickets")}
    assert {s["region"] for s in _table("sales")} - ticketed


@pytest.mark.parametrize("example", appendix.EXAMPLES, ids=lambda e: e.name)
def test_the_stated_rows_are_the_references_rows(example: appendix.Example) -> None:
    got = differential.reference_rows(appendix.reference_sql(example.name), tables=appendix.APPENDIX_TABLES)
    problem = multiset_problem(got, list(example.rows), engine="duckdb")
    assert problem is None, problem


def test_a6_left_keeps_a_region_without_tickets() -> None:
    assert ("SOUTH", 30.25, 0) in _example("A.6.left").rows
    assert all(row[0] != "SOUTH" for row in _example("A.6.inner").rows)


def test_a7_reads_the_view_alone_and_joined() -> None:
    alone, joined = _example("A.7"), _example("A.7.joined")
    assert "TO MEASURE AS sales_per_ticket" in alone.text
    assert alone.text.startswith("WITH region_metrics AS")
    assert "JOIN orders" in joined.text
    assert joined.text.startswith("WITH region_metrics AS")
    assert [row[:2] for row in joined.rows] == list(alone.rows)


# --------------------------------------------------------------------------- #
# Declarations
# --------------------------------------------------------------------------- #
def test_every_example_is_declared() -> None:
    assert declaration_problems(appendix.EXAMPLE_STATES, NAMES) == []


def test_a1_passes_and_every_other_example_waits_for_joined_relations() -> None:
    for name in NAMES:
        for engine in TIER1:
            state = appendix.example_state(name, engine)
            if name == "A.1":
                assert state.state == "pass"
                continue
            assert (state.state, state.error) == ("gap", SlayerError)
            assert JOINED_RELATIONS in (state.issue or "")


def test_a3_names_joined_relations_only() -> None:
    for engine in TIER1:
        assert appendix.example_state("A.3", engine).issue == JOINED_RELATIONS


@pytest.mark.parametrize("step", appendix.A3_STEPS, ids=lambda e: e.name)
def test_a3_step_rows_are_the_references_rows(step: appendix.Example) -> None:
    got = differential.reference_rows(appendix.A3_STEP_REFERENCES[step.name], tables=appendix.APPENDIX_TABLES)
    problem = multiset_problem(got, list(step.rows), engine="duckdb")
    assert problem is None, problem


# --------------------------------------------------------------------------- #
# The run
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("example", appendix.EXAMPLES, ids=lambda e: e.name)
async def test_example(request: pytest.FixtureRequest, provider: FileProvider, engine: SlayerQueryEngine,
                       example: appendix.Example, conformance: str) -> None:
    mark_cell(request, appendix.example_state(example.name, provider.engine))
    await appendix.check_example(engine, example, conformance=conformance, engine_name=provider.engine)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("step", appendix.A3_STEPS, ids=lambda e: e.name)
async def test_a3_without_its_join(provider: FileProvider, engine: SlayerQueryEngine, step: appendix.Example,
                                   conformance: str) -> None:
    """A.3's per-state ``AGG`` stage and the ordinary aggregate over it, with exact rows."""
    await appendix.check_example(engine, step, conformance=conformance, engine_name=provider.engine)
