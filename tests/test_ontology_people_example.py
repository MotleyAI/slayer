"""Concept queries over the vendored ``people.*`` example on seeded SQLite and DuckDB.

E1 leads the organisation; E2 and E3 report to E1, E4 to E2. E3 left once (regrettable); E4 left twice, the second
time regrettably.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from tests._dev2474_fixtures import offline
from tests._dev2475_fixtures import validate
from tests._dev2476_fixtures import (
    BACKENDS, Documents, concept_error, concept_query, dim, documents_engine, metric, offline_engine_store, rows_of,
    run,
)
from tests._dev2594_fixtures import HR_DS, hr, rule, sampled, with_rows
from tests._engine_helpers import owned_query_engine

PEOPLE = "people"
EXITS = [("E3", "2026-03-31", True), ("E4", "2026-01-15", False), ("E4", "2026-06-30", True)]
STAFF = [("E1", "ACTIVE", "D1", None), ("E2", "ACTIVE", "D1", "E1"), ("E3", "TERMINATED", "D1", "E1"),
         ("E4", "TERMINATED", "D1", "E2")]


def staff(*extra: tuple[str, str, str, str | None]) -> Documents:
    return with_rows(hr(*STAFF, *extra), "employee_exit", *EXITS)


@pytest.mark.parametrize("backend", BACKENDS)
async def test_nobody_reports_to_themselves(tmp_path: Path, backend: str) -> None:
    documents = staff(("E5", "ACTIVE", "D1", "E5"))
    async with documents_engine(documents, backend, tmp_path) as engine:
        checked = rule(await validate(engine, HR_DS), "Employee <> manager")
    assert checked.relationship == "Employee.reports_to"
    assert (checked.violations, sampled(checked)) == (1, ["E5"])


@pytest.mark.parametrize("backend", BACKENDS)
async def test_the_ring_relationship_reads_each_manager(tmp_path: Path, backend: str) -> None:
    query = concept_query(ontology=PEOPLE, dimensions=[dim("Employee.nr", "nr"),
                                                       dim("Employee.reports_to.nr", "manager")])
    async with documents_engine(staff(), backend, tmp_path) as engine:
        assert await rows_of(engine, query, data_source=HR_DS) == [
            ("E1", None), ("E2", "E1"), ("E3", "E1"), ("E4", "E2")]


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_manager_counts_their_reports(tmp_path: Path, backend: str) -> None:
    query = concept_query(ontology=PEOPLE, dimensions=[dim("Employee.reports_to.nr", "manager")],
                          metrics=[metric("count(Employee.*)", "n")])
    async with documents_engine(staff(), backend, tmp_path) as engine:
        assert await rows_of(engine, query, data_source=HR_DS) == [("E1", 2), ("E2", 1), (None, 1)]


@pytest.mark.parametrize("backend", BACKENDS)
async def test_the_filtered_unary_flag(tmp_path: Path, backend: str) -> None:
    query = concept_query(ontology=PEOPLE, dimensions=[dim("ExitEvent.regrettable", "regrettable")],
                          metrics=[metric("count(ExitEvent.*)", "n")])
    async with documents_engine(staff(), backend, tmp_path) as engine:
        assert await rows_of(engine, query, data_source=HR_DS) == [(False, 1), (True, 2)]


@pytest.mark.parametrize("backend", BACKENDS)
async def test_the_compound_identifier_tells_two_exits_apart(tmp_path: Path, backend: str) -> None:
    query = concept_query(ontology=PEOPLE, dimensions=[dim("ExitEvent.employee.nr", "employee"),
                                                       dim("ExitEvent.exit_date", "left")])
    counted = concept_query(ontology=PEOPLE, metrics=[metric("count(ExitEvent.*)", "n")])
    async with documents_engine(staff(), backend, tmp_path) as engine:
        assert await rows_of(engine, query, data_source=HR_DS) == [(e, d) for e, d, _ in EXITS]
        assert await rows_of(engine, counted, data_source=HR_DS) == [(3,)]


async def test_the_management_chain_is_refused_as_recursive(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    storage = await offline_engine_store(staff(), tmp_path)
    offline(monkeypatch)
    async with owned_query_engine(storage=storage) as engine:
        with concept_error("recursive", "Employee.reports_up_to"):
            await run(engine, concept_query(ontology=PEOPLE, dimensions=["Employee.nr", "Employee.reports_up_to.nr"]),
                      data_source=HR_DS)
