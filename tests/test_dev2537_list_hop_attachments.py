"""An attached value keyed by a list element, read by a restricting filter (spec: queries/positions › A filter over
attached constituents equals the computed-dimension route › A constituent keyed by a list element).

Elements per skill: go 3 (Ann twice, Eve), sql 2 (Ann, Bob). Average rate per skill: go 30, sql 15.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator
from typing import Any

import pytest
from pytest_postgresql import factories

from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse

from tests._dev2120_fixtures import contractors_statements
from tests._dev2137_fixtures import (
    assignments_dataset,
    assignments_statements,
    contractors_dataset,
    list_engine,
    num,
)
from tests._pg_helpers import client_datasource, pg_query_engine

postgresql_proc = factories.postgresql_proc(port=None)
postgresql = factories.postgresql("postgresql_proc")

#: Keeps the contractors holding a ``go`` element: Ann and Eve.
MANY_ELEMENTS = "count(contractors.skills.*, partition_by=contractors.skills.value) > 2"
MANY_ELEMENTS_COMPUTED_KEY = "count(contractors.skills.*, partition_by=upper(contractors.skills.value)) > 2"
#: Keeps Bob (20 > 15) and Eve (50 > 30).
ABOVE_SKILL_AVG = "contractors.rate > avg(contractors.rate, partition_by=contractors.skills.value)"


@pytest.fixture(scope="module")
async def engine() -> AsyncGenerator[SlayerQueryEngine]:
    async with list_engine() as e:
        yield e


def _per_team(predicate: str) -> dict[str, Any]:
    return {"population": "contractors", "dimensions": ["contractors.team"],
            "metrics": [{"metric": "count(contractors.*)", "alias": "n"}], "filter": [predicate]}


def _per_assignment(predicate: str) -> dict[str, Any]:
    return {"population": "assignments", "dimensions": ["assignments.id"],
            "metrics": [{"metric": "count(assignments.*)", "alias": "n"}], "filter": [predicate]}


def _cells(resp: SlayerResponse, key: str) -> dict[Any, Any]:
    """One cell per ``key`` value, projecting nothing beyond ``key`` and ``n``."""
    assert all(set(r) == {key, "n"} for r in resp.data), resp.data
    assert len({r[key] for r in resp.data}) == len(resp.data), resp.data
    return {r[key]: num(r["n"]) for r in resp.data}


class TestTheOnlyHop:
    @pytest.mark.parametrize("predicate", [MANY_ELEMENTS, MANY_ELEMENTS_COMPUTED_KEY], ids=["element", "computed"])
    async def test_a_count_keyed_by_the_element(self, engine: SlayerQueryEngine, predicate: str) -> None:
        resp = await engine.execute(_per_team(predicate))
        assert _cells(resp, "contractors.team") == {"A": 1.0, "B": 1.0}

    async def test_a_parent_field_compared_with_an_element_keyed_average(self, engine: SlayerQueryEngine) -> None:
        got = _cells(await engine.execute(_per_team(ABOVE_SKILL_AVG)), "contractors.team")
        oracle = _cells(await engine.execute(_per_team("contractors.id IN (2, 5)")), "contractors.team")
        assert got == oracle == {"A": 1.0, "B": 1.0}


async def test_a_further_hop_keeps_the_assignments_of_ann_and_eve(engine: SlayerQueryEngine) -> None:
    resp = await engine.execute(_per_assignment(MANY_ELEMENTS))
    assert {int(k): v for k, v in _cells(resp, "assignments.id").items()} == {1: 1.0, 2: 1.0, 5: 1.0}


@pytest.fixture
async def pg(postgresql, tmp_path) -> AsyncGenerator[SlayerQueryEngine]:
    cur = postgresql.cursor()
    for stmt in [*contractors_statements(dialect="postgres"), *assignments_statements(dialect="postgres")]:
        cur.execute(stmt)
    postgresql.commit()
    datasets = [contractors_dataset(data_source="pg"), assignments_dataset(data_source="pg")]
    async with pg_query_engine(client_datasource(postgresql.info), base_dir=str(tmp_path), datasets=datasets) as e:
        yield e


async def test_a_further_hop_on_postgres(pg: SlayerQueryEngine) -> None:
    resp = await pg.execute(_per_assignment(MANY_ELEMENTS))
    assert {int(k): v for k, v in _cells(resp, "assignments.id").items()} == {1: 1.0, 2: 1.0, 5: 1.0}
