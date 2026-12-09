"""Spec: queries/joined-relations › the native join-type matrix on Postgres (a throwaway ``pytest-postgresql`` server)."""

from __future__ import annotations

from collections.abc import AsyncGenerator, Sequence
from typing import Any

import pytest
import pytest_asyncio
from pydantic import BaseModel, ConfigDict

from slayer.core.models import DatasourceConfig
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2501_fixtures import dept_emp, join, joined, self_join
from tests._ossie_gate_fixtures import Placement, query_engine, query_fixture, seed_statements
from tests._pg_helpers import pg_database
from tests._slayer_sql_fixtures import assert_rows, result_rows

pytest.importorskip("pytest_postgresql")

from pytest_postgresql import factories  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above

postgresql_proc = factories.postgresql_proc(port=None)
postgresql = factories.postgresql("postgresql_proc")
MODULE_LOOP = pytest.mark.asyncio(loop_scope="module")
PLACEMENT = Placement(engine="postgres")


class PgProvider(BaseModel):
    """A seeded throwaway Postgres database, as the gate's provider."""

    model_config = ConfigDict(frozen=True)

    ds: DatasourceConfig

    @property
    def placement(self) -> Placement:
        return PLACEMENT

    def run(self, statements: Sequence[str]) -> None:
        raise NotImplementedError(f"seeded once; {len(statements)} statement(s) refused")

    def fetch(self, sql: str) -> list[tuple[Any, ...]]:
        raise NotImplementedError(f"no read-back: {sql}")

    def datasource(self, name: str) -> DatasourceConfig:
        return self.ds.model_copy(update={"name": name})


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def scott(postgresql_proc: Any, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    with pg_database(postgresql_proc, statements=seed_statements(PLACEMENT, query_fixture()), name="scott") as ds:
        async with query_engine(PgProvider(ds=ds), tmp_path_factory.mktemp("pg_scott")) as engine:
            yield engine


@MODULE_LOOP
@pytest.mark.parametrize(("kind", "row", "count"), [
    ("inner", (13, 24025, 6, 19275), 13), ("left", (14, 29025, 6, 19275), 14), ("right", (13, 24025, 14, 29025), 21),
    ("full", (14, 29025, 14, 29025), 22), ("cross", (14, 29025, 14, 29025), 196),
])
async def test_each_join_type_of_a_self_join(scott: SlayerQueryEngine, kind: str, row: tuple, count: int) -> None:
    measures = await scott.execute({"population": self_join(kind),
                                    "metrics": ["e.emp_count", "e.sum_sal", "m.emp_count", "m.sum_sal"]})
    assert_rows(measures, [row], backend="postgres")
    raw = await scott.execute({"population": self_join(kind), "dimensions": ["e.ename", "m.ename"],
                               "distinct_dimension_values": False})
    assert len(raw.data) == count


@MODULE_LOOP
async def test_a_range_join(scott: SlayerQueryEngine) -> None:
    population = joined("emp", "e", join("inner", "salgrade", "s", on="e.sal BETWEEN s.losal AND s.hisal"))
    response = await scott.execute({"population": population, "dimensions": ["e.deptno"],
                                    "metrics": ["e.emp_count", "s.grade_count"],
                                    "order": [{"field": "e.deptno", "direction": "asc"}]})
    assert_rows(response, [(10, 3, 3), (20, 5, 2), (30, 6, 4)], backend="postgres")


@MODULE_LOOP
@pytest.mark.parametrize("condition", [{"using": ["deptno"]}, {"natural": True}], ids=["using", "natural"])
async def test_using_and_natural(scott: SlayerQueryEngine, condition: dict) -> None:
    response = await scott.execute({"population": joined("emp", "e", join("inner", "dept", "d", **condition)),
                                    "dimensions": ["d.dname"], "metrics": ["e.emp_count"],
                                    "order": [{"field": "d.dname", "direction": "asc"}]})
    assert_rows(response, [("ACCOUNTING", 3), ("RESEARCH", 5), ("SALES", 6)], backend="postgres")


@MODULE_LOOP
async def test_an_empty_group_keeps_the_empty_value(scott: SlayerQueryEngine) -> None:
    response = await scott.execute({"population": dept_emp(), "dimensions": ["d.dname"],
                                    "metrics": ["e.emp_count", "e.sum_sal"],
                                    "order": [{"field": "d.dname", "direction": "asc"}]})
    assert [(r[0], r[1], None if r[2] is None else float(r[2])) for r in result_rows(response)] == [
        ("ACCOUNTING", 3, 8750.0), ("OPERATIONS", 0, None), ("RESEARCH", 5, 10875.0), ("SALES", 6, 9400.0)]


@MODULE_LOOP
async def test_a_many_to_many_join_on_both_sides(scott: SlayerQueryEngine) -> None:
    population = joined("bonus", "b", join("inner", "emp", "e", on="b.ename = e.ename"),
                        join("left", "pet", "p", on="p.empno = e.empno"))
    response = await scott.execute({"population": population, "dimensions": ["e.ename"],
                                    "metrics": ["e.sum_sal", "b.bonus_count", "b.sum_bonus", "p.pet_count"],
                                    "order": [{"field": "e.ename", "direction": "asc"}]})
    assert_rows(response, [("JONES", 2975, 2, 500, 3), ("KING", 5000, 1, 1000, 0)], backend="postgres")


@MODULE_LOOP
async def test_the_engine_reads_scott(scott: SlayerQueryEngine) -> None:
    assert_rows(await scott.execute({"population": "emp", "metrics": ["emp.emp_count", "emp.sum_sal"]}),
                [(14, 29025)], backend="postgres")
