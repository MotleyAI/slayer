"""Spec: lang/query-results and lang/relations on Postgres (a throwaway ``pytest-postgresql`` server): windows over the
final groups, QUALIFY, and UNNEST of a list and of a relationship."""

from __future__ import annotations

from collections.abc import AsyncGenerator, Sequence
from typing import Any

import pytest
import pytest_asyncio
from pydantic import BaseModel, ConfigDict

from slayer.core.models import DatasourceConfig
from slayer.engine.query_engine import SlayerQueryEngine
from tests._ossie_gate_fixtures import Placement, gate_engine, query_engine, query_fixture, seed_statements
from tests._pg_helpers import pg_database
from tests._slayer_sql_fixtures import assert_rows, run
from tests._slayer_sql_shop import CUSTOMERS, ORDERS
from tests._slayer_sql_unnest_fixtures import SHOP_DS, unnest_datasets

pytest.importorskip("pytest_postgresql")

from pytest_postgresql import factories  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above

postgresql_proc = factories.postgresql_proc(port=None)
MODULE_LOOP = pytest.mark.asyncio(loop_scope="module")
PLACEMENT = Placement(engine="postgres")
PG_TAGS = {1: "ARRAY['a', 'b']", 2: "ARRAY['b', 'b', NULL]", 3: "'{}'::TEXT[]", 4: "NULL"}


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


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def shop(postgresql_proc: Any, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    statements = [*seed_statements(PLACEMENT, [ORDERS, CUSTOMERS]), "ALTER TABLE customers ADD COLUMN tags TEXT[]",
                  *(f"UPDATE customers SET tags = {value} WHERE id = {key}" for key, value in PG_TAGS.items())]
    with pg_database(postgresql_proc, statements=statements, name="shop") as ds:
        async with gate_engine(PgProvider(ds=ds), tmp_path_factory.mktemp("pg_shop"), data_source=SHOP_DS,
                               datasets=unnest_datasets(lists=True)) as engine:
            yield engine


SCOTT = {
    "a window over the groups having keeps": (
        "SELECT deptno, AGG(sum_sal) AS s, RANK() OVER (ORDER BY AGG(sum_sal) DESC) AS r FROM scott_model.emp "
        "GROUP BY deptno HAVING AGG(sum_sal) < 10000 ORDER BY deptno", [(10, 8750, 2), (30, 9400, 1)]),
    "a window over every grouping set's rows": (
        "SELECT deptno, AGG(sum_sal) AS s, RANK() OVER (ORDER BY AGG(sum_sal) DESC) AS r FROM scott_model.emp "
        "GROUP BY ROLLUP (deptno) ORDER BY deptno NULLS LAST",
        [(10, 8750, 4), (20, 10875, 2), (30, 9400, 3), (None, 29025, 1)]),
    "qualify over a row-level window": (
        "SELECT ename FROM scott_model.emp WHERE deptno = 10 QUALIFY RANK() OVER (ORDER BY sal DESC) <= 2 "
        "ORDER BY ename", [("CLARK",), ("KING",)]),
    "qualify before distinct and limit": (
        "SELECT DISTINCT deptno FROM scott_model.emp "
        "QUALIFY ROW_NUMBER() OVER (PARTITION BY deptno ORDER BY sal DESC, ename) = 1 ORDER BY deptno LIMIT 2",
        [(10,), (20,)]),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(SCOTT))
async def test_scott(scott: SlayerQueryEngine, name: str) -> None:
    text, rows = SCOTT[name]
    assert_rows(await run(scott, text), rows, backend="postgres")


SHOP = {
    "a list's elements": (
        "SELECT tag, COUNT(*) AS n, AGG(c.customer_count) AS k FROM customers c CROSS JOIN UNNEST(c.tags) AS u(tag) "
        "GROUP BY tag ORDER BY tag", [("a", 1, 1), ("b", 3, 2)]),
    "a relationship's rows": (
        "SELECT c.region, COUNT(*) AS n, AGG(o.revenue) AS rev, AGG(c.customer_count) AS k FROM customers c "
        "CROSS JOIN UNNEST(c.orders) AS o GROUP BY c.region ORDER BY c.region",
        [("APAC", 1, 210.0, 1), ("EU", 4, 247.5, 2), ("US", 2, 68.0, 1)]),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(SHOP))
async def test_shop(shop: SlayerQueryEngine, name: str) -> None:
    text, rows = SHOP[name]
    assert_rows(await run(shop, text), rows, backend="postgres")
