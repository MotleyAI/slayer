"""A filled inner level executes on a throwaway Postgres.

Spec: queries/partitioned-aggregates › A filled inner level crosses its fill set with the other keys' tuples.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

import pytest

from slayer.engine.query_engine import SlayerQueryEngine

from tests._dev1737_fixtures import TableSpec
from tests._dev2015_fixtures import spine_tables
from tests._pg_helpers import client_datasource, pg_query_engine
from tests._relative_grain_fixtures import FILL_CUSTOMERS, MONTH_TD, OD, cells, query, seed_datasets

pytest.importorskip("pytest_postgresql")

from pytest_postgresql import factories  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above

postgresql_proc = factories.postgresql_proc(port=None)
postgresql = factories.postgresql("postgresql_proc")

_PG_TYPES = {"INT": "INTEGER", "TEXT": "TEXT", "DATE": "DATE", "DOUBLE": "DOUBLE PRECISION", "TIMESTAMP": "TIMESTAMP"}


def _seed(cursor: Any, tables: list[TableSpec]) -> None:
    for t in tables:
        cursor.execute(f"CREATE TABLE {t.name} ({', '.join(f'{c} {_PG_TYPES[k]}' for c, k in t.columns)})")
        if t.rows:
            cursor.executemany(f"INSERT INTO {t.name} VALUES ({', '.join(['%s'] * len(t.columns))})", t.rows)


@pytest.fixture
async def pg_engine(postgresql, tmp_path) -> AsyncIterator[SlayerQueryEngine]:
    _seed(postgresql.cursor(), spine_tables())
    postgresql.commit()
    datasets = [d.model_copy(update={"data_source": "pg"}) for d in seed_datasets()]
    async with pg_query_engine(client_datasource(postgresql.info), base_dir=str(tmp_path),
                               datasets=datasets) as engine:
        yield engine


async def test_a_fill_executes_on_postgres(pg_engine: SlayerQueryEngine) -> None:
    metric = f"avg(coalesce(sum(orders.amount, partition_by=plus({FILL_CUSTOMERS})), 0))"
    resp = await pg_engine.execute(query(metric, time_dimensions=[MONTH_TD]))
    assert cells(resp, by=[OD]) == {"2025-01": 50.0, "2025-02": 70 / 3}
