"""``ARRAY_AGG``'s SQL value on a real Postgres (spec: aggregations/array-agg)."""

import pytest
from pytest_postgresql import factories

from tests._array_agg_fixtures import check_array_agg, orders_dataset, orders_statements
from tests._pg_helpers import client_datasource, pg_query_engine

postgresql_proc = factories.postgresql_proc(port=None)
postgresql = factories.postgresql("postgresql_proc")


@pytest.fixture
async def pg(postgresql, tmp_path):
    cur = postgresql.cursor()
    for stmt in orders_statements(dialect="postgres"):
        cur.execute(stmt)
    postgresql.commit()
    ds = client_datasource(postgresql.info)
    async with pg_query_engine(ds, base_dir=str(tmp_path), datasets=[orders_dataset(data_source="pg")]) as engine:
        yield engine


async def test_same_value_on_postgres(pg) -> None:
    """Spec: Same value on every supporting database."""
    await check_array_agg(pg)
