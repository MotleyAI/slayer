"""A dataset filter read by association runs on any ClickHouse server (spec: sql/statement-assembly › ClickHouse needs
no server version, setting or privilege)."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator, Callable, Iterator

import pytest

from slayer.core.models import DatasourceConfig
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.database.client import ExecutionResult, SlayerSQLClient
from slayer.storage.yaml_storage import YAMLStorage
from tests._ch_fake_http import CORRELATED_SETTING, FakeClickHouse, fake_ch_engine, route_engine
from tests._dev2210_fixtures import table_datasets
from tests._to_many_restrictions import outer_reads

UPS = SlayerQuery.model_validate({"population": "ups_orders", "dimensions": ["ups_orders.id"]})
DONE = SlayerQuery.model_validate({"population": "returns", "dimensions": ["returns.id", "done_orders.status"]})


@pytest.fixture
def serve(monkeypatch: pytest.MonkeyPatch) -> Iterator[Callable[[str], FakeClickHouse]]:
    """``serve(version)`` routes every ClickHouse client to a fake server reporting ``version``."""
    with contextlib.ExitStack() as stack:
        async def no_execute(self, sql, timeout_seconds=120):  # NOSONAR(S7503) — must stay async
            return ExecutionResult(rows=[])

        monkeypatch.setattr(SlayerSQLClient, "execute", no_execute)

        def start(version: str) -> FakeClickHouse:
            fake = FakeClickHouse(version=version)
            route_engine(monkeypatch, stack.enter_context(fake_ch_engine(fake)))
            return fake

        yield start


@pytest.fixture
async def engine(tmp_path) -> AsyncIterator[SlayerQueryEngine]:
    storage = YAMLStorage(base_dir=str(tmp_path / "store"))
    await storage.save_datasource(DatasourceConfig(name="test", type="clickhouse"))
    for model in table_datasets():
        await storage.save_dataset(model, _validate=False)
    eng = SlayerQueryEngine(storage=storage)
    try:
        yield eng
    finally:
        eng.close()


@pytest.mark.parametrize("version", ["25.3.1.100", "25.4.1.100"])
async def test_an_associated_filter_runs_uncorrelated_on_any_version(serve, engine, version: str):
    fake = serve(version)
    sql = (await engine.execute(UPS, dry_run=True)).sql
    assert sql is not None
    assert not outer_reads(sql, read="clickhouse"), sql
    assert CORRELATED_SETTING not in sql
    assert fake.correlated_checks() == 0


async def test_inlined_filter_needs_no_probe(serve, engine):
    fake = serve("25.3.1.100")
    sql = (await engine.execute(DONE, dry_run=True)).sql
    assert sql is not None
    assert CORRELATED_SETTING not in sql
    assert fake.permission_checks() == 0
