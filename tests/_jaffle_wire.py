"""The ``jaffle`` DuckDB store behind a Flight handler set and a scripted Postgres-wire session, for tests that
only need a wire statement to run (usage reporting)."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pytest

from slayer.database import engine_factory
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.flight.handlers import FlightHandlers
from slayer.storage.yaml_storage import YAMLStorage
from tests.pg_facade._stores import build_store
from tests.pg_facade.test_connection import _run

PG_QUERY = "SELECT SUM(revenue) FROM orders"
FLIGHT_QUERY = "SELECT SUM(revenue) FROM jaffle.orders"


def jaffle_fixtures() -> tuple[Any, Any]:
    """Module fixture ``jaffle`` (the stored datasource's storage) and fixture ``handlers`` (Flight handlers over it)."""

    @pytest.fixture(scope="module", name="jaffle")
    def jaffle(tmp_path_factory: pytest.TempPathFactory) -> Iterator[YAMLStorage]:
        store = build_store(tmp_path_factory.mktemp("jaffle_wire"))
        yield store.storage
        engine_factory.invalidate_engine(store.datasource)

    @pytest.fixture(name="handlers")
    def handlers(jaffle: YAMLStorage) -> Iterator[FlightHandlers]:
        engine = SlayerQueryEngine(storage=jaffle)
        yield FlightHandlers(engine=engine)
        engine.close()

    return jaffle, handlers


async def pg_session(input_bytes: bytes, *, storage: YAMLStorage, engine: Any = None) -> None:
    """One Postgres-wire session over ``storage``; ``engine`` replaces the real one."""
    await _run(input_bytes, storage=storage, engine=engine)
