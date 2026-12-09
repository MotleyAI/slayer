"""Both wire servers over the store of an engine a test already holds, for use inside an async test."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncGenerator
from typing import Any, cast

import pyarrow as pa
from pydantic import BaseModel

from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2172_fixtures import FacadeStore, PgResult, serve
from tests._wire_fixtures import flight_run, pg_run


class Wire(BaseModel):
    """The two doors; each call runs its blocking client off the loop."""

    pg_port: int
    flight_port: int
    data_source: str

    async def pg(self, sql: str) -> PgResult:
        return await asyncio.to_thread(pg_run, self.pg_port, sql, dbname=self.data_source)

    async def flight(self, sql: str) -> pa.Table:
        return await asyncio.to_thread(flight_run, self.flight_port, sql)


@contextlib.asynccontextmanager
async def wire_of(engine: SlayerQueryEngine, *, data_source: str) -> AsyncGenerator[Wire]:
    """Servers over ``engine``'s storage; use it as the test's last step, since leaving it releases the
    datasource's database engine."""
    datasource = await engine.storage.get_datasource(data_source)
    assert datasource is not None, data_source
    store = FacadeStore(storage=cast(Any, engine.storage).inner, datasource=datasource)
    with serve(store) as running:
        yield Wire(pg_port=running.pg_port, flight_port=running.flight_port, data_source=data_source)
