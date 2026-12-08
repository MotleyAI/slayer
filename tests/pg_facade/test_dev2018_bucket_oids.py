"""A bucket select item is described with the bucket's type, and its executed value encodes under that OID."""

from __future__ import annotations

import struct
from datetime import date, datetime
from typing import Any

import pytest

from slayer.engine.query_engine import SlayerQueryEngine
from slayer.pg_facade import types as t
from slayer.pg_facade.protocol import OID_DATE, OID_TIMESTAMP
from tests._dev2018_fixtures import lt_engine

_PG_EPOCH = datetime(2000, 1, 1)


async def _described_oids(engine: SlayerQueryEngine, sql: str) -> list[int]:
    """The OID of each output column ``describe_slayer_sql`` types."""
    columns: list[Any] = await getattr(engine, "describe_slayer_sql")(sql)
    return [t.datatype_to_oid(column.datatype) for column in columns]


@pytest.mark.parametrize(("unit", "column", "oid"), [
    ("month", "d", OID_DATE),
    ("hour", "d", OID_TIMESTAMP),
    ("month", "ts", OID_TIMESTAMP),
    ("day", "ts", OID_TIMESTAMP),
])
async def test_bucket_projection_oid(unit: str, column: str, oid: int) -> None:
    async with lt_engine("duckdb") as engine:
        assert await _described_oids(engine, f"SELECT date_trunc('{unit}', {column}) AS b FROM bk") == [oid]


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
@pytest.mark.parametrize(("unit", "oid", "text", "binary"), [
    ("month", OID_DATE, b"2024-06-01", struct.pack(">i", (date(2024, 6, 1) - _PG_EPOCH.date()).days)),
    ("hour", OID_TIMESTAMP, b"2024-06-15 00:00:00",
     struct.pack(">q", int((datetime(2024, 6, 15) - _PG_EPOCH).total_seconds()) * 1_000_000)),
], ids=["month", "hour"])
async def test_executed_bucket_encodes_under_its_oid(backend: str, unit: str, oid: int, text: bytes,
                                                     binary: bytes) -> None:
    sql = f"SELECT id, date_trunc('{unit}', d) AS b FROM bk WHERE id = 1"
    async with lt_engine(backend) as engine:
        out_oid = (await _described_oids(engine, sql))[1]
        assert out_oid == oid
        response = await engine.execute_slayer_sql(sql)
    [row] = response.data
    assert t.value_to_text(row["b"], out_oid) == text
    assert t.value_to_binary(row["b"], out_oid) == binary
