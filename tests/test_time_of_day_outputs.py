"""A time-of-day column on the typed outputs: Arrow Flight, the Postgres wire and the wire catalogs (spec:
queries/time-of-day › A time-of-day result is a time of day)."""

from __future__ import annotations

import asyncio
import datetime as dt
import struct
from collections.abc import Iterator

import pyarrow as pa
import pytest

from slayer.core.enums import DataType
from slayer.facade.datatypes import datatype_to_jdbc
from slayer.flight.types import arrow_to_datatype, datatype_to_arrow
from slayer.pg_facade import protocol as proto
from slayer.pg_facade import types as pg
from tests._dev2172_fixtures import DS, FacadeStore, Servers, build_store, flight_query, pg_query, serve
from tests._wire_fixtures import TYPE_NAME_KEY, field_metadata, flight_tables, pg_run

OID_TIME = 1083
TEN_THIRTY = dt.time(10, 30)
FRACTION = dt.time(10, 30, 0, 123456)
MICROS = 37_800_000_000  # 10:30:00 since midnight
#: ``shifts`` id → its start.
STARTS: dict[int, dt.time | None] = {1: TEN_THIRTY, 2: FRACTION, 3: dt.time(0, 0), 4: dt.time(23, 59, 59, 999999),
                                     5: None}
EXTRA = [
    "CREATE TABLE shifts (id INTEGER PRIMARY KEY, starts_at TIME, label VARCHAR)",
    "INSERT INTO shifts VALUES " + ", ".join(
        f"({i}, {'NULL' if t is None else repr(t.isoformat())}, 's{i}')" for i, t in STARTS.items()),
]


@pytest.fixture(scope="module")
def store(tmp_path_factory: pytest.TempPathFactory) -> FacadeStore:
    return asyncio.run(build_store(tmp_path_factory.mktemp("time-of-day"), extra=EXTRA))


@pytest.fixture(scope="module")
def servers(store: FacadeStore) -> Iterator[Servers]:
    with serve(store) as running:
        yield running


class TestFlight:
    def test_forward(self) -> None:
        assert datatype_to_arrow(DataType.TIME) == pa.time64("us")

    @pytest.mark.parametrize("arrow_type", [pa.time64("us"), pa.time64("ns"), pa.time32("s"), pa.time32("ms")])
    def test_reverse(self, arrow_type: pa.DataType) -> None:
        assert arrow_to_datatype(arrow_type) is DataType.TIME

    def test_round_trip(self) -> None:
        assert arrow_to_datatype(datatype_to_arrow(DataType.TIME)) is DataType.TIME

    def test_a_row_carries_a_microsecond_time(self, servers: Servers) -> None:
        table = flight_query(servers.flight_port, "SELECT id, starts_at FROM shifts")
        assert table.schema.field("starts_at").type == pa.time64("us")
        assert {r["id"]: r["starts_at"] for r in table.to_pylist()} == STARTS


class TestPostgresWire:
    def test_the_type_is_time(self) -> None:
        assert proto.OID_TIME == OID_TIME
        assert pg.datatype_to_oid(DataType.TIME) == OID_TIME

    def test_a_projection_is_described_as_time(self, servers: Servers) -> None:
        result = pg_query(servers.pg_port, "SELECT id, starts_at FROM shifts")
        assert result.type_codes[1] == OID_TIME
        assert dict(result.rows) == STARTS

    @pytest.mark.parametrize(("value", "text"), [
        (TEN_THIRTY, b"10:30:00"), (FRACTION, b"10:30:00.123456"), (dt.time(0, 0), b"00:00:00"),
        (dt.time(9, 5, 7), b"09:05:07"),
    ])
    def test_text_form(self, value: dt.time, text: bytes) -> None:
        assert pg.value_to_text(value, OID_TIME) == text

    @pytest.mark.parametrize(("value", "micros"), [
        (TEN_THIRTY, MICROS), (FRACTION, MICROS + 123456), (dt.time(0, 0), 0),
        (dt.time(23, 59, 59, 999999), 86_399_999_999),
    ])
    def test_binary_form(self, value: dt.time, micros: int) -> None:
        encoded = pg.value_to_binary(value, OID_TIME)
        assert encoded is not None
        assert encoded == struct.pack(">q", micros)
        assert pg.value_from_binary(encoded, OID_TIME) == value

    def test_null(self) -> None:
        assert pg.value_to_text(None, OID_TIME) is None
        assert pg.value_to_binary(None, OID_TIME) is None

    @pytest.mark.parametrize(("text", "value"), [
        (b"10:30:00", TEN_THIRTY), (b"10:30", TEN_THIRTY), (b"10:30:00.123456", FRACTION),
    ])
    def test_a_text_parameter(self, text: bytes, value: dt.time) -> None:
        assert pg.value_from_text(text, OID_TIME) == value

    def test_a_binary_parameter(self) -> None:
        assert pg.value_from_binary(struct.pack(">q", MICROS), OID_TIME) == TEN_THIRTY

    @pytest.mark.parametrize("micros", [86_400_000_000, 90_000_000_000, -1])
    def test_a_binary_parameter_outside_the_day_is_refused(self, micros: int) -> None:
        encoded = struct.pack(">q", micros)
        with pytest.raises(ValueError, match="not a time of day"):
            pg.value_from_binary(encoded, OID_TIME)

    def test_the_last_microsecond_is_a_binary_parameter(self) -> None:
        assert pg.value_from_binary(struct.pack(">q", 86_399_999_999), OID_TIME) == dt.time(23, 59, 59, 999999)

    @pytest.mark.parametrize(("value", "shift"), [(TEN_THIRTY, 1), (FRACTION, 2)])
    def test_a_bound_time_is_a_time_literal(self, servers: Servers, value: dt.time, shift: int) -> None:
        result = pg_run(servers.pg_port, "SELECT id FROM shifts WHERE starts_at = $1", [value], dbname=DS)
        assert result.rows == [(shift,)]


class TestCatalog:
    def test_jdbc_name(self) -> None:
        assert datatype_to_jdbc(DataType.TIME) == "TIME"

    def test_information_schema_columns(self, servers: Servers) -> None:
        rows = pg_query(servers.pg_port, "SELECT column_name, data_type, udt_name FROM information_schema.columns "
                                         f"WHERE table_schema = '{DS}' AND table_name = 'shifts'").rows
        assert {c: (d, u) for c, d, u in rows}["starts_at"] == ("time", "time")

    def test_flight_table_schema(self, servers: Servers) -> None:
        field = flight_tables(servers.flight_port)[(DS, "shifts")].field("starts_at")
        assert field.type == pa.time64("us")
        assert field_metadata(field, TYPE_NAME_KEY) == "TIME"

    def test_pg_catalog_relations(self, servers: Servers) -> None:
        assert pg_query(servers.pg_port, f"SELECT typname, typlen FROM pg_type WHERE oid = {OID_TIME}").rows == [
            ("time", 8)]
        rows = pg_query(servers.pg_port, "SELECT a.attname, a.atttypid FROM pg_attribute a "
                                         "JOIN pg_class c ON a.attrelid = c.oid "
                                         "JOIN pg_namespace n ON c.relnamespace = n.oid "
                                         f"WHERE n.nspname = '{DS}' AND c.relname = 'shifts' AND a.attnum > 0").rows
        attributes = dict(rows)
        assert attributes["starts_at"] == OID_TIME
        assert attributes["label"] == proto.OID_TEXT
