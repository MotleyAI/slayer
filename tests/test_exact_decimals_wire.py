"""The Postgres wire carries a ``Decimal`` column as ``numeric`` and Arrow Flight SQL as ``decimal128(38, 9)``
(spec: queries/exact-decimals › Wire surfaces carry a Decimal column as a decimal)."""

from __future__ import annotations

import asyncio
import json
import struct
from collections.abc import Iterator
from decimal import Decimal, localcontext
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from slayer.core.enums import DataType
from slayer.core.errors import WireDecimalRangeError
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.flight.handlers import _fixed_decimal as fixed_decimal
from slayer.pg_facade.protocol import OID_FLOAT8, OID_NUMERIC, OID_TEXT
from slayer.pg_facade.types import value_from_binary, value_to_binary, value_to_text
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev2172_fixtures import FacadeStore, Servers, serve
from tests._engine_helpers import seed_tables
from tests._exact_decimal_fixtures import ROWS, big_dataset
from tests._wire_fixtures import TYPE_NAME_KEY, field_metadata, flight_run, flight_tables, pg_run

DS = "decimals"
DECIMAL_128 = pa.decimal128(38, 9)
_TABLES = {
    "big": ("id VARCHAR PRIMARY KEY, amount DECIMAL(38,10), small DECIMAL(7,2), ratio DOUBLE, qty INTEGER", ROWS),
    "wide": ("id INTEGER PRIMARY KEY, widest DECIMAL(38,0)", [(1, str(10 ** 30))]),
    "gaps": ("id INTEGER PRIMARY KEY, v DECIMAL(10,2)", [(1, None), (2, "1.50")]),
}


def _keyed(name: str, column: str) -> SlayerDataset:
    return SlayerDataset(name=name, sql_table=name, data_source=DS, fields=[
        DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
        DatasetField(name=column, datatype=DataType.DECIMAL)])


async def _store(base: Path) -> FacadeStore:
    db = str(base / "decimals.duckdb")
    seed_tables(db, _TABLES)
    datasource = DatasourceConfig(name=DS, type="duckdb", database=db)
    storage = YAMLStorage(base_dir=str(base / "store"))
    await storage.save_datasource(datasource)
    for dataset in (big_dataset(data_source=DS), _keyed("wide", "widest"), _keyed("gaps", "v")):
        await storage.save_dataset(dataset)
    return FacadeStore(storage=storage, datasource=datasource)


@pytest.fixture(scope="module")
def servers(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Servers]:
    pytest.importorskip("duckdb")
    with serve(asyncio.run(_store(tmp_path_factory.mktemp("decimal_wire")))) as running:
        yield running


def _pg(servers: Servers, sql: str) -> Any:
    return pg_run(servers.pg_port, sql, dbname=DS)


def _flight(servers: Servers, sql: str) -> pa.Table:
    return flight_run(servers.flight_port, sql)


# --------------------------------------------------------------------------- #
# Postgres wire
# --------------------------------------------------------------------------- #
def test_the_postgres_wire_sends_every_digit(servers: Servers) -> None:
    result = _pg(servers, "SELECT sum(amount) AS s FROM big")
    assert result.type_codes == [OID_NUMERIC]
    ((value,),) = result.rows
    assert isinstance(value, Decimal), value
    assert str(value) == "12345678901234567.3000000006", value


def test_a_row_description_types_decimal_columns_numeric(servers: Servers) -> None:
    result = _pg(servers, "SELECT amount, small, ratio FROM big")
    assert result.type_codes == [OID_NUMERIC, OID_NUMERIC, OID_FLOAT8]
    assert {r[0] for r in result.rows} == {Decimal("12345678901234567.0000000001"), Decimal("0.1000000002"),
                                           Decimal("0.2000000003")}


def test_the_postgres_catalog_agrees_with_the_row_description(servers: Servers) -> None:
    udt = dict(_pg(servers, "SELECT column_name, udt_name FROM information_schema.columns "
                            "WHERE table_name = 'big'").rows)
    assert (udt["amount"], udt["small"], udt["ratio"]) == ("numeric", "numeric", "float8")
    attributes = dict(_pg(servers, "SELECT a.attname, a.atttypid FROM pg_attribute a "
                                   "JOIN pg_class c ON a.attrelid = c.oid WHERE c.relname = 'big' AND a.attnum > 0").rows)
    assert (attributes["amount"], attributes["small"], attributes["ratio"]) == (OID_NUMERIC, OID_NUMERIC, OID_FLOAT8)


def test_the_postgres_wire_sends_a_wide_decimal_whole(servers: Servers) -> None:
    assert _pg(servers, "SELECT widest FROM wide").rows == [(Decimal(10 ** 30),)]


# --------------------------------------------------------------------------- #
# Arrow Flight SQL
# --------------------------------------------------------------------------- #
def test_flight_get_tables_types_a_decimal_as_decimal128(servers: Servers) -> None:
    schema = flight_tables(servers.flight_port)[(DS, "big")]
    for name in ("amount", "small"):
        assert schema.field(name).type == DECIMAL_128, name
        assert field_metadata(schema.field(name), TYPE_NAME_KEY) == "DECIMAL", name
    assert schema.field("ratio").type == pa.float64()
    assert field_metadata(schema.field("ratio"), TYPE_NAME_KEY) == "DOUBLE"


def test_flight_rounds_at_nine_digits(servers: Servers) -> None:
    table = _flight(servers, "SELECT sum(amount) AS a, sum(small) AS b FROM big")
    assert [f.type for f in table.schema] == [DECIMAL_128, DECIMAL_128]
    assert [field_metadata(f, TYPE_NAME_KEY) for f in table.schema] == ["DECIMAL", "DECIMAL"]
    (row,) = table.to_pylist()
    assert (str(row["a"]), str(row["b"])) == ("12345678901234567.300000001", "14.340000000")


def test_flight_refuses_a_value_too_wide_naming_the_column(servers: Servers) -> None:
    with pytest.raises(pa.ArrowInvalid) as info:
        _flight(servers, "SELECT widest FROM wide")
    assert "widest" in str(info.value), str(info.value)


# --------------------------------------------------------------------------- #
# NULLs and lists, on both wires
# --------------------------------------------------------------------------- #
def test_a_null_decimal_stays_null(servers: Servers) -> None:
    pg = _pg(servers, "SELECT v FROM gaps")
    assert pg.type_codes == [OID_NUMERIC]
    assert sorted(pg.rows, key=lambda r: r[0] is not None) == [(None,), (Decimal("1.50"),)]
    table = _flight(servers, "SELECT v FROM gaps")
    assert table.schema.field("v").type == DECIMAL_128
    assert sorted(table.column("v").to_pylist(), key=lambda v: v is not None) == [None, Decimal("1.500000000")]


def _decimal_list(text: Any) -> list[Decimal]:
    assert isinstance(text, str), text
    assert "10.00" in text, text
    return json.loads(text, parse_float=Decimal)


def test_a_list_of_decimals_travels_as_its_json_text(servers: Servers) -> None:
    expected = [Decimal("1.01"), Decimal("3.33"), Decimal("10.00")]
    pg = _pg(servers, "SELECT collect(small) AS c FROM big")
    assert pg.type_codes == [OID_TEXT]
    assert _decimal_list(pg.rows[0][0]) == expected
    table = _flight(servers, "SELECT collect(small) AS c FROM big")
    assert table.schema.field("c").type == pa.utf8()
    assert _decimal_list(table.column("c").to_pylist()[0]) == expected


@pytest.mark.parametrize("text", ["12345678901234567.3000000006", "0", "-0.13", "10.00", "0.0001", "1E+30",
                                  "Infinity", "-Infinity", "9" * 4301, "-0." + "1" * 5000],
                         ids=lambda text: text if len(text) < 40 else f"{len(text)}-chars")
def test_binary_numeric_keeps_the_value(text: str) -> None:
    value = Decimal(text)
    assert value_from_binary(value_to_binary(value, OID_NUMERIC) or b"", OID_NUMERIC) == value


def test_binary_numeric_keeps_nan_apart_from_infinity() -> None:
    signs = {text: struct.unpack_from(">H", value_to_binary(Decimal(text), OID_NUMERIC) or b"", 4)[0]
             for text in ("NaN", "Infinity", "-Infinity")}
    assert signs == {"NaN": 0xC000, "Infinity": 0xD000, "-Infinity": 0xF000}
    assert value_from_binary(value_to_binary(Decimal("NaN"), OID_NUMERIC) or b"", OID_NUMERIC).is_nan()


@pytest.mark.parametrize("text", ["1E70", "-1E+100", "100000000000000000000000000000"])
def test_flight_refuses_a_value_past_its_integer_digits(text: str) -> None:
    value = Decimal(text)
    with pytest.raises(WireDecimalRangeError):
        fixed_decimal(value, column="c")


@pytest.mark.parametrize("text", ["NaN", "Infinity", "-Infinity"])
def test_flight_refuses_a_non_finite_value_by_name(text: str) -> None:
    value = Decimal(text)
    with pytest.raises(WireDecimalRangeError, match=rf"holds {text}, which is not a finite number") as raised:
        fixed_decimal(value, column="c")
    assert raised.value.column == "c"


def test_flight_keeps_the_widest_value_under_a_narrow_context() -> None:
    widest = Decimal("9" * 29)
    with localcontext(prec=28):
        assert fixed_decimal(widest, column="c") == widest


def test_a_catalog_query_rounds_at_nine_digits(servers: Servers) -> None:
    table = _flight(servers, "SELECT CAST(1.1234567891 AS DECIMAL(20,10)) AS n FROM pg_catalog.pg_type LIMIT 1")
    assert table.schema.field("n").type == DECIMAL_128
    assert str(table.column("n").to_pylist()[0]) == "1.123456789"


def test_text_numeric_has_no_exponent() -> None:
    assert value_to_text(Decimal("1E+30"), OID_NUMERIC) == b"1" + b"0" * 30
