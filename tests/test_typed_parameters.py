"""Spec: lang/surfaces › Positional values cross JSON as scalars or typed values — the one reader and one writer.

``read_parameters`` reads the JSON form for MCP, REST and the CLI; ``write_parameters`` writes it for the remote client.
"""

from __future__ import annotations

import datetime
import sys
from decimal import Decimal
from typing import Any

import pytest

from slayer.core import format as value_codec
from slayer.core.errors import SlayerError

PLUS_TWO = datetime.timezone(datetime.timedelta(hours=2))


def read(values: list[Any]) -> list[Any]:
    return getattr(value_codec, "read_parameters")(values)


def write(values: list[Any]) -> list[Any]:
    return getattr(value_codec, "write_parameters")(values)


@pytest.mark.parametrize(("given", "want"), [
    pytest.param("KING", "KING", id="text"),
    pytest.param("1981-06-01", "1981-06-01", id="a date-like string stays text"),
    pytest.param("12.5", "12.5", id="a number-like string stays text"),
    pytest.param(10, 10, id="integer"),
    pytest.param(1250.5, 1250.5, id="float"),
    pytest.param(True, True, id="boolean"),
    pytest.param(None, None, id="null"),
])
def test_a_json_scalar_is_the_value_it_is(given: Any, want: Any) -> None:
    [value] = read([given])
    assert value == want
    assert type(value) is type(want)


@pytest.mark.parametrize(("given", "want"), [
    pytest.param({"type": "date", "value": "1981-06-01"}, datetime.date(1981, 6, 1), id="date"),
    pytest.param({"type": "time", "value": "10:00:00"}, datetime.time(10, 0), id="time"),
    pytest.param({"type": "timestamp", "value": "1981-06-01T10:00:00"}, datetime.datetime(1981, 6, 1, 10, 0),
                 id="timestamp"),
    pytest.param({"type": "timestamptz", "value": "1981-06-01T10:00:00+02:00"},
                 datetime.datetime(1981, 6, 1, 10, 0, tzinfo=PLUS_TWO), id="zoned timestamp"),
    pytest.param({"type": "decimal", "value": "12345678901234.5678"}, Decimal("12345678901234.5678"), id="decimal"),
])
def test_a_typed_value_is_a_value_of_its_type(given: dict[str, str], want: Any) -> None:
    [value] = read([given])
    assert value == want
    assert type(value) is type(want)


def test_a_zoned_timestamp_keeps_its_offset() -> None:
    [value] = read([{"type": "timestamptz", "value": "1981-06-01T10:00:00+02:00"}])
    assert value.utcoffset() == datetime.timedelta(hours=2)


def test_a_decimal_keeps_every_digit() -> None:
    [value] = read([{"type": "decimal", "value": "12345678901234.5678"}])
    assert str(value) == "12345678901234.5678"


@pytest.mark.parametrize("given", [
    pytest.param({"type": "interval", "value": "1 day"}, id="another type"),
    pytest.param({"type": "date"}, id="no value"),
    pytest.param({"value": "1981-06-01"}, id="no type"),
    pytest.param({"type": "date", "value": "1981-06-01", "zone": "UTC"}, id="an extra key"),
    pytest.param({"type": "date", "value": "June"}, id="a date it cannot read"),
    pytest.param({"type": "date", "value": 19810601}, id="a value that is no text"),
    pytest.param({"type": "time", "value": "10:00:00+02:00"}, id="a zoned time"),
    pytest.param({"type": "timestamp", "value": "1981-06-01T10:00:00+02:00"}, id="a zoned timestamp"),
    pytest.param({"type": "timestamptz", "value": "1981-06-01T10:00:00"}, id="a timestamptz without its zone"),
    pytest.param({"type": "decimal", "value": "twelve"}, id="a decimal it cannot read"),
    pytest.param([1, 2], id="a list"),
])
def test_a_malformed_value_is_refused_naming_its_position(given: Any) -> None:
    with pytest.raises(SlayerError) as raised:
        read([given])
    assert "parameter 1" in str(raised.value).lower(), raised.value
    with pytest.raises(SlayerError) as second:
        read([10, given])
    assert "parameter 2" in str(second.value).lower(), second.value


@pytest.mark.parametrize(("value", "want"), [
    pytest.param(datetime.date(1981, 6, 1), {"type": "date", "value": "1981-06-01"}, id="date"),
    pytest.param(datetime.time(10, 0), {"type": "time", "value": "10:00:00"}, id="time"),
    pytest.param(datetime.datetime(1981, 6, 1, 10, 0), {"type": "timestamp", "value": "1981-06-01T10:00:00"},
                 id="timestamp"),
    pytest.param(datetime.datetime(1981, 6, 1, 10, 0, tzinfo=PLUS_TWO),
                 {"type": "timestamptz", "value": "1981-06-01T10:00:00+02:00"}, id="zoned timestamp"),
    pytest.param(Decimal("12345678901234.5678"), {"type": "decimal", "value": "12345678901234.5678"}, id="decimal"),
    pytest.param("1981-06-01", "1981-06-01", id="text"),
    pytest.param(10, 10, id="integer"),
    pytest.param(1.5, 1.5, id="float"),
    pytest.param(False, False, id="boolean"),
    pytest.param(None, None, id="null"),
])
def test_the_writer_writes_each_value_as_its_json_form(value: Any, want: Any) -> None:
    assert write([value]) == [want]


def test_what_the_writer_writes_the_reader_reads_back() -> None:
    values = [datetime.date(1981, 6, 1), datetime.time(10, 30), datetime.datetime(1981, 6, 1, 10, 0),
              datetime.datetime(1981, 6, 1, 10, 0, tzinfo=PLUS_TWO), Decimal("0.10"), "x", 3, None, True]
    back = read(write(values))
    assert back == values
    assert [type(v) for v in back] == [type(v) for v in values]


@pytest.mark.parametrize("given", [float("nan"), float("inf"), float("-inf")], ids=["nan", "infinity", "-infinity"])
def test_a_non_finite_number_is_refused(given: float) -> None:
    with pytest.raises(SlayerError) as raised:
        read([given])
    assert "parameter 1" in str(raised.value).lower(), raised.value


def test_the_writer_refuses_a_zoned_time() -> None:
    values = [1, datetime.time(10, 0, tzinfo=PLUS_TWO)]
    with pytest.raises(SlayerError) as raised:
        write(values)
    assert "parameter 2" in str(raised.value).lower(), raised.value


def test_a_value_nested_past_the_recursion_limit_is_refused_naming_its_position() -> None:
    nested: list[Any] = []
    for _ in range(sys.getrecursionlimit() + 100):
        nested = [nested]
    with pytest.raises(SlayerError) as raised:
        read([nested])
    assert "parameter 1: a JSON array" in str(raised.value), raised.value
