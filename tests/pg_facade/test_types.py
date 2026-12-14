"""Tests for slayer.pg_facade.types — type mapping + value (de)serialisation."""

from __future__ import annotations

import datetime as dt
import struct
from decimal import Decimal

import pytest
from psycopg.postgres import types as psycopg_types

from slayer.core.enums import DataType
from slayer.facade.pg_relations import PG14_COLUMNS
from slayer.pg_facade import types as t
from slayer.pg_facade.protocol import (
    OID_BOOL,
    OID_DATE,
    OID_FLOAT8,
    OID_INT8,
    OID_TEXT,
    OID_TEXT_ARRAY,
    OID_TIMESTAMP,
)


# --- binary numeric ----------------------------------------------------------


def _binary_numeric(digits: list[int], *, weight: int, negative: bool = False) -> bytes:
    """Postgres binary ``numeric``: base-10000 ``digits``, the first worth ``10000 ** weight``."""
    return struct.pack(f">hhHh{len(digits)}h", len(digits), weight, 0x4000 if negative else 0, 0, *digits)


@pytest.mark.parametrize(("raw", "value"), [
    (_binary_numeric([1, 2345, 6789, 123, 4567, 8901, 2345, 6789], weight=7), "12345678901234567890123456789"),
    (_binary_numeric([1, 2345, 6789, 123, 4567, 8901, 2345, 6789], weight=7, negative=True),
     "-12345678901234567890123456789"),
    (_binary_numeric([7, 5000], weight=0), "7.5"),
    (_binary_numeric([120], weight=1), "1200000"),
    (_binary_numeric([], weight=0), "0"),
], ids=["29 digits", "29 digits negative", "a fraction", "trailing zeros", "zero"])
def test_a_binary_numeric_is_decoded_exactly(raw: bytes, value: str) -> None:
    assert t.value_from_binary(raw, t.OID_NUMERIC) == Decimal(value)


# --- datatype_to_oid ---------------------------------------------------------


@pytest.mark.parametrize(
    "dt_,oid",
    [
        (DataType.STRING, OID_TEXT),
        (DataType.INTEGER, OID_INT8),
        (DataType.FLOAT, OID_FLOAT8),
        (DataType.BOOLEAN, OID_BOOL),
        (DataType.DATE, OID_DATE),
        (DataType.DATETIME, OID_TIMESTAMP),
    ],
)
def test_datatype_to_oid(dt_, oid) -> None:
    assert t.datatype_to_oid(dt_) == oid


def test_datatype_to_oid_none_falls_back_to_text() -> None:
    assert t.datatype_to_oid(None) == OID_TEXT


# --- value_to_text -----------------------------------------------------------


def test_value_to_text_none_is_sql_null() -> None:
    assert t.value_to_text(None) is None


def test_value_to_text_bool() -> None:
    # The default oid is OID_TEXT, which is the Postgres text shape
    # for booleans (``true``/``false``). The BOOL-wire ``t``/``f`` shape is
    # covered separately by test_value_to_text_bool_in_bool_column.
    assert t.value_to_text(True) == b"true"
    assert t.value_to_text(False) == b"false"


def test_value_to_text_bool_in_bool_column() -> None:
    """OID_BOOL keeps the wire-format ``t``/``f`` shape — that's what the
    Postgres binary protocol carries on the text-format path for BOOL."""
    assert t.value_to_text(True, OID_BOOL) == b"t"
    assert t.value_to_text(False, OID_BOOL) == b"f"


def test_value_to_text_int_and_decimal() -> None:
    assert t.value_to_text(42) == b"42"
    assert t.value_to_text(Decimal("3.14")) == b"3.14"


def test_value_to_text_float_finite() -> None:
    assert t.value_to_text(1.5) == b"1.5"


def test_value_to_text_float_non_finite() -> None:
    assert t.value_to_text(float("nan")) == b"NaN"
    assert t.value_to_text(float("inf")) == b"Infinity"
    assert t.value_to_text(float("-inf")) == b"-Infinity"


def test_value_to_text_timestamp_uses_space_separator() -> None:
    ts = dt.datetime(2026, 5, 27, 12, 0, 0)
    assert t.value_to_text(ts) == b"2026-05-27 12:00:00"


def test_value_to_text_timestamp_with_micros() -> None:
    ts = dt.datetime(2026, 5, 27, 12, 0, 0, 123456)
    assert t.value_to_text(ts) == b"2026-05-27 12:00:00.123456"


def test_value_to_text_date() -> None:
    assert t.value_to_text(dt.date(2026, 5, 27)) == b"2026-05-27"


def test_value_to_text_datetime_in_date_column_is_narrowed() -> None:
    """Round-20c live Metabase repro: DuckDB returns
    ``CAST(date_trunc('month', ordered_at) AS DATE)`` as a
    ``datetime.datetime``. With the column declared OID DATE, the wire
    payload must be ``"2024-06-01"`` (date-only), not the timestamp
    string — pgjdbc's ``TimestampUtils.toLocalDate`` rejects the latter
    with ``DateTimeException`` for a DATE-typed column."""
    ts = dt.datetime(2024, 6, 1, 0, 0, 0)
    assert t.value_to_text(ts, OID_DATE) == b"2024-06-01"
    # Default (no oid / OID_TEXT) preserves the timestamp shape — the
    # caller decides what the column is.
    assert t.value_to_text(ts) == b"2024-06-01 00:00:00"


def test_value_to_text_datetime_in_timestamp_column_is_preserved() -> None:
    ts = dt.datetime(2024, 6, 1, 12, 30, 45)
    assert t.value_to_text(ts, OID_TIMESTAMP) == b"2024-06-01 12:30:45"


def test_value_to_text_date_in_timestamp_column_is_widened() -> None:
    """Symmetric widening to the existing OID_DATE-driven narrowing.
    CAST(<DATE col> AS TIMESTAMP) needs the wire text payload to look like a
    Postgres TIMESTAMP literal (``YYYY-MM-DD HH:MM:SS``) — without the widen
    step pgjdbc/psycopg2 mis-parse a bare ``YYYY-MM-DD`` value for a column
    declared with OID 1114."""
    d = dt.date(2024, 6, 1)
    assert t.value_to_text(d, OID_TIMESTAMP) == b"2024-06-01 00:00:00"
    # Default (no oid / OID_TEXT) preserves the bare date shape.
    assert t.value_to_text(d) == b"2024-06-01"


def test_value_to_text_bool_in_text_column_uses_true_false() -> None:
    """CAST(<bool> AS TEXT) must surface Postgres-shaped boolean
    text (``true``/``false``), not the BOOL wire shape (``t``/``f``).
    Default oid == OID_TEXT so the explicit and default forms agree;
    BOOL-wire ``t``/``f`` is reachable only via explicit OID_BOOL."""
    assert t.value_to_text(True, OID_TEXT) == b"true"
    assert t.value_to_text(False, OID_TEXT) == b"false"


def test_value_to_text_str_and_bytes() -> None:
    assert t.value_to_text("hello") == b"hello"
    assert t.value_to_text(b"raw") == b"\\x726177"


# --- binary roundtrip --------------------------------------------------------


def test_binary_int8_roundtrip() -> None:
    assert t.value_to_binary(123456789, OID_INT8) == struct.pack(">q", 123456789)
    assert t.value_from_binary(struct.pack(">q", -42), OID_INT8) == -42


def test_binary_float8_roundtrip() -> None:
    encoded = t.value_to_binary(1.5, OID_FLOAT8)
    assert encoded is not None
    assert encoded == struct.pack(">d", 1.5)
    assert t.value_from_binary(encoded, OID_FLOAT8) == 1.5  # NOSONAR(S1244) — exact binary roundtrip


def test_binary_bool_roundtrip() -> None:
    assert t.value_to_binary(True, OID_BOOL) == b"\x01"
    assert t.value_to_binary(False, OID_BOOL) == b"\x00"
    assert t.value_from_binary(b"\x01", OID_BOOL) is True
    assert t.value_from_binary(b"\x00", OID_BOOL) is False


def test_binary_text_roundtrip() -> None:
    assert t.value_to_binary("café", OID_TEXT) == "café".encode("utf-8")
    assert t.value_from_binary("café".encode("utf-8"), OID_TEXT) == "café"


def test_binary_date_roundtrip() -> None:
    d = dt.date(2026, 5, 27)
    encoded = t.value_to_binary(d, OID_DATE)
    assert encoded is not None
    assert t.value_from_binary(encoded, OID_DATE) == d
    # Epoch is 2000-01-01.
    assert t.value_to_binary(dt.date(2000, 1, 1), OID_DATE) == struct.pack(">i", 0)


def test_binary_timestamp_roundtrip() -> None:
    ts = dt.datetime(2026, 5, 27, 12, 34, 56, 789000)
    encoded = t.value_to_binary(ts, OID_TIMESTAMP)
    assert encoded is not None
    assert t.value_from_binary(encoded, OID_TIMESTAMP) == ts
    # Epoch.
    assert t.value_to_binary(dt.datetime(2000, 1, 1), OID_TIMESTAMP) == struct.pack(">q", 0)


def test_binary_none_is_null() -> None:
    assert t.value_to_binary(None, OID_INT8) is None


# --- value_from_text (param decoding) ---------------------------------------


def test_value_from_text_per_oid() -> None:
    assert t.value_from_text(b"42", OID_INT8) == 42
    assert t.value_from_text(b"1.5", OID_FLOAT8) == 1.5  # NOSONAR(S1244) — exact representable value
    assert t.value_from_text(b"t", OID_BOOL) is True
    assert t.value_from_text(b"false", OID_BOOL) is False
    assert t.value_from_text(b"2026-05-27", OID_DATE) == dt.date(2026, 5, 27)
    assert t.value_from_text(b"2026-05-27 12:00:00", OID_TIMESTAMP) == dt.datetime(2026, 5, 27, 12, 0, 0)
    assert t.value_from_text(b"hello", OID_TEXT) == "hello"


@pytest.mark.parametrize(("text", "value"), [(b"t", True), (b"TRUE", True), (b"on", True), (b"1", True),
                                             (b"f", False), (b"false", False), (b"off", False), (b"0", False)])
def test_value_from_text_reads_each_boolean_spelling(text: bytes, value: bool) -> None:
    assert t.value_from_text(text, OID_BOOL) is value


def test_value_from_text_refuses_text_that_is_no_boolean() -> None:
    with pytest.raises(ValueError, match="maybe"):
        t.value_from_text(b"maybe", OID_BOOL)


# --- catalog column types ------------------------------------------------------

#: Catalog column types psycopg's registry does not hold, with Postgres's OIDs.
_UNREGISTERED = {"pg_node_tree": 194, "anyarray": 2277}


def _registered_oid(pg_type: str) -> int:
    base = pg_type.removesuffix("[]")
    if base in _UNREGISTERED:
        return _UNREGISTERED[base]
    info = psycopg_types.get('"char"' if base == "char" else base)
    assert info is not None, pg_type
    return info.array_oid if pg_type.endswith("[]") else info.oid


@pytest.mark.parametrize("pg_type", sorted({kind for columns in PG14_COLUMNS.values() for _, kind in columns}))
def test_each_catalog_column_type_has_its_postgres_oid(pg_type: str) -> None:
    assert t.pg_type_oid(pg_type) == _registered_oid(pg_type)


@pytest.mark.parametrize(("value", "oid", "text"), [
    ([1, 2], 22, b"1 2"), ([], 30, b""), ([3], 30, b"3"), (0, 24, b"-"), (7, 21, b"7"), (7, 26, b"7"),
    ([1, 2], 1005, b"{1,2}"), (["r", "v"], 1002, b"{r,v}"), ("i", 18, b"i"),
], ids=["int2vector", "an empty oidvector", "oidvector", "regproc 0", "int2", "oid", "int2[]", "char[]", "char"])
def test_a_catalog_value_in_text(value: object, oid: int, text: bytes) -> None:
    assert t.value_to_text(value, oid) == text


def _vector(element: int, values: list[int], fmt: str, *, lower: int) -> bytes:
    size = struct.calcsize(fmt)
    return struct.pack(">iiiii", 1, 0, element, len(values), lower) + b"".join(
        struct.pack(">i", size) + struct.pack(fmt, v) for v in values)


@pytest.mark.parametrize(("value", "oid", "binary"), [
    (7, 21, struct.pack(">h", 7)), (7, 23, struct.pack(">i", 7)), (3_000_000_000, 26, struct.pack(">I", 3_000_000_000)),
    (5, 28, struct.pack(">I", 5)), (0, 24, struct.pack(">I", 0)), (1.5, 700, struct.pack(">f", 1.5)),
    ([1, 2], 22, _vector(21, [1, 2], ">h", lower=0)), ([4], 30, _vector(26, [4], ">I", lower=0)),
    ([1, 2], 1005, _vector(21, [1, 2], ">h", lower=1)),
], ids=["int2", "int4", "oid", "xid", "regproc", "float4", "int2vector", "oidvector", "int2[]"])
def test_a_catalog_value_in_binary(value: object, oid: int, binary: bytes) -> None:
    assert t.value_to_binary(value, oid) == binary


def test_an_array_element_holding_any_postgres_whitespace_is_quoted() -> None:
    assert t.value_to_text(["a\rb", "c\vd", "e\ff", "plain"], OID_TEXT_ARRAY) == (
        b'{"a\rb","c\vd","e\ff",plain}')


# --- array parameters ----------------------------------------------------------

_OID_OID_ARRAY, _OID_INT8_ARRAY = 1028, 1016


def _binary_array(element: int, values: list[int | None], fmt: str) -> bytes:
    """A one-dimensional Postgres binary array, as asyncpg encodes one."""
    out = [struct.pack(">iiiii", 1, int(None in values), element, len(values), 1)]
    for v in values:
        if v is None:
            out.append(struct.pack(">i", -1))
        else:
            body = struct.pack(fmt, v)
            out.append(struct.pack(">i", len(body)) + body)
    return b"".join(out)


def test_value_from_binary_reads_an_oid_array() -> None:
    assert t.value_from_binary(_binary_array(26, [1034, 22], ">I"), _OID_OID_ARRAY) == [1034, 22]


def test_value_from_binary_reads_nulls_and_an_empty_array() -> None:
    assert t.value_from_binary(_binary_array(20, [5, None], ">q"), _OID_INT8_ARRAY) == [5, None]
    assert t.value_from_binary(struct.pack(">iii", 0, 0, 20), _OID_INT8_ARRAY) == []


def test_value_from_binary_refuses_a_multidimensional_array() -> None:
    two_dimensions = struct.pack(">iiiiiii", 2, 0, 20, 1, 1, 1, 1)
    with pytest.raises(ValueError, match="multidimensional"):
        t.value_from_binary(two_dimensions, _OID_INT8_ARRAY)


def test_value_from_text_reads_an_array_literal() -> None:
    assert t.value_from_text(b"{1034,22}", _OID_OID_ARRAY) == [1034, 22]
    assert t.value_from_text(b'{a,"b c","d\\"e",NULL,"NULL"}', OID_TEXT_ARRAY) == ["a", "b c", 'd"e', None, "NULL"]
    assert t.value_from_text(b"{}", _OID_INT8_ARRAY) == []


@pytest.mark.parametrize("text", [b"1,2", b"{{1},{2}}", b'{"a"b}', b'{"1}', b'{"a\\}', b"{a\\}"])
def test_value_from_text_refuses_what_is_no_one_dimensional_array(text: bytes) -> None:
    with pytest.raises(ValueError):
        t.value_from_text(text, _OID_INT8_ARRAY)
