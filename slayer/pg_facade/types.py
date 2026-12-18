"""Type mapping + value (de)serialisation for the Postgres facade.

Three concerns:

1. ``DATATYPE_TO_OID`` / ``datatype_to_oid`` — SLayer ``DataType`` → Postgres
   type OID (opaque / unmapped → text); ``pg_type_oid`` — a catalog column's
   Postgres type → its OID. Only built-in OIDs are emitted; ``pg_type`` lists
   each one for a client that introspects it (asyncpg).
2. ``value_to_text`` / ``value_to_binary`` — engine value → wire bytes for a
   ``DataRow``, in the per-column format the client requested in ``Bind``.
   Simple-query always uses text; extended-query honours the format codes.
3. ``value_from_text`` / ``value_from_binary`` — decode a bound parameter
   value by its wire type into the Python value the statement is bound with.

Binary formats follow Postgres with ``integer_datetimes=on``: date is int32
days since 2000-01-01; timestamp is int64 microseconds since 2000-01-01
00:00:00. Text timestamps use a space separator (``YYYY-MM-DD HH:MM:SS``).
"""

from __future__ import annotations

import datetime as _dt
import struct
from collections.abc import Callable
from decimal import Decimal
from typing import Any

from slayer.core.enums import DataType, TypeKind
from slayer.core.format import encode_text
from slayer.pg_facade.protocol import (
    OID_BOOL,
    OID_DATE,
    OID_FLOAT8,
    OID_INT8,
    OID_INT8_ARRAY,
    OID_NUMERIC,
    OID_TEXT,
    OID_TEXT_ARRAY,
    OID_TIME,
    OID_TIMESTAMP,
)

_KIND_TO_OID: dict[TypeKind, int] = {
    TypeKind.TEXT: OID_TEXT,
    TypeKind.INT: OID_INT8,
    TypeKind.DECIMAL: OID_NUMERIC,
    TypeKind.DOUBLE: OID_FLOAT8,
    TypeKind.BOOLEAN: OID_BOOL,
    TypeKind.DATE: OID_DATE,
    TypeKind.TIMESTAMP: OID_TIMESTAMP,
    TypeKind.TIME: OID_TIME,
    # Opaque columns go out as text — see slayer.core.enums.DataType.is_opaque.
    TypeKind.UNKNOWN: OID_TEXT,
    # Lists go out as their JSON array text.
    TypeKind.ARRAY: OID_TEXT,
}
DATATYPE_TO_OID: dict[DataType, int] = {t: _KIND_TO_OID[t.kind] for t in DataType}

# Postgres binary date/timestamp epoch.
_PG_EPOCH_DATE = _dt.date(2000, 1, 1)
_PG_EPOCH_DATETIME = _dt.datetime(2000, 1, 1)
_MICROS_PER_DAY = 86_400_000_000


def datatype_to_oid(dt: DataType | None, element: DataType | None = None) -> int:
    """Map a SLayer ``DataType`` to a Postgres OID; unknown / None → text. An ``Array`` with an ``element`` type is a
    typed array: of ``int8`` for an integer element, else of ``text``."""
    if dt is None:
        return OID_TEXT
    if dt is DataType.ARRAY and element is not None:
        return OID_INT8_ARRAY if element.kind is TypeKind.INT else OID_TEXT_ARRAY
    return DATATYPE_TO_OID.get(dt, OID_TEXT)


OID_INT2, OID_INT4, OID_FLOAT4, OID_TIMESTAMPTZ = 21, 23, 700, 1184
OID_CHAR, OID_NAME, OID_INT2VECTOR, OID_REGPROC, OID_OID, OID_XID, OID_OIDVECTOR = 18, 19, 22, 24, 26, 28, 30
#: Each Postgres type a catalog column has: its OID and its array's.
_PG_TYPES: dict[str, tuple[int, int]] = {
    "bool": (OID_BOOL, 1000), "bytea": (17, 1001), "char": (OID_CHAR, 1002), "name": (OID_NAME, 1003),
    "int8": (OID_INT8, OID_INT8_ARRAY), "int2": (OID_INT2, 1005), "int2vector": (OID_INT2VECTOR, 1006),
    "int4": (OID_INT4, 1007), "regproc": (OID_REGPROC, 1008), "text": (OID_TEXT, OID_TEXT_ARRAY),
    "oid": (OID_OID, 1028), "xid": (OID_XID, 1011), "oidvector": (OID_OIDVECTOR, 1013), "pg_node_tree": (194, 0),
    "float4": (OID_FLOAT4, 1021), "float8": (OID_FLOAT8, 1022), "numeric": (OID_NUMERIC, 1231), "aclitem": (1033, 1034),
    "timestamptz": (OID_TIMESTAMPTZ, 1185), "anyarray": (2277, 0),
}


def pg_type_oid(pg_type: str) -> int:
    """The OID of Postgres type ``pg_type`` (``[]`` marking an array); an unknown one is text."""
    element, array = _PG_TYPES.get(pg_type.removesuffix("[]"), (OID_TEXT, OID_TEXT_ARRAY))
    return array if pg_type.endswith("[]") else element


#: Each array's element OID; a vector's lower bound is 0.
_ARRAY_ELEMENTS: dict[int, int] = {array: element for element, array in _PG_TYPES.values() if array}
_VECTOR_ELEMENTS: dict[int, int] = {OID_INT2VECTOR: OID_INT2, OID_OIDVECTOR: OID_OID}
#: What an array element is quoted for: Postgres's delimiters, quotes and whitespace.
_ARRAY_SPECIAL = frozenset('{},"\\ \t\n\r\v\f')


def _array_text(values: Any, element: int) -> str:
    """A one-dimensional Postgres array literal: ``{1,2}``, an element quoted where Postgres quotes it."""
    parts = []
    for value in values:
        if value is None:
            parts.append("NULL")
            continue
        text = (value_to_text(value, element) or b"").decode("utf-8")
        plain = text and text.upper() != "NULL" and not _ARRAY_SPECIAL.intersection(text)
        parts.append(text if plain else '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"')
    return "{" + ",".join(parts) + "}"


# --- text-format output ------------------------------------------------------


def value_to_text(value: Any, oid: int = OID_TEXT) -> bytes | None:
    """Encode an engine value as Postgres text-format bytes (``None`` → SQL NULL).

    ``oid`` lets the encoder coerce values to match the declared column type.
    Notably, DuckDB returns ``DATE``-typed columns as ``datetime.datetime``
    when the value is produced by ``date_trunc(...) :: date``; without
    coercion the text-format wire payload becomes ``"2024-06-01 00:00:00"``
    which pgjdbc's ``TimestampUtils.toLocalDate`` mis-parses for a column
    declared with OID 1082 (DATE).
    """
    if value is None:
        return None
    catalog = _catalog_text(value, oid)
    if catalog is not None:
        return catalog
    # OID-driven coercion runs first so a datetime in a DATE column is
    # narrowed to a date before the per-type dispatch below.
    if oid == OID_DATE and isinstance(value, _dt.datetime):
        value = value.date()
    # CAST(<DATE col> AS TIMESTAMP): widen so the timestamp text is
    # `YYYY-MM-DD HH:MM:SS`, which pgjdbc / psycopg2 parse for OID_TIMESTAMP.
    if (
        oid == OID_TIMESTAMP
        and isinstance(value, _dt.date)
        and not isinstance(value, _dt.datetime)
    ):
        value = _dt.datetime(value.year, value.month, value.day)
    # The BOOL wire shape is `t`/`f`; a text column carries the codec's `true`/`false`.
    if isinstance(value, bool) and oid != OID_TEXT:
        return b"t" if value else b"f"
    if isinstance(value, _dt.datetime):
        return (_format_timestamp(value) + ("+00" if oid == OID_TIMESTAMPTZ else "")).encode("utf-8")
    if oid == OID_NUMERIC and isinstance(value, Decimal) and value.is_finite():
        return format(value, "f").encode("utf-8")  # numeric's own text has no exponent
    return encode_text(value).encode("utf-8")


def _catalog_text(value: Any, oid: int) -> bytes | None:
    """The text of an array, a vector or an unset ``regproc``; ``None`` for any other value."""
    if oid in _ARRAY_ELEMENTS:
        return _array_text(value, _ARRAY_ELEMENTS[oid]).encode("utf-8")
    if oid in _VECTOR_ELEMENTS:
        return " ".join(str(v) for v in value).encode("utf-8")
    if oid == OID_REGPROC and not value:
        return b"-"
    return None


def _format_timestamp(value: _dt.datetime) -> str:
    """Postgres text timestamp — space separator, microsecond precision."""
    if value.tzinfo is not None:
        value = value.astimezone(_dt.timezone.utc).replace(tzinfo=None)
    return value.isoformat(sep=" ")


# --- binary-format output ----------------------------------------------------


def value_to_binary(value: Any, oid: int) -> bytes | None:
    """Encode an engine value as Postgres binary-format bytes for ``oid``
    (``None`` → SQL NULL)."""
    if value is None:
        return None
    if oid in _ARRAY_ELEMENTS:
        return _array_binary(value, _ARRAY_ELEMENTS[oid])
    if oid in _VECTOR_ELEMENTS:
        return _array_binary(value, _VECTOR_ELEMENTS[oid], lower=0)
    if oid in _BINARY_FORMATS:
        return struct.pack(_BINARY_FORMATS[oid], value)
    if oid in _BINARY_ENCODERS:
        return _BINARY_ENCODERS[oid](value)
    # OID_TEXT and any fallback → UTF-8 text bytes (same as text format).
    text = value_to_text(value)
    return text if text is not None else b""


#: The binary form of each fixed-size catalog type.
_BINARY_FORMATS = {OID_INT2: ">h", OID_INT4: ">i", OID_OID: ">I", OID_XID: ">I", OID_REGPROC: ">I", OID_FLOAT4: ">f"}


def _timestamp_binary(value: Any) -> bytes:
    delta = _as_naive_datetime(value) - _PG_EPOCH_DATETIME
    return struct.pack(">q", (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds)


#: The binary encoder of each other scalar type.
_BINARY_ENCODERS: dict[int, Callable[[Any], bytes]] = {
    OID_INT8: lambda v: struct.pack(">q", int(v)),
    OID_FLOAT8: lambda v: struct.pack(">d", float(v)),
    OID_NUMERIC: lambda v: _numeric_to_binary(v if isinstance(v, Decimal) else Decimal(str(v))),
    OID_TIMESTAMP: _timestamp_binary,
    OID_TIMESTAMPTZ: _timestamp_binary,
    OID_BOOL: lambda v: b"\x01" if v else b"\x00",
    OID_DATE: lambda v: struct.pack(">i", (_as_date(v) - _PG_EPOCH_DATE).days),
    OID_TIME: lambda v: struct.pack(">q", _time_micros(_as_time(v))),
}


def _array_binary(values: Any, element: int, *, lower: int = 1) -> bytes:
    """A one-dimensional Postgres array in binary format: its header, then each element's length and bytes."""
    items = list(values)
    out = [struct.pack(">iiiii", 1, int(any(v is None for v in items)), element, len(items), lower)]
    for value in items:
        encoded = value_to_binary(value, element)
        out.append(struct.pack(">i", -1) if encoded is None else struct.pack(">i", len(encoded)) + encoded)
    return b"".join(out)


def _as_date(value: Any) -> _dt.date:
    if isinstance(value, _dt.datetime):
        return value.date()
    if isinstance(value, _dt.date):
        return value
    return _dt.date.fromisoformat(str(value))


def _as_time(value: Any) -> _dt.time:
    return value if isinstance(value, _dt.time) else _dt.time.fromisoformat(str(value))


def _time_micros(value: _dt.time) -> int:
    return ((value.hour * 60 + value.minute) * 60 + value.second) * 1_000_000 + value.microsecond


def _as_naive_datetime(value: Any) -> _dt.datetime:
    if isinstance(value, _dt.datetime):
        if value.tzinfo is not None:
            value = value.astimezone(_dt.timezone.utc).replace(tzinfo=None)
        return value
    if isinstance(value, _dt.date):
        return _dt.datetime(value.year, value.month, value.day)
    return _dt.datetime.fromisoformat(str(value).replace(" ", "T"))


# --- parameter decoding (Bind) ----------------------------------------------

#: Postgres text types, and no declared type: a value of each arrives as text.
_TEXT_OIDS = frozenset({0, OID_TEXT, 18, 19, 705, 1042, 1043})
_INTEGER_FORMATS = {OID_INT2: ">h", OID_INT4: ">i", OID_INT8: ">q", OID_OID: ">I"}
_FLOAT_FORMATS = {OID_FLOAT4: ">f", OID_FLOAT8: ">d"}
#: Names of common types no bound value is read from.
_UNREAD_TYPE_NAMES = {17: "bytea", 114: "json", 3802: "jsonb", 2950: "uuid", 1186: "interval", 1266: "timetz"}
_NUMERIC_NEGATIVE, _NUMERIC_NAN, _NUMERIC_PINF, _NUMERIC_NINF = 0x4000, 0xC000, 0xD000, 0xF000
#: The sign word of each special value.
_NUMERIC_SPECIALS = {_NUMERIC_NAN: Decimal("NaN"), _NUMERIC_PINF: Decimal("Infinity"),
                     _NUMERIC_NINF: Decimal("-Infinity")}


def is_text_oid(oid: int) -> bool:
    """Whether a bound value of type ``oid`` is text."""
    return oid in _TEXT_OIDS


#: The datatype a client declares with each parameter type.
_DATATYPE_BY_OID: dict[int, DataType] = {
    OID_BOOL: DataType.BOOLEAN, OID_INT2: DataType.INTEGER, OID_INT4: DataType.INTEGER, OID_INT8: DataType.INTEGER,
    OID_FLOAT4: DataType.FLOAT, OID_FLOAT8: DataType.FLOAT, OID_NUMERIC: DataType.DECIMAL, OID_DATE: DataType.DATE,
    OID_TIME: DataType.TIME, OID_TIMESTAMP: DataType.DATETIME, OID_TIMESTAMPTZ: DataType.DATETIME_TZ,
    OID_TEXT: DataType.STRING, 1042: DataType.STRING, 1043: DataType.STRING,
}


def oid_to_datatype(oid: int) -> DataType | None:
    """The datatype of a parameter the client declared with type ``oid``; ``None`` for an undeclared one."""
    return _DATATYPE_BY_OID.get(oid)


def _unread(oid: int) -> ValueError:
    return ValueError(f"a parameter of type {_UNREAD_TYPE_NAMES.get(oid, f'OID {oid}')} is not supported; bind a "
                      "boolean, integer, numeric, float, text, date, time or timestamp value")


def value_from_text(buf: bytes, oid: int) -> Any:
    """Decode a text-format bound parameter value for ``oid``; raises ``ValueError`` naming a type no value is read
    from."""
    s = buf.decode("utf-8")
    if oid in _TEXT_OIDS:
        return s
    if oid in _ARRAY_ELEMENTS:
        return [None if item is None else value_from_text(item.encode("utf-8"), _ARRAY_ELEMENTS[oid])
                for item in _array_items(s)]
    if oid in _INTEGER_FORMATS:
        return int(s)
    if oid in _FLOAT_FORMATS:
        return float(s)
    if oid == OID_NUMERIC:
        return Decimal(s)
    if oid == OID_BOOL:
        return _boolean_from_text(s)
    if oid == OID_DATE:
        return _dt.date.fromisoformat(s)
    if oid in (OID_TIMESTAMP, OID_TIMESTAMPTZ):
        return _dt.datetime.fromisoformat(s.replace(" ", "T"))
    if oid == OID_TIME:
        return _dt.time.fromisoformat(s)
    raise _unread(oid)


_TRUE_TEXTS, _FALSE_TEXTS = ("t", "true", "1", "y", "yes", "on"), ("f", "false", "0", "n", "no", "off")


def _array_items(text: str) -> list[str | None]:
    """The elements of a one-dimensional Postgres array literal (``{1,"a b",NULL}``) as text; ``None`` for NULL."""
    body = text.strip()
    if not (body.startswith("{") and body.endswith("}")):
        raise ValueError(f"invalid input for an array parameter: {text!r}")
    items: list[str | None] = []
    chars, at = body[1:-1], 0
    while at < len(chars):
        item, at = _array_item(chars, at, text=text)
        items.append(item)
        if at < len(chars) and chars[at] != ",":
            raise ValueError(f"invalid input for an array parameter: {text!r}")
        at += 1
    return items


def _array_item(chars: str, at: int, *, text: str) -> tuple[str | None, int]:
    """The array element starting at ``chars[at]`` (``None`` for NULL) and the position just past it."""
    quoted = chars[at] == '"'
    at += quoted
    item: list[str] = []
    while at < len(chars) and chars[at] != ('"' if quoted else ","):
        if chars[at] in "{}" and not quoted:
            raise ValueError(f"a multidimensional array parameter is not supported: {text!r}")
        at += chars[at] == "\\"
        if at == len(chars):
            raise ValueError(f"invalid input for an array parameter: {text!r}")
        item.append(chars[at])
        at += 1
    if quoted:
        if at == len(chars):
            raise ValueError(f"invalid input for an array parameter: {text!r}")
        return "".join(item), at + 1
    word = "".join(item).strip()
    return (None if word.upper() == "NULL" else word), at


def _array_from_binary(buf: bytes) -> list[Any]:
    """A one-dimensional Postgres array in binary format, each element decoded by the element type it names."""
    dimensions, _has_nulls, element = struct.unpack_from(">iii", buf, 0)
    if dimensions == 0:
        return []
    if dimensions != 1:
        raise ValueError("a multidimensional array parameter is not supported")
    count, _lower = struct.unpack_from(">ii", buf, 12)
    values: list[Any] = []
    at = 20
    for _ in range(count):
        (length,) = struct.unpack_from(">i", buf, at)
        at += 4
        if length < 0:
            values.append(None)
            continue
        values.append(value_from_binary(buf[at:at + length], element))
        at += length
    return values


def _boolean_from_text(text: str) -> bool:
    """A Postgres boolean spelling; any other text is no boolean."""
    word = text.strip().lower()
    if word not in _TRUE_TEXTS + _FALSE_TEXTS:
        raise ValueError(f"invalid input for a boolean parameter: {text!r}")
    return word in _TRUE_TEXTS


def _numeric_to_binary(value: Decimal) -> bytes:
    """Postgres binary ``numeric`` of ``value``: base-10000 digits, the first worth ``10000 ** weight``."""
    if value.is_nan():
        return struct.pack(">hhHh", 0, 0, _NUMERIC_NAN, 0)
    if value.is_infinite():
        return struct.pack(">hhHh", 0, 0, _NUMERIC_NINF if value.is_signed() else _NUMERIC_PINF, 0)
    sign, digits, exponent = value.as_tuple()
    assert isinstance(exponent, int)
    aligned = exponent - exponent % 4
    # Grouped as text: ``int`` of a coefficient past 4300 digits is refused.
    text = ("".join(map(str, digits)) + "0" * (exponent - aligned)).lstrip("0")
    text = text.zfill(-(-len(text) // 4) * 4)
    groups = [int(text[at:at + 4]) for at in range(0, len(text), 4)]
    weight = len(groups) - 1 + aligned // 4
    while groups and groups[-1] == 0:
        groups.pop()
    header = struct.pack(">hhHh", len(groups), weight if groups else 0, _NUMERIC_NEGATIVE if sign else 0,
                         max(0, -exponent))
    return header + struct.pack(f">{len(groups)}h", *groups)


def _numeric_from_binary(buf: bytes) -> Decimal:
    """Postgres binary ``numeric``: base-10000 digits, the first worth ``10000 ** weight``."""
    count, weight, sign, _scale = struct.unpack_from(">hhHh", buf, 0)
    if sign in _NUMERIC_SPECIALS:
        return _NUMERIC_SPECIALS[sign]
    digits = "".join(f"{group:04d}" for group in struct.unpack_from(f">{count}h", buf, 8)).lstrip("0") or "0"
    # Built from its digits: Decimal arithmetic would round to the context's precision.
    return Decimal((int(sign == _NUMERIC_NEGATIVE), tuple(int(c) for c in digits), 4 * (weight - count + 1)))


def value_from_binary(buf: bytes, oid: int) -> Any:
    """Decode a binary-format bound parameter value for ``oid``; raises ``ValueError`` naming a type no value is read
    from."""
    if oid in _TEXT_OIDS:
        return buf.decode("utf-8")
    if oid in _ARRAY_ELEMENTS:
        return _array_from_binary(buf)
    if oid in _INTEGER_FORMATS:
        return struct.unpack(_INTEGER_FORMATS[oid], buf)[0]
    if oid in _FLOAT_FORMATS:
        return struct.unpack(_FLOAT_FORMATS[oid], buf)[0]
    if oid == OID_NUMERIC:
        return _numeric_from_binary(buf)
    if oid == OID_BOOL:
        return buf != b"\x00"
    if oid == OID_DATE:
        days = struct.unpack(">i", buf)[0]
        return _PG_EPOCH_DATE + _dt.timedelta(days=days)
    if oid in (OID_TIMESTAMP, OID_TIMESTAMPTZ):
        micros = struct.unpack(">q", buf)[0]
        naive = _PG_EPOCH_DATETIME + _dt.timedelta(microseconds=micros)
        return naive.replace(tzinfo=_dt.timezone.utc) if oid == OID_TIMESTAMPTZ else naive
    if oid == OID_TIME:
        micros = struct.unpack(">q", buf)[0]
        if not 0 <= micros < _MICROS_PER_DAY:
            raise ValueError(f"bound TIME parameter of {micros} microseconds is not a time of day")
        return (_dt.datetime.min + _dt.timedelta(microseconds=micros)).time()
    raise _unread(oid)
