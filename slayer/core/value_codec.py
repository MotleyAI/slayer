"""The result-value codec: one JSON form and one text form per value, and the JSON form of positional values.

Free of the assignment / vocabulary imports, so ``core.errors`` writes error attributes with it; ``core.format``
re-exports it.
"""

import datetime as dt
import decimal
import json
import math
import numbers
import re
import uuid
from typing import Any, Literal

from pydantic import BaseModel

from slayer.core import errors  # a module reference: errors imports this module


def _is_non_finite(value: float | decimal.Decimal) -> bool:
    if isinstance(value, decimal.Decimal):
        return not value.is_finite()
    if isinstance(value, numbers.Integral):
        return False
    return not math.isfinite(value)


# --------------------------------------------------------------------------- #
# The result-value codec: one JSON form and one text form per value.
# --------------------------------------------------------------------------- #
class JsonText(str):
    """A JSON-typed result cell: the database's JSON text, verbatim."""

    __slots__ = ()

    @classmethod
    def of(cls, text: str | bytes | bytearray | memoryview) -> "JsonText":
        """``text`` (bytes as UTF-8) as JSON text."""
        return cls(bytes(text).decode() if isinstance(text, (bytes, bytearray, memoryview)) else text)


_JSON_TOKEN = re.compile(
    r'[ \t\n\r]*(?:(?P<value>"(?:[^"\\\x00-\x1f]|\\(?:["\\/bfnrt]|u[0-9a-fA-F]{4}))*"'
    r"|-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?|true|false|null)|(?P<punct>[\[\]{},:]))"
)
_TRAILING_SPACE = re.compile(r"[ \t\n\r]*")


def _after_value(closers: list[str], punct: str | None) -> str | None:
    if punct == ",":
        return "value" if closers[-1] == "]" else "key"
    if punct == closers[-1]:
        closers.pop()
        return "after"
    return None


def _open_value(closers: list[str], value: str | None, punct: str | None) -> str | None:
    if value is not None:
        return "after"
    if punct in ("[", "{"):
        closers.append("]" if punct == "[" else "}")
        return "first" if punct == "[" else "first_key"
    return None


def _json_step(expect: str, closers: list[str], value: str | None, punct: str | None) -> str | None:
    """The state after one token, ``None`` when the token is invalid there."""
    if expect in ("first", "first_key") and punct == closers[-1]:
        closers.pop()
        return "after"
    if expect in ("key", "first_key"):
        return "colon" if value is not None and value.startswith('"') else None
    if expect == "colon":
        return "value" if punct == ":" else None
    if expect == "after":
        return _after_value(closers, punct)
    return _open_value(closers, value, punct)


def _is_strict_json(text: str) -> bool:
    """Whether ``text`` is one RFC 8259 JSON value (no ``NaN`` / ``Infinity``); iterative, so any depth."""
    closers: list[str] = []  # the open containers' closing brackets
    expect: str | None = "value"  # value | first (value or closer) | key | first_key (key or closer) | colon | after
    pos = 0
    while not (expect == "after" and not closers):
        token = _JSON_TOKEN.match(text, pos)
        if token is None or expect is None:
            return False
        pos = token.end()
        expect = _json_step(expect, closers, token.group("value"), token.group("punct"))
        if expect is None:
            return False
    return _TRAILING_SPACE.fullmatch(text, pos) is not None


def _duration(value: dt.timedelta) -> str:
    """ISO-8601 duration; a negative interval is ``-`` + its magnitude's duration."""
    sign = "-" if value < dt.timedelta(0) else ""
    value = abs(value)
    hours, rest = divmod(value.seconds, 3600)
    minutes, seconds = divmod(rest, 60)
    secs = f"{seconds}.{value.microseconds:06d}".rstrip("0") if value.microseconds else str(seconds)
    time = "".join(f"{n}{u}" for n, u in ((hours, "H"), (minutes, "M")) if n)
    if seconds or value.microseconds:
        time += f"{secs}S"
    days = f"{value.days}D" if value.days else ""
    if not days and not time:
        time = "0S"
    return f"{sign}P{days}" + (f"T{time}" if time else "")


def _scalar_string(value: object) -> str | None:
    """The shared string spelling of a UUID, bytes, interval or temporal value; ``None`` for other types."""
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return "\\x" + bytes(value).hex()
    if isinstance(value, dt.timedelta):
        return _duration(value)
    isoformat = getattr(value, "isoformat", None)
    if callable(isoformat):
        return str(isoformat())
    return None


def _json_number(value: numbers.Number | decimal.Decimal) -> str:
    if isinstance(value, decimal.Decimal):
        return str(value) if value.is_finite() else "null"
    if isinstance(value, numbers.Integral):
        return str(int(value))
    as_float = float(value)  # pyright: ignore[reportArgumentType]
    return repr(as_float) if math.isfinite(as_float) else "null"


def _json_key(key: object) -> str:
    return key if isinstance(key, str) else encode_text(key)


def _write_json(value: object, *, indent: int | None, depth: int) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, JsonText) and _is_strict_json(value):
        return str(value)
    if isinstance(value, str):
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, (numbers.Number, decimal.Decimal)):
        return _json_number(value)
    if isinstance(value, BaseModel):
        value = value.model_dump(mode="json")
    if isinstance(value, dict):
        items = [(json.dumps(_json_key(k), ensure_ascii=False), v) for k, v in value.items()]
        return _join([f"{k}: {_write_json(v, indent=indent, depth=depth + 1)}" for k, v in items],
                     brackets="{}", indent=indent, depth=depth)
    if isinstance(value, (list, tuple, set, frozenset)):
        return _join([_write_json(v, indent=indent, depth=depth + 1) for v in value],
                     brackets="[]", indent=indent, depth=depth)
    text = _scalar_string(value)
    return json.dumps(str(value) if text is None else text, ensure_ascii=False)


def _join(parts: list[str], *, brackets: str, indent: int | None, depth: int) -> str:
    if not parts:
        return brackets
    if indent is None:
        return brackets[0] + ", ".join(parts) + brackets[1]
    pad = "\n" + " " * (indent * (depth + 1))
    return brackets[0] + pad + ("," + pad).join(parts) + "\n" + " " * (indent * depth) + brackets[1]


def encode_json(value: object, *, indent: int | None = None) -> str:
    """The JSON form of a result value, or of a payload holding result values; always valid JSON."""
    return _write_json(value, indent=indent, depth=0)


def _non_finite_text(value: float | decimal.Decimal) -> str:
    if value.is_nan() if isinstance(value, decimal.Decimal) else math.isnan(value):
        return "NaN"
    return "Infinity" if value > 0 else "-Infinity"


def encode_text(value: object) -> str:
    """The text form of one result cell; NULL is the empty string."""
    if value is None:
        return ""
    if isinstance(value, (bool, list, tuple, dict)):
        return encode_json(value)
    if isinstance(value, str):
        return value
    if isinstance(value, (float, decimal.Decimal)) and _is_non_finite(value):
        return _non_finite_text(value)
    if isinstance(value, decimal.Decimal):
        return str(value)
    if isinstance(value, dt.datetime):
        return value.isoformat(sep=" ")
    text = _scalar_string(value)
    return str(value) if text is None else text


# --------------------------------------------------------------------------- #
# The GraphQL forms: the values GraphQL writes differently from the JSON form.
# --------------------------------------------------------------------------- #
TemporalKind = Literal["date", "time", "datetime"]
_NOT_A_NUMBER = "not a number"


def json_value(value: object) -> Any:
    """A result value as the JSON form writes it, as a Python value; a non-finite number is ``None``."""
    plain_str = isinstance(value, str) and not isinstance(value, JsonText)
    if value is None or plain_str or isinstance(value, (bool, int)) or (isinstance(value, float) and math.isfinite(value)):
        return value
    return json.loads(encode_json(value))


def finite_or_null(value: object) -> object:
    """``value`` with each non-finite number, in a list too, as ``None``, as the JSON writer writes it."""
    if isinstance(value, list):
        return [finite_or_null(v) for v in value]
    if isinstance(value, decimal.Decimal):
        return value if value.is_finite() else None
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    return value


def finite_float(value: object) -> float | None:
    """A number as a float; ``None`` when it is not finite. Raises ``ValueError`` for anything else."""
    if isinstance(value, bool) or not isinstance(value, (numbers.Real, decimal.Decimal)):
        raise ValueError(_NOT_A_NUMBER)
    as_float = float(value)
    return as_float if math.isfinite(as_float) else None


def positional_decimal(value: object) -> str | None:
    """A decimal, integer, float or numeric text as positional digits, a float with the digits of its shortest repr;
    ``None`` when it is not finite. Raises ``ValueError`` for anything else."""
    if isinstance(value, bool):
        raise ValueError(_NOT_A_NUMBER)
    if isinstance(value, float):
        value = decimal.Decimal(repr(value))
    elif isinstance(value, (int, str)):
        try:
            value = decimal.Decimal(value)
        except decimal.InvalidOperation:
            raise ValueError(_NOT_A_NUMBER) from None
    if not isinstance(value, decimal.Decimal):
        raise ValueError(_NOT_A_NUMBER)
    return format(value, "f") if value.is_finite() else None


def iso_temporal(value: object, *, kind: TemporalKind) -> str:
    """A date, time or timestamp, or ISO 8601 text the driver returned, as ISO 8601 with a ``T`` between date and
    time; a date from a midnight timestamp. Raises ``ValueError`` for anything else."""
    if isinstance(value, str):
        parsed = dt.time.fromisoformat(value) if kind == "time" else dt.datetime.fromisoformat(value)
        if kind != "datetime" or len(value) <= 10 or value[10] not in " T":
            return iso_temporal(parsed, kind=kind)
        return value[:10] + "T" + value[11:]
    if kind == "date" and isinstance(value, dt.datetime):
        if value.tzinfo is not None or value.time() != dt.time(0):
            raise ValueError("not a date")
        return value.date().isoformat()
    expected: dict[TemporalKind, type[dt.date | dt.time]] = {"date": dt.date, "time": dt.time, "datetime": dt.datetime}
    if not isinstance(value, (dt.date, dt.time)) or not isinstance(value, expected[kind]):
        raise ValueError(f"not a {kind}")
    return value.isoformat()


# --------------------------------------------------------------------------- #
# Positional values in JSON: a scalar, or a typed value ``{"type", "value"}``.
# --------------------------------------------------------------------------- #
_TYPED_KEYS = frozenset({"type", "value"})


def _zoned(value: dt.datetime | dt.time) -> bool:
    return value.utcoffset() is not None


def _typed_value(kind: str, text: str) -> object:
    """``text`` read as a ``kind`` value; raises ``ValueError`` saying why it is none."""
    if kind == "date":
        return dt.date.fromisoformat(text)
    if kind == "time":
        parsed = dt.time.fromisoformat(text)
        if _zoned(parsed):
            raise ValueError("a time takes no zone offset")
        return parsed
    if kind in ("timestamp", "timestamptz"):
        stamp = dt.datetime.fromisoformat(text)
        if _zoned(stamp) != (kind == "timestamptz"):
            raise ValueError("a timestamptz takes its zone offset" if kind == "timestamptz"
                             else "a timestamp takes no zone offset; type it timestamptz")
        return stamp
    number = decimal.Decimal(text)
    if not number.is_finite():
        raise ValueError("a decimal is a finite number")
    return number


_TYPED_READERS = ("date", "time", "timestamp", "timestamptz", "decimal")


def _shape(value: object) -> str:
    """What an invalid positional value is, without reading inside it."""
    if isinstance(value, list):
        return "a JSON array"
    if isinstance(value, dict):
        return f"an object with keys {sorted(str(key) for key in value)}"
    return f"a {type(value).__name__}"


def _parameter(position: int, value: object) -> object:
    if isinstance(value, float) and not math.isfinite(value):
        raise errors.SlayerSqlParameterError(reason=f"parameter {position}: {value!r} is no JSON number")
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if not isinstance(value, dict) or set(value) != _TYPED_KEYS:
        raise errors.SlayerSqlParameterError(reason=(
            f"parameter {position}: {_shape(value)} is no positional value; give a JSON string, number, boolean "
            f"or null, or a typed value {{\"type\": …, \"value\": …}} with exactly those keys"))
    kind, text = value["type"], value["value"]
    if kind not in _TYPED_READERS:
        raise errors.SlayerSqlParameterError(reason=(
            f"parameter {position}: unknown type {kind!r}; use one of {', '.join(_TYPED_READERS)}"))
    if not isinstance(text, str):
        raise errors.SlayerSqlParameterError(reason=f"parameter {position}: a {kind} value is its text")
    try:
        return _typed_value(str(kind), text)
    except (ValueError, decimal.InvalidOperation) as exc:
        raise errors.SlayerSqlParameterError(
            reason=f"parameter {position}: {text!r} is no {kind} ({exc})") from None


def read_parameters(values: object) -> list[Any]:
    """Positional values from their JSON form; refused with a ``SlayerSqlParameterError`` naming the position."""
    if not isinstance(values, list):
        raise errors.SlayerSqlParameterError(reason="parameters are a JSON array of positional values")
    return [_parameter(i, v) for i, v in enumerate(values, start=1)]


def write_parameters(values: object) -> list[Any]:
    """Positional values in their JSON form: each date, time, timestamp and decimal as its typed value."""
    if not isinstance(values, (list, tuple)):
        raise errors.SlayerSqlParameterError(reason="parameters are a sequence of positional values")
    out: list[Any] = []
    for position, value in enumerate(values, start=1):
        if isinstance(value, dt.time) and _zoned(value):
            raise errors.SlayerSqlParameterError(reason=f"parameter {position}: a time takes no zone offset")
        if isinstance(value, dt.datetime):
            out.append({"type": "timestamptz" if _zoned(value) else "timestamp", "value": value.isoformat()})
        elif isinstance(value, dt.date):
            out.append({"type": "date", "value": value.isoformat()})
        elif isinstance(value, dt.time):
            out.append({"type": "time", "value": value.isoformat()})
        elif isinstance(value, decimal.Decimal):
            out.append({"type": "decimal", "value": str(value)})
        else:
            out.append(value)
    return out
