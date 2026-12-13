"""Number formatting and the result-value codec."""

import datetime as dt
import decimal
import json
import math
import numbers
import re
import uuid
from enum import Enum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from slayer.core.assignment import AtomicAssignment


class NumberFormatType(str, Enum):
    """Format types for number display."""

    PERCENT = "percent"
    CURRENCY = "currency"
    INTEGER = "integer"
    FLOAT = "float"

    def __str__(self) -> str:
        return self.value


class NumberFormat(AtomicAssignment):
    """Number format specification for metrics and dimensions."""

    model_config = ConfigDict(validate_assignment=True)

    type: NumberFormatType = Field(
        default=NumberFormatType.FLOAT,
        description="The format type for number display",
    )
    precision: int | None = Field(
        default=None,
        ge=0,
        description="Number of decimal places to show",
    )
    symbol: str | None = Field(
        default=None,
        description="Currency symbol (defaults to $ for CURRENCY type, must be None otherwise)",
    )

    @model_validator(mode="before")
    @classmethod
    def _default_symbol(cls, data: Any) -> Any:
        """A currency format without a symbol shows ``$``."""
        if isinstance(data, dict) and data.get("type") == NumberFormatType.CURRENCY and data.get("symbol") is None:
            return {**data, "symbol": "$"}
        return data

    @model_validator(mode="after")
    def validate_symbol(self) -> "NumberFormat":
        """A symbol only on a currency format."""
        if self.type != NumberFormatType.CURRENCY and self.symbol is not None:
            raise ValueError("Currency symbol must be None for non-CURRENCY types")
        return self


def _format_with_notation(
    value: float | decimal.Decimal,
    default_precision: int,
    explicit_precision: int | None = None,
    max_precision: int | None = None,
) -> tuple[float | decimal.Decimal, str, int]:
    """Core formatting logic with K/M notation and dynamic precision calculation.

    Args:
        value: The numeric value to format
        default_precision: Default number of significant figures to aim for
        explicit_precision: If provided, use this precision instead of calculating
        max_precision: Maximum precision to use when calculating dynamically

    Returns:
        Tuple of (scaled_value, suffix, precision_to_use)
    """
    # Determine suffix and scale value
    # Integer divisors: ``Decimal / float`` raises.
    if abs(value) >= 1_000_000:
        formatted_value = value / 1_000_000
        suffix = "M"
    elif abs(value) >= 10000:
        formatted_value = value / 1000
        suffix = "K"
    else:
        formatted_value = value
        suffix = ""

    # Calculate dynamic precision if not specified
    if explicit_precision is None:
        precision = max(0, default_precision - _integer_digits(abs(formatted_value)))
        if max_precision is not None:
            precision = min(precision, max_precision)
    else:
        precision = explicit_precision

    return formatted_value, suffix, precision


def _integer_digits(abs_value: float | decimal.Decimal) -> int:
    """Digits before the decimal point: 1 for zero, 0 below one; exact for Decimals beyond float range."""
    if abs_value == 0:
        return 1
    if abs_value < 1:
        return 0
    if isinstance(abs_value, decimal.Decimal):
        return abs_value.adjusted() + 1
    # ``log10`` rounds near powers of ten; exact int comparisons correct it.
    digits = math.floor(math.log10(abs_value)) + 1
    if 10 ** (digits - 1) > abs_value:
        return digits - 1
    if 10 ** digits <= abs_value:
        return digits + 1
    return digits


def _times_hundred(value: float | decimal.Decimal) -> float | decimal.Decimal:
    """``value * 100``; a Decimal past the context's ``Emax`` becomes ±Infinity, as a float does."""
    try:
        return value * 100
    except decimal.Overflow:
        return decimal.Decimal("Infinity") if value > 0 else decimal.Decimal("-Infinity")


def _is_non_finite(value: float | decimal.Decimal) -> bool:
    if isinstance(value, decimal.Decimal):
        return not value.is_finite()
    if isinstance(value, numbers.Integral):
        return False
    return not math.isfinite(value)


def _format_currency(*, value: float | decimal.Decimal, precision: int | None, symbol: str) -> str:
    formatted_value, suffix, calc_precision = _format_with_notation(
        value=abs(value), default_precision=3, explicit_precision=precision, max_precision=2
    )
    formatted_str = f"{formatted_value:.{calc_precision}f}{suffix}"
    # Short symbols lead, long ones trail.
    result = symbol + formatted_str if len(symbol) == 1 else formatted_str + " " + symbol
    return "-" + result if value < 0 else result


def format_number(value: float | decimal.Decimal, format_spec: NumberFormat) -> str:
    """Format number with type-specific rules (currency/percent/integer/float).

    Args:
        value: The numeric value to format
        format_spec: NumberFormat specifying how to format

    Returns:
        Formatted string representation of the value
    """
    # numbers.Real covers numpy scalars; NaN / ±Infinity take the one cell text form.
    if not isinstance(value, (numbers.Real, decimal.Decimal)):
        return str(value)
    if _is_non_finite(value):
        return _non_finite_text(value)
    if isinstance(value, numbers.Integral):
        value = int(value)  # fixed-width (numpy) ints wrap on abs()
        if value.bit_length() > 1023:  # int / int overflows float
            value = decimal.Decimal(value)

    format_type = format_spec.type
    precision = format_spec.precision

    if format_type == NumberFormatType.CURRENCY:
        return _format_currency(value=value, precision=precision, symbol=format_spec.symbol or "$")

    elif format_type == NumberFormatType.PERCENT:
        percent_value = _times_hundred(value)
        if _is_non_finite(percent_value):  # overflow
            return f"{_non_finite_text(percent_value)}%"
        formatted_value, suffix, calc_precision = _format_with_notation(
            value=percent_value, default_precision=2, explicit_precision=precision
        )
        return f"{formatted_value:.{calc_precision}f}{suffix}%"

    elif format_type == NumberFormatType.INTEGER:
        formatted_value, suffix, calc_precision = _format_with_notation(
            value=value, default_precision=0, explicit_precision=0, max_precision=0
        )
        return f"{formatted_value:.{calc_precision}f}{suffix}"

    else:  # FLOAT or fallback
        formatted_value, suffix, calc_precision = _format_with_notation(
            value=value, default_precision=3, explicit_precision=precision
        )
        return f"{formatted_value:.{calc_precision}f}{suffix}"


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
