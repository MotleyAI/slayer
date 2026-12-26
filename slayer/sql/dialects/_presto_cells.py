"""Readers for PyHive's Presto cells: temporal values arrive as text, arrays, maps and rows as JSON text."""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Sequence
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

from slayer.core.errors import ResultCellError

Decode = Callable[[Any], Any]

_ZONED = "timestamp with time zone"
_OFFSET = re.compile(r"([+-])(\d{2}):(\d{2})")
_INTEGERS = frozenset({"tinyint", "smallint", "integer", "bigint"})
_FLOATS = frozenset({"real", "double"})


def _split_top(text: str) -> list[str]:
    """``text`` split on commas outside parentheses and double-quoted names."""
    parts, depth, start, quoted = [], 0, 0, False
    for i, char in enumerate(text):
        if char == '"':
            quoted = not quoted
        elif quoted:
            continue
        elif char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
        elif char == "," and depth == 0:
            parts.append(text[start:i].strip())
            start = i + 1
    parts.append(text[start:].strip())
    return parts


def _parameters(type_text: str, name: str) -> list[str] | None:
    """The parameters of ``name(...)``, else ``None``."""
    if not (type_text.startswith(f"{name}(") and type_text.endswith(")")):
        return None
    return _split_top(type_text[len(name) + 1:-1])


def _field(text: str) -> tuple[str, str]:
    """A row field's name (quotes removed, ``""`` read as ``"``) and type."""
    if not text.startswith('"'):
        name, _, type_text = text.partition(" ")
        return name, type_text.strip()
    end = 1
    while (end := text.index('"', end)) + 1 < len(text) and text[end + 1] == '"':
        end += 2
    return text[1:end].replace('""', '"'), text[end + 1:].strip()


def _zone(text: str) -> Any:
    found = _OFFSET.fullmatch(text)
    if found is None:
        return timezone.utc if text == "UTC" else ZoneInfo(text)
    sign, hours, minutes = found.groups()
    offset = timedelta(hours=int(hours), minutes=int(minutes))
    return timezone(-offset if sign == "-" else offset)


def _zoned_timestamp(text: str) -> datetime:
    wall, _, zone = text.rpartition(" ")
    return datetime.fromisoformat(wall).replace(tzinfo=_zone(zone))


def _json(value: Any) -> Any:
    return json.loads(value) if isinstance(value, str) else value


def _list(element: Decode) -> Decode:
    return lambda value: [None if e is None else element(e) for e in _json(value)]


def _map(key: Decode, value: Decode) -> Decode:
    return lambda cell: {key(k): None if v is None else value(v) for k, v in _json(cell).items()}


def _row(fields: list[tuple[str, Decode]]) -> Decode:
    def read(cell: Any) -> dict[str, Any]:
        values = _json(cell)
        if len(values) != len(fields):
            raise ValueError(f"{len(values)} values for {len(fields)} fields")
        return {name: None if v is None else decode(v) for (name, decode), v in zip(fields, values, strict=True)}
    return read


def _number(kind: type) -> Decode:
    return lambda value: value if isinstance(value, kind) and not isinstance(value, bool) else kind(value)


def _identity(value: Any) -> Any:
    return value


def _decoder(type_text: str) -> Decode | None:
    """How a value of Presto type ``type_text`` reads from its text or JSON form; ``None``: as the driver returns it."""
    if (inner := _parameters(type_text, "array")) is not None:
        return _list(_decoder(inner[0]) or _identity)
    if (inner := _parameters(type_text, "map")) is not None:
        return _map(_decoder(inner[0]) or _identity, _decoder(inner[1]) or _identity)
    if (inner := _parameters(type_text, "row")) is not None:
        return _row([(name, _decoder(t) or _identity) for name, t in map(_field, inner)])
    return _scalar_decoder(type_text)


def _scalar_decoder(type_text: str) -> Decode | None:
    base = type_text.split("(")[0].strip()
    if type_text == _ZONED:
        return _zoned_timestamp
    if base == "time" and not type_text.endswith(" with time zone"):
        return time.fromisoformat
    if base in _INTEGERS:
        return _number(int)
    if base in _FLOATS:
        return _number(float)
    return _SCALARS.get(base)


_SCALARS: dict[str, Decode] = {
    "timestamp": datetime.fromisoformat,
    "date": date.fromisoformat,
    "decimal": lambda value: Decimal(value if isinstance(value, str) else str(value)),
}


#: Top-level cell types PyHive returns as text.
_TEXT_CELLS = ("date", "timestamp", "time", "array(", "map(", "row(")


def cell_readers(description: Sequence[Any]) -> dict[int, Decode]:
    """Per result column a reader of the text PyHive returns for its type, failing with the column named."""
    readers: dict[int, Decode] = {}
    for i, row in enumerate(description):
        name, type_text = row[0], str(row[1] or "").strip().lower()
        decode = _decoder(type_text) if type_text.startswith(_TEXT_CELLS) else None
        if decode is not None:
            readers[i] = _checked(decode, column=name, type_text=type_text)
    return readers


def _checked(decode: Decode, *, column: str, type_text: str) -> Decode:
    def read(value: Any) -> Any:
        try:
            return decode(value)
        # A missing zone is a KeyError; a map cell holding no JSON object, an AttributeError.
        except (ValueError, TypeError, KeyError, AttributeError, ArithmeticError) as exc:
            raise ResultCellError(column=column, value=str(value), type_name=type_text, database="Presto") from exc
    return read
