"""Readers for MotherDuck's cells that arrive in another form than in-process DuckDB returns them: the text of a
STRUCT, a MAP, a nested list or a list of them, an ENUM list, a UNION, and a FLOAT at double precision.

The endpoint sends a nested value as DuckDB's own display text, which reads only by the column's DuckDB type: ``[[1]]``
is the same text for ``INTEGER[][]`` and ``VARCHAR[][]``. A type or value this module cannot read fails closed.
"""

from __future__ import annotations

import re
import struct
import uuid
from collections.abc import Callable
from datetime import date, datetime, time
from decimal import Decimal, InvalidOperation
from typing import Any, Literal, Optional

from pydantic import BaseModel, ConfigDict

from slayer.core.errors import UnreadableResultValueError

#: The endpoint's type OIDs of DuckDB's nested types; a list of STRUCTs or MAPs is a Postgres array of their texts.
NESTED_LIST_OID = 17000
STRUCT_OID = 17001
STRUCT_ARRAY_OID = 17002
MAP_OID = 17003
MAP_ARRAY_OID = 17004
#: The types whose text reads only by the column's DuckDB type, which ``DESCRIBE`` names.
NESTED_OIDS = frozenset({NESTED_LIST_OID, STRUCT_OID, STRUCT_ARRAY_OID, MAP_OID, MAP_ARRAY_OID})
_PG_ARRAY_OIDS = frozenset({STRUCT_ARRAY_OID, MAP_ARRAY_OID})
ENUM_ARRAY_OID = 17006
UNION_OID = 17007
UNION_ARRAY_OID = 17008
FLOAT_OID = 700
FLOAT_ARRAY_OID = 1021

_INTEGERS = frozenset({
    "TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT", "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT", "UHUGEINT",
})
_BOOLEANS = {"true": True, "false": False}


def binary32(value: float) -> float:
    """``value`` rounded to a FLOAT and widened back, as in-process DuckDB returns a FLOAT."""
    return struct.unpack("f", struct.pack("f", value))[0]


_SCALARS: dict[str, Callable[[str], Any]] = {
    **dict.fromkeys(_INTEGERS, int),
    "FLOAT": lambda text: binary32(float(text)), "DOUBLE": float, "VARCHAR": str, "BOOLEAN": _BOOLEANS.__getitem__,
    "DATE": date.fromisoformat, "TIMESTAMP": datetime.fromisoformat, "TIME": time.fromisoformat, "UUID": uuid.UUID,
}
_FIXED_SIZE = re.compile(r"\[\d*\]")


class DuckType(BaseModel):
    """A DuckDB type: a scalar by name, or a list, STRUCT or MAP of its ``children``."""

    model_config = ConfigDict(frozen=True)

    kind: Literal["scalar", "list", "struct", "map"]
    name: str = ""
    children: tuple[DuckType, ...] = ()
    fields: tuple[str, ...] = ()


# --------------------------------------------------------------------------- #
# Types
# --------------------------------------------------------------------------- #
class _TypeText:
    def __init__(self, text: str) -> None:
        self.text, self.i = text, 0

    def fail(self) -> UnreadableResultValueError:
        return UnreadableResultValueError(f"unreadable DuckDB type {self.text!r}")

    def skip(self) -> None:
        while self.i < len(self.text) and self.text[self.i] == " ":
            self.i += 1

    def take(self, token: str) -> bool:
        self.skip()
        if self.text.startswith(token, self.i):
            self.i += len(token)
            return True
        return False

    def word_end(self, i: int) -> int:
        while i < len(self.text) and (self.text[i].isalnum() or self.text[i] == "_"):
            i += 1
        return i

    def ident(self, *, spaced: bool = False) -> str:
        """A quoted or bare name; ``spaced``: a type name, which may span words (``TIMESTAMP WITH TIME ZONE``)."""
        self.skip()
        if self.text.startswith('"', self.i):
            end = self.i + 1
            while True:
                end = self.text.find('"', end)
                if end < 0:
                    raise self.fail()
                if self.text.startswith('""', end):
                    end += 2
                    continue
                name, self.i = self.text[self.i + 1:end].replace('""', '"'), end + 1
                return name
        start = self.i
        if start >= len(self.text) or not (self.text[start].isalpha() or self.text[start] == "_"):
            raise self.fail()
        end = self.word_end(start)
        while spaced and self.text.startswith(" ", end) and self.text[end + 1:end + 2].isalpha():
            end = self.word_end(end + 1)
        self.i = end
        return self.text[start:end]

    def args(self) -> None:
        """Skip a parenthesised argument list (``DECIMAL(10,2)``, ``ENUM('a', 'b')``)."""
        depth, quoted = 0, False
        while self.i < len(self.text):
            char = self.text[self.i]
            self.i += 1
            if char == "'":
                quoted = not quoted
            elif not quoted and char == "(":
                depth += 1
            elif not quoted and char == ")":
                depth -= 1
                if depth == 0:
                    return
        raise self.fail()

    def need(self, token: str) -> None:
        if not self.take(token):
            raise self.fail()

    def struct(self) -> DuckType:
        fields, children = [], []
        while True:
            fields.append(self.ident())
            children.append(self.type())
            if self.take(")"):
                return DuckType(kind="struct", children=tuple(children), fields=tuple(fields))
            self.need(",")

    def map(self) -> DuckType:
        key = self.type()
        self.need(",")
        value = self.type()
        self.need(")")
        return DuckType(kind="map", children=(key, value))

    def base(self) -> DuckType:
        name = self.ident(spaced=True).upper()
        if name == "STRUCT" and self.take("("):
            return self.struct()
        if name == "MAP" and self.take("("):
            return self.map()
        self.skip()
        if self.text.startswith("(", self.i):
            self.args()
        return DuckType(kind="scalar", name=name)

    def type(self) -> DuckType:
        """A base type, then each ``[]`` / ``[n]`` making it a list."""
        out = self.base()
        while True:
            self.skip()
            match = _FIXED_SIZE.match(self.text, self.i)
            if match is None:
                return out
            self.i = match.end()
            out = DuckType(kind="list", children=(out,))


def parse_type(text: str) -> DuckType:
    """``text`` (as DuckDB's ``DESCRIBE`` names a type) as a ``DuckType``."""
    parsed = _TypeText(text)
    out = parsed.type()
    parsed.skip()
    if parsed.i != len(text):
        raise parsed.fail()
    return out


# --------------------------------------------------------------------------- #
# Values
# --------------------------------------------------------------------------- #
class _ValueText:
    def __init__(self, text: str) -> None:
        self.text, self.i = text, 0

    def fail(self, why: str) -> UnreadableResultValueError:
        return UnreadableResultValueError(f"unreadable MotherDuck value {self.text!r}: {why}")

    def skip(self) -> None:
        while self.i < len(self.text) and self.text[self.i] == " ":
            self.i += 1

    def expect(self, char: str) -> None:
        self.skip()
        if not self.text.startswith(char, self.i):
            raise self.fail(f"expected {char!r} at {self.i}")
        self.i += 1

    def peek(self, char: str) -> bool:
        self.skip()
        return self.text.startswith(char, self.i)

    def token(self, stops: str) -> Optional[str]:
        """A quoted string, or bare text up to one of ``stops``; bare ``NULL`` is None."""
        self.skip()
        if self.text.startswith("'", self.i):
            out, self.i = _quoted(self.text, self.i, end=len(self.text))
            return out
        end = self.i
        while end < len(self.text) and self.text[end] not in stops:
            end += 1
        bare, self.i = self.text[self.i:end], end
        if not bare:
            raise self.fail(f"empty value at {end}")
        return None if bare == "NULL" else bare

    def items(self, close: str, item: Callable[[], Any]) -> list[Any]:
        out: list[Any] = []
        if self.peek(close):
            self.i += 1
            return out
        while True:
            out.append(item())
            if self.peek(close):
                self.i += 1
                return out
            self.expect(",")

    def value(self, kind: DuckType, stops: str) -> Any:
        if kind.kind == "scalar" or self.peek_null(stops):
            return self.scalar(kind, self.token(stops))
        if kind.kind == "list":
            self.expect("[")
            return self.items("]", lambda: self.value(kind.children[0], ",]"))
        self.expect("{")
        if kind.kind == "map":
            key, value = kind.children
            pairs = self.items("}", lambda: (self.value(key, "="), self.after("=", value, ",}")))
            if key.kind == "scalar":
                return dict(pairs)
            return {"key": [k for k, _ in pairs], "value": [v for _, v in pairs]}  # DuckDB's form for unhashable keys
        out: dict[str, Any] = {}
        for position, (name, child) in enumerate(zip(kind.fields, kind.children)):
            if position:
                self.expect(",")
            if self.token(":") != name:
                raise self.fail(f"expected the field {name!r}")
            self.expect(":")
            out[name] = self.value(child, ",}")
        self.expect("}")
        return out

    def peek_null(self, stops: str) -> bool:
        self.skip()
        end = self.i + 4
        return self.text.startswith("NULL", self.i) and (end == len(self.text) or self.text[end] in stops)

    def after(self, char: str, kind: DuckType, stops: str) -> Any:
        self.expect(char)
        return self.value(kind, stops)

    def scalar(self, kind: DuckType, text: Optional[str]) -> Any:
        if text is None:
            return None
        if kind.kind != "scalar":
            raise self.fail(f"text {text!r} where a nested value belongs")
        read = _scalar_reader(kind.name)
        if read is None:
            raise self.fail(f"a {kind.name} element is not readable from its text")
        try:
            return read(text)
        except (ValueError, KeyError, InvalidOperation, OverflowError, struct.error) as exc:
            raise self.fail(f"{text!r} is not a {kind.name}") from exc


def _scalar_reader(name: str) -> Optional[Callable[[str], Any]]:
    if name.startswith(("DECIMAL", "NUMERIC")):
        return Decimal
    if name.startswith("ENUM"):
        return str
    return _SCALARS.get(name)


def read_value(text: str, kind: DuckType) -> Any:
    """DuckDB's display ``text`` of a ``kind`` value, as in-process DuckDB returns it."""
    parsed = _ValueText(text)
    out = parsed.value(kind, "")
    parsed.skip()
    if parsed.i != len(text):
        raise parsed.fail(f"trailing text at {parsed.i}")
    return out


def _quoted(text: str, i: int, *, end: int) -> tuple[str, int]:
    """The string quoted at ``text[i]`` (its quote character; a backslash escapes the next one) and the index after
    its closing quote, which must come before ``end``."""
    quote, buf, i = text[i], [], i + 1
    while i < end and text[i] != quote:
        i += text[i] == "\\"
        if i < end:
            buf.append(text[i])
        i += 1
    if i >= end:
        raise UnreadableResultValueError(f"unreadable MotherDuck value {text!r}: unterminated string")
    return "".join(buf), i + 1


def _pg_array_item(text: str, i: int, *, end: int) -> tuple[Optional[str], int]:
    """The element at ``text[i]`` (quoted, bare or ``NULL``) and the index after it."""
    if text[i] == '"':
        return _quoted(text, i, end=end)
    stop = text.find(",", i, end)
    stop = end if stop < 0 else stop
    if stop == i:  # an empty element is quoted (``""``)
        raise UnreadableResultValueError(f"unreadable MotherDuck array {text!r}")
    return (None if text[i:stop] == "NULL" else text[i:stop]), stop


def _pg_array_items(text: str) -> list[Optional[str]]:
    """The elements of a one-dimensional Postgres array literal (``{"{'a': 1}",NULL}``)."""
    if not (text.startswith("{") and text.endswith("}")):
        raise UnreadableResultValueError(f"unreadable MotherDuck array {text!r}")
    out: list[Optional[str]] = []
    i, end = 1, len(text) - 1
    while i < end:
        item, i = _pg_array_item(text, i, end=end)
        out.append(item)
        if i < end and (text[i] != "," or i + 1 == end):
            raise UnreadableResultValueError(f"unreadable MotherDuck array {text!r}")
        i += 1
    return out


def _failing(why: str) -> Callable[[Any], Any]:
    def unread(value: Any) -> Any:
        raise UnreadableResultValueError(f"MotherDuck sent {why}: {value!r}")
    return unread


def nested_reader(oid: int, type_text: Optional[str]) -> Callable[[Any], Any]:
    """The reader of a nested column's text cells by its DuckDB type; without one, every non-NULL cell fails."""
    if type_text is None:
        return _failing("a nested value without its type")
    kind = parse_type(type_text)

    def read(value: Any) -> Any:
        if not isinstance(value, str):
            return value
        if oid in _PG_ARRAY_OIDS and kind.kind == "list":
            return [None if item is None else read_value(item, kind.children[0]) for item in _pg_array_items(value)]
        return read_value(value, kind)
    return read


def _enum_list(value: Any) -> Any:
    """Each element of the Postgres array is the label itself."""
    return _pg_array_items(value) if isinstance(value, str) else value


def _float(value: Any) -> Any:
    return binary32(value) if isinstance(value, float) else value


def _float_list(value: Any) -> Any:
    return [_float(v) for v in value] if isinstance(value, list) else value


_UNTYPED: dict[int, Callable[[Any], Any]] = {
    ENUM_ARRAY_OID: _enum_list, FLOAT_OID: _float, FLOAT_ARRAY_OID: _float_list,
    **dict.fromkeys((UNION_OID, UNION_ARRAY_OID), _failing("a UNION value, whose text does not say its member")),
}


def cell_reader(oid: int, type_text: Optional[str]) -> Optional[Callable[[Any], Any]]:
    """The reader of a column's non-NULL cells, by its type OID (and DuckDB type, for a nested one); ``None``: the
    driver's value is DuckDB's."""
    if oid in NESTED_OIDS:
        return nested_reader(oid, type_text)
    return _UNTYPED.get(oid)
