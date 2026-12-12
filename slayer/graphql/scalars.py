"""Custom scalars; every result value is written by the shared value codec (``core.format``), as REST writes it."""

from __future__ import annotations

import decimal
from collections.abc import Callable
from typing import Any

from graphql import (
    BooleanValueNode,
    EnumValueNode,
    FloatValueNode,
    GraphQLError,
    GraphQLFloat,
    GraphQLInt,
    GraphQLScalarType,
    IntValueNode,
    ListValueNode,
    NullValueNode,
    ObjectValueNode,
    StringValueNode,
    ValueNode,
    VariableNode,
)

from slayer.core.format import TemporalKind, finite_float, iso_temporal, json_value, positional_decimal

_LONG_MIN, _LONG_MAX = -(2 ** 63), 2 ** 63 - 1


def _refuse(name: str) -> GraphQLError:
    """The refusal of a result value; it never carries the value."""
    return GraphQLError(f"{name} cannot represent the value the database returned.")


def _written(*, name: str, write: Callable[[Any], Any]) -> Callable[[Any], Any]:
    """``write`` as a serializer whose refusal never carries the value."""
    def serialize(value: Any) -> Any:
        try:
            return write(value)
        except ValueError:
            raise _refuse(name) from None

    return serialize


def _long(value: Any) -> int:
    """An integer, or a decimal with no fractional part."""
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    if isinstance(value, (decimal.Decimal, float)) and finite_float(value) is not None and value == int(value):
        return int(value)
    raise ValueError("not an integer")


def _long_input(value: Any) -> int:
    """An integer; a JSON number arrives as the ``Decimal`` its source text holds."""
    try:
        parsed = _long(value)
    except ValueError:
        parsed = None
    if parsed is None or not _LONG_MIN <= parsed <= _LONG_MAX:
        raise GraphQLError(f"Long takes an integer from {_LONG_MIN} to {_LONG_MAX}.")
    return parsed


def _int_input(value: Any) -> int:
    """GraphQL's ``Int``; a JSON number arrives as the ``Decimal`` its source text holds."""
    if isinstance(value, decimal.Decimal) and value.is_finite() and value == value.to_integral_value():
        value = int(value)
    return GraphQLInt.parse_value(value)


def _decimal_input(value: Any) -> decimal.Decimal:
    """A decimal read from its source text: a string, or a number as the document or the JSON wrote it."""
    if isinstance(value, bool) or not isinstance(value, (str, int, decimal.Decimal)):
        raise GraphQLError("Decimal takes a decimal number, as a string or a number.")
    try:
        parsed = decimal.Decimal(value)
    except decimal.InvalidOperation:
        raise GraphQLError("Decimal takes a decimal number, as a string or a number.") from None
    if not parsed.is_finite():
        raise GraphQLError("Decimal takes a finite decimal number.")
    return parsed


def _float_input(value: Any) -> float:
    """A finite number; a JSON number arrives as the ``Decimal`` its source text holds."""
    if isinstance(value, bool) or not isinstance(value, (int, float, decimal.Decimal)):
        raise GraphQLError("Float takes a number.")
    parsed = finite_float(value)
    if parsed is None:
        raise GraphQLError("Float takes a finite number.")
    return parsed


def _string_input(name: str) -> Callable[[Any], str]:
    """A time operand: any string, passed to the filter unread."""
    def parse(value: Any) -> str:
        if not isinstance(value, str):
            raise GraphQLError(f"{name} takes a string.")
        return value

    return parse


def _value_input(value: Any) -> Any:
    """A ``Value`` operand keeps the JSON type the client sent; an object has no comparison."""
    if isinstance(value, dict):
        raise GraphQLError("Value takes a string, a number, a boolean or a list of them, not an object.")
    if isinstance(value, list):
        return [_value_input(v) for v in value]
    # A number with a fraction is the float a JSON reader gives POST /query for the same text.
    return float(value) if isinstance(value, decimal.Decimal) else value


def _literal_value(node: ValueNode, *, variables: dict[str, Any] | None) -> Any:
    """A document literal as the JSON value it writes; a number keeps its source text as a ``Decimal``."""
    if isinstance(node, VariableNode):
        return (variables or {}).get(node.name.value)
    if isinstance(node, NullValueNode):
        return None
    if isinstance(node, IntValueNode):
        return int(node.value)
    if isinstance(node, FloatValueNode):
        return decimal.Decimal(node.value)
    if isinstance(node, (StringValueNode, BooleanValueNode)):
        return node.value
    if isinstance(node, ListValueNode):
        return [_literal_value(v, variables=variables) for v in node.values]
    kind = "this literal"
    if isinstance(node, EnumValueNode):
        kind = "an enum value"
    elif isinstance(node, ObjectValueNode):
        kind = "an object"
    raise GraphQLError(f"A scalar operand cannot be {kind}.")


def _literal(parse: Callable[[Any], Any]) -> Callable[..., Any]:
    def parse_literal(node: ValueNode, variables: dict[str, Any] | None = None) -> Any:
        return parse(_literal_value(node, variables=variables))

    return parse_literal


def _temporal(kind: TemporalKind) -> Callable[[Any], str]:
    return lambda value: iso_temporal(value, kind=kind)


class _Standard(GraphQLScalarType):
    """A GraphQL built-in scalar with readers or writers of SLayer's; graphql-core refuses a second type of that
    name."""

    reserved_types = {}


_RFC_3339 = "https://www.rfc-editor.org/rfc/rfc3339#section-5.6"
_ISO_8601 = "https://www.iso.org/iso-8601-date-and-time-format.html"


def _scalar(
    name: str, *, description: str, write: Callable[[Any], Any], parse: Callable[[Any], Any],
    specified_by: str | None = None,
) -> GraphQLScalarType:
    return GraphQLScalarType(
        name=name, description=description, serialize=_written(name=name, write=write), parse_value=parse,
        parse_literal=_literal(parse), specified_by_url=specified_by,
    )


SCALARS: dict[str, GraphQLScalarType] = {
    "Float": _Standard(
        name="Float", description=GraphQLFloat.description, serialize=_written(name="Float", write=finite_float),
        parse_value=_float_input, parse_literal=_literal(_float_input)),
    "Int": _Standard(name="Int", description=GraphQLInt.description, serialize=GraphQLInt.serialize,
                     parse_value=_int_input, parse_literal=GraphQLInt.parse_literal),
    "Long": _scalar("Long", description="A 64-bit integer, as a JSON number.", write=_long, parse=_long_input),
    "Decimal": _scalar("Decimal", description="An exact decimal, as a string of its digits.",
                       write=positional_decimal, parse=_decimal_input),
    "Date": _scalar("Date", description="A date, as YYYY-MM-DD.", write=_temporal("date"),
                    parse=_string_input("Date"), specified_by=_RFC_3339),
    "LocalTime": _scalar("LocalTime", description="A time of day, as HH:MM:SS with optional fractional seconds.",
                         write=_temporal("time"), parse=_string_input("LocalTime"), specified_by=_RFC_3339),
    "DateTime": _scalar("DateTime", description="An ISO 8601 timestamp with no offset.", write=_temporal("datetime"),
                        parse=_string_input("DateTime"), specified_by=_ISO_8601),
    "DateTimeTz": _scalar("DateTimeTz", description="An RFC 3339 timestamp with the offset the database returns, as "
                          "POST /query writes it. Under a timeZone argument it is that zone's wall clock, with "
                          "no offset.", write=json_value, parse=_string_input("DateTimeTz"),
                          specified_by=_RFC_3339),
    "Value": _scalar("Value", description="Any value, as its JSON form.", write=json_value, parse=_value_input),
}
