"""Database clock calls (queries/time-zones): which nodes of a database's SQL read its clock, and in which zone."""

from __future__ import annotations

from typing import Literal, Mapping, Optional

from pydantic import BaseModel, ConfigDict
from sqlglot import exp
from sqlglot.expressions.core import Expr

__all__ = ["ClockCall", "ClockName", "ClockReading", "generic_clock_call"]

ClockName = Literal["now", "current_date", "current_time"]
#: The type of a call's zone reading; ``date_time`` is a ``DATE`` carrying the time of day.
ClockReading = Literal["timestamp", "date", "time", "date_time"]

_READING: Mapping[str, ClockReading] = {"now": "timestamp", "current_date": "date", "current_time": "time"}


class ClockCall(BaseModel):
    """A database clock call: the clock function it reads, whether in the database's own zone (a query zone then
    reads it in its own), its zone reading's type and that reading's day offset."""

    model_config = ConfigDict(frozen=True)

    name: ClockName
    local: bool = True
    reading: ClockReading = "timestamp"
    days: int = 0


def _call(name: ClockName, *, local: bool, days: int = 0) -> ClockCall:
    return ClockCall(name=name, local=local, reading=_READING[name], days=days)


#: Typed clock nodes read in the database's zone.
_LOCAL_NODES: Mapping[type, ClockName] = {
    exp.CurrentDate: "current_date", exp.CurrentTimestamp: "now", exp.CurrentDatetime: "now",
    exp.Localtimestamp: "now", exp.Systimestamp: "now", exp.CurrentTime: "current_time", exp.Localtime: "current_time",
}
#: Calls sqlglot leaves anonymous, read in the database's zone: ``(clock function, day offset)``.
_LOCAL_CALLS: Mapping[str, tuple[ClockName, int]] = {
    "today": ("current_date", 0), "curdate": ("current_date", 0), "yesterday": ("current_date", -1),
    "now": ("now", 0), "now64": ("now", 0), "getdate": ("now", 0), "sysdatetime": ("now", 0), "sysdate": ("now", 0),
    "current_datetime": ("now", 0), "current_localtimestamp": ("now", 0), "get_current_timestamp": ("now", 0),
    "curtime": ("current_time", 0),
}
#: Clock reads a zone does not change: read in UTC, or as the database's zone-stamped text.
_UTC_NODES: Mapping[type, ClockName] = {
    exp.UtcDate: "current_date", exp.UtcTimestamp: "now", exp.UtcTime: "current_time", exp.CurrentTimestampLTZ: "now",
}
_UTC_CALLS: Mapping[str, ClockName] = {
    "getutcdate": "now", "sysutcdatetime": "now", "transaction_timestamp": "now", "statement_timestamp": "now",
    "clock_timestamp": "now", "timeofday": "now",
}
#: Read only without arguments: with one they convert their argument.
_NULLARY_UTC_CALLS: Mapping[str, ClockName] = {"unix_timestamp": "now"}
#: A clock reading converted to a named zone where it is read.
_ZONE_CONVERSIONS = (exp.AtTimeZone, exp.ConvertTimezone)


def _converted(node: Expr) -> bool:
    return isinstance(node.parent, _ZONE_CONVERSIONS)


def _typed_names_zone(node: Expr) -> bool:
    """A typed clock call given a zone (``CURRENT_DATE('UTC')``), not a precision; ``SYSDATE`` reads UTC."""
    zone = node.args.get("this")
    return bool(node.args.get("sysdate")) or (zone is not None and not (isinstance(zone, exp.Literal)
                                                                         and not zone.is_string))


def _anonymous_call(node: exp.Anonymous) -> Optional[ClockCall]:
    name = str(node.this).lower()
    if name in _LOCAL_CALLS:
        clock, days = _LOCAL_CALLS[name]
        zone = any(isinstance(a, exp.Literal) and a.is_string for a in node.expressions)  # ``now('UTC')``
        return _call(clock, local=not (zone or _converted(node)), days=days)
    if name in _UTC_CALLS:
        return _call(_UTC_CALLS[name], local=False)
    if name in _NULLARY_UTC_CALLS and not node.expressions:
        return _call(_NULLARY_UTC_CALLS[name], local=False)
    return None


def generic_clock_call(node: Expr) -> Optional[ClockCall]:
    """The clock call ``node`` is in most databases' SQL; ``None``: it reads no clock."""
    if isinstance(node, exp.Anonymous):
        return _anonymous_call(node)
    local = _LOCAL_NODES.get(type(node))
    if local is not None:
        return _call(local, local=not (_typed_names_zone(node) or _converted(node)))
    utc = _UTC_NODES.get(type(node))
    return _call(utc, local=False) if utc is not None else None
