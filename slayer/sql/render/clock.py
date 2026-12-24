"""Clock reads (queries/time-zones): under a zone, ``now()``, ``current_date()`` and ``current_time()`` are the stage's
one clock reading in its wall clock; a stored definition's database clock calls are read the same way."""

from __future__ import annotations

from typing import Mapping, Optional

from sqlglot import exp
from sqlglot.expressions.core import Expression

from slayer.core.enums import DataType
from slayer.sql.dialects.base import SqlDialect

__all__ = ["clock_reads", "zone_clock", "with_zone_clock"]

#: A database's own clock call, by node type, as the clock function it reads in the database's zone.
_LOCAL_NODES: Mapping[type, str] = {
    exp.CurrentDate: "current_date", exp.CurrentTimestamp: "now", exp.CurrentDatetime: "now",
    exp.Localtimestamp: "now", exp.Systimestamp: "now", exp.CurrentTime: "current_time", exp.Localtime: "current_time",
}
#: The same, for a call sqlglot leaves anonymous.
_LOCAL_CALLS: Mapping[str, str] = {
    "today": "current_date", "curdate": "current_date", "now": "now", "getdate": "now", "sysdatetime": "now",
    "current_datetime": "now", "current_localtimestamp": "now", "curtime": "current_time",
}
#: Clock calls read in UTC: they read the clock, but a zone does not change them.
_UTC_NODES: Mapping[type, str] = {exp.UtcDate: "current_date", exp.UtcTimestamp: "now", exp.UtcTime: "current_time",
                                  exp.CurrentTimestampLTZ: "now"}
_UTC_CALLS: Mapping[str, str] = {
    "getutcdate": "now", "sysutcdatetime": "now", "transaction_timestamp": "now", "statement_timestamp": "now",
    "clock_timestamp": "now", "unix_timestamp": "now",
}


#: A clock reading converted to a named zone where it is read.
_ZONE_CONVERSIONS = (exp.AtTimeZone, exp.ConvertTimezone)


def _call_name(node: Expression) -> Optional[str]:
    return str(node.this).lower() if isinstance(node, exp.Anonymous) else None


def _clock(node: Expression) -> Optional[str]:
    """The clock function ``node`` reads, in whatever zone."""
    return (_LOCAL_NODES.get(type(node)) or _UTC_NODES.get(type(node))
            or _LOCAL_CALLS.get(_call_name(node) or "") or _UTC_CALLS.get(_call_name(node) or ""))


def _names_a_zone(node: Expression) -> bool:
    """A typed clock call given a zone (``CURRENT_DATE('UTC')``), not a precision, or Snowflake's UTC ``SYSDATE``."""
    zone = node.args.get("this") if not isinstance(node, exp.Anonymous) else None
    return bool(node.args.get("sysdate")) or (zone is not None and not (
        isinstance(zone, exp.Literal) and not zone.is_string))


def _local_clock(node: Expression) -> Optional[str]:
    """The clock function ``node`` reads in the database's zone; ``None`` for any other node."""
    name = _LOCAL_NODES.get(type(node)) or _LOCAL_CALLS.get(_call_name(node) or "")
    if name is None or _names_a_zone(node) or isinstance(node.parent, _ZONE_CONVERSIONS):
        return None
    return name


def clock_reads(tree: Expression) -> frozenset[str]:
    """The clock functions ``tree``'s database clock calls read."""
    return frozenset(name for name in map(_clock, tree.walk()) if name is not None)


def zone_clock(name: str, *, dialect: SqlDialect) -> Optional[Expression]:
    """Clock function ``name`` as the stage's one clock reading in its zone; ``None`` without a zone."""
    now = dialect.zone_now if dialect.time_zone is not None else None
    if now is None:
        return None
    if name == "now":
        return dialect.build_temporal_literal(value=now, dt=DataType.DATETIME)
    if name == "current_date":
        return dialect.build_temporal_literal(value=now.date(), dt=DataType.DATE)
    return dialect.build_time_literal(now.time())


def with_zone_clock(tree: Expression, *, dialect: SqlDialect) -> Expression:
    """``tree`` with each database clock call read in the stage's zone; unchanged without one."""
    if dialect.time_zone is None or dialect.zone_now is None:
        return tree
    for node in [n for n in tree.walk() if _local_clock(n) is not None]:
        name = _local_clock(node) or ""
        if name == "current_date" and dialect.current_date_has_time:
            name = "now"
        reading = zone_clock(name, dialect=dialect)
        assert reading is not None
        if node is tree:
            return reading
        node.replace(reading)
    return tree
