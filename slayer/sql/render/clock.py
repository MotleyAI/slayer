"""Clock reads (queries/time-zones): under a zone, ``now()``, ``current_date()`` and ``current_time()`` are the stage's
one clock reading in its wall clock; a stored value definition's own database clock calls read the same."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Optional

from sqlglot.expressions.core import Expr, Expression

from slayer.sql.dialects import get_dialect
from slayer.sql.dialects.base import SqlDialect
from slayer.sql.dialects.clock_calls import ClockCall, ClockName, ClockReading

__all__ = ["mark_clock_reads", "reads_clock", "read_marked_clocks", "with_zone_clock", "zone_clock"]

#: Meta key of a value definition's own database clock call awaiting the read path.
CLOCK_MARK = "slayer_clock_read"
#: Meta key of a zone's clock reading: the clock function it stands for.
CLOCK_READING = "slayer_clock_reading"
_READINGS: dict[str, ClockReading] = {"now": "timestamp", "current_date": "date", "current_time": "time"}


def _reading(call: ClockCall, *, dialect: SqlDialect) -> Expression:
    out = dialect.clock_reading(call)
    out.meta[CLOCK_READING] = call.name
    return out


def zone_clock(name: ClockName, *, dialect: SqlDialect) -> Optional[Expression]:
    """Clock function ``name`` as the stage's one clock reading in its zone; ``None`` without a zone."""
    if dialect.time_zone is None or dialect.zone_now is None:
        return None
    return _reading(ClockCall(name=name, reading=_READINGS[name]), dialect=dialect)


def _rewritten(tree: Expression, nodes: Sequence[Expr], *, dialect: SqlDialect) -> Expression:
    for node in nodes:
        call = dialect.database_clock(node)
        if call is None or not call.local:
            continue
        reading = _reading(call, dialect=dialect)
        if node is tree:
            return reading
        node.replace(reading)
    return tree


def _zoned(dialect: SqlDialect) -> bool:
    return dialect.time_zone is not None and dialect.zone_now is not None


def with_zone_clock(tree: Expression, *, dialect: SqlDialect) -> Expression:
    """``tree`` (one value definition) with each database clock call read in the stage's zone; unchanged without
    one."""
    return _rewritten(tree, list(tree.walk()), dialect=dialect) if _zoned(dialect) else tree


def mark_clock_reads(tree: Expression, *, dialect: str) -> None:
    """Mark ``tree``'s (one value definition's) database clock calls, for ``read_marked_clocks``."""
    try:
        reader = get_dialect(dialect)
    except KeyError:
        reader = SqlDialect()
    for node in tree.walk():
        if reader.database_clock(node) is not None:
            node.meta[CLOCK_MARK] = True


def read_marked_clocks(tree: Expression, *, dialect: SqlDialect) -> Expression:
    """``tree`` with each marked clock call read in the stage's zone; the marks removed."""
    marked = [n for n in tree.walk() if n.meta.pop(CLOCK_MARK, False)]
    return _rewritten(tree, marked, dialect=dialect) if _zoned(dialect) else tree


def reads_clock(tree: Expr, *, dialect: SqlDialect) -> bool:
    """Whether the statement ``tree`` reads the clock at execution: a database clock call, or a zone's ``now()`` /
    ``current_time()`` reading (a zone's ``current_date()`` is that day's literal)."""
    if any(dialect.database_clock(node) is not None for node in tree.walk()):
        return True
    return any(node.meta.get(CLOCK_READING) in ("now", "current_time") for node in tree.walk())

