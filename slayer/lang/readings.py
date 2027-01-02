"""A refused statement's readings: a refusal's one rewrite, made under a forgiving conversion instead of raised."""

from __future__ import annotations

import contextlib
from collections.abc import Generator
from contextvars import ContextVar
from typing import Dict, List, Optional, Tuple

from slayer.core.errors import SlayerError
from slayer.core.warnings import ReadAsWarning


class Readings:
    """The readings a forgiving conversion made, one per distinct pair, in order."""

    def __init__(self) -> None:
        self._made: Dict[Tuple[str, str], ReadAsWarning] = {}

    def made(self) -> List[ReadAsWarning]:
        return list(self._made.values())

    def record(self, reading: ReadAsWarning) -> None:
        self._made.setdefault((reading.written, reading.read_as), reading)


_active: ContextVar[Optional[Readings]] = ContextVar("slayer_sql_readings", default=None)


def read(refusal: SlayerError) -> ReadAsWarning:
    """``refusal``'s reading, made when a forgiving conversion runs; else ``refusal`` is raised."""
    readings, reading = _active.get(), refusal.reading
    if readings is None or reading is None:
        raise refusal
    readings.record(reading)
    return reading


def reading(written: str, read_as: str) -> ReadAsWarning:
    return ReadAsWarning(written=written, read_as=read_as)


@contextlib.contextmanager
def forgiving(readings: Optional[Readings]) -> Generator[None]:
    """Within the block a refusal carrying a reading is read into ``readings``; with ``None`` it is raised."""
    token = _active.set(readings)
    try:
        yield
    finally:
        _active.reset(token)


@contextlib.contextmanager
def noted() -> Generator[List[ReadAsWarning]]:
    """Within the block, the readings made: listed once it ends, and made in the enclosing conversion too."""
    made: List[ReadAsWarning] = []
    outer = _active.get()
    if outer is None:
        yield made
        return
    inner = Readings()
    token = _active.set(inner)
    try:
        yield made
    finally:
        _active.reset(token)
        for one in inner.made():
            outer.record(one)
            made.append(one)


def quietly() -> contextlib.AbstractContextManager[None]:
    """Within the block every reading is made and none reported: a probe of what a fragment reads."""
    return forgiving(Readings())
