"""The column names a statement mints, collected while it is composed (the scope check reads them)."""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from typing import Generator, Iterable

from sqlglot import exp
from sqlglot.expressions.core import Expr

from slayer.core.minting import mint

_minted: ContextVar[set[str] | None] = ContextVar("slayer_minted_columns", default=None)


@contextmanager
def collecting_minted() -> Generator[set[str], None, None]:
    """Collect every column name minted in the block (a nested block shares the open collection)."""
    open_set = _minted.get()
    if open_set is not None:
        yield open_set
        return
    found: set[str] = set()
    token = _minted.set(found)
    try:
        yield found
    finally:
        _minted.reset(token)


@contextmanager
def capturing_minted() -> Generator[set[str], None, None]:
    """Collect the names minted in the block into a fresh set, out of reach of any open collection."""
    found: set[str] = set()
    token = _minted.set(found)
    try:
        yield found
    finally:
        _minted.reset(token)


def open_minted() -> frozenset[str]:
    """The column names minted so far in the open collection; none outside one."""
    return frozenset(_minted.get() or ())


def record_minted(name: str) -> str:
    """``name``, a minted column, recorded in the open collection."""
    found = _minted.get()
    if found is not None:
        found.add(name)
    return name


def minted_column(base: str, *, taken: Iterable[str]) -> str:
    """A column name minted from ``base`` against ``taken``, recorded in the open collection."""
    return record_minted(mint(base, taken=taken))


def identifiers_in(*nodes: Expr) -> set[str]:
    """Every identifier ``nodes`` spell: the names in scope of a statement part they build."""
    return {i.name for node in nodes for i in node.find_all(exp.Identifier)}


def minted_in(base: str, *nodes: Expr, taken: Iterable[str] = ()) -> str:
    """A name minted from ``base`` against every identifier of ``nodes`` and ``taken``, recorded as a column."""
    return minted_column(base, taken=identifiers_in(*nodes) | set(taken))
