"""The statement-scoped memo: facts derived from objects alive for one statement, keyed by identity. Output-only."""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, Callable, Generator, Hashable, Optional, TypeVar

__all__ = ["memoised", "recall", "remember", "statement_memo"]

T = TypeVar("T")

#: Each entry holds its value and the objects its key names by identity (kept alive while the memo is).
_memo: ContextVar[Optional[dict[Hashable, tuple[Any, tuple[Any, ...]]]]] = ContextVar(
    "slayer_statement_memo", default=None,
)


@contextmanager
def statement_memo() -> Generator[None, None, None]:
    """Memoise inside the block; a nested block shares the open memo."""
    if _memo.get() is not None:
        yield
        return
    token = _memo.set({})
    try:
        yield
    finally:
        _memo.reset(token)


def recall(key: Hashable) -> Optional[tuple[Any]]:
    """``(value,)`` remembered under ``key``; ``None`` on a miss or outside a scope."""
    memo = _memo.get()
    hit = None if memo is None else memo.get(key)
    return None if hit is None else (hit[0],)


def remember(*, key: Hashable, value: T, holds: tuple[Any, ...]) -> T:
    """Remember ``value`` under ``key`` (a no-op outside a scope); ``holds``: the objects ``key`` names by identity."""
    memo = _memo.get()
    if memo is not None:
        memo[key] = (value, holds)
    return value


def memoised(key: Hashable, *, holds: tuple[Any, ...], build: Callable[[], T]) -> T:
    """``build()``, remembered under ``key`` inside a scope."""
    hit = recall(key)
    return hit[0] if hit is not None else remember(key=key, value=build(), holds=holds)
