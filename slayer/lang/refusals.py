"""A correlated form a subquery is not lowered by where it is met: the query whose rows it reads decorrelates it."""

from __future__ import annotations

from typing import NoReturn

from slayer.core.errors import UnsupportedSlayerSqlError


class CorrelationRefused(Exception):
    """A correlated form met while lowering: ``depth`` counts the enclosing queries out to the one whose rows it
    reads; ``error`` is raised when no query decorrelates it."""

    def __init__(self, error: UnsupportedSlayerSqlError, *, depth: int) -> None:
        super().__init__(str(error))
        self.error = error
        self.depth = depth


def refuse_correlation(construct: str, reason: str, *, depth: int = 1) -> NoReturn:
    """Refuse ``construct``, a correlated form outside the equality correlations a subquery is lowered by."""
    raise CorrelationRefused(UnsupportedSlayerSqlError(construct=construct, reason=reason), depth=depth)
