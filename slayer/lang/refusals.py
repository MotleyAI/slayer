"""The one refusal of a correlated form SLayer SQL does not lower yet; joined relations lift it."""

from __future__ import annotations

from typing import NoReturn

from slayer.core.errors import UnsupportedSlayerSqlError


def refuse_correlation(construct: str, reason: str) -> NoReturn:
    """Refuse ``construct``, a correlated form outside the equality correlations a subquery is lowered by."""
    raise UnsupportedSlayerSqlError(construct=construct, reason=reason)
