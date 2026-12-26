"""Helpers for the conditioned-hop audit regressions (seed: ``tests/_conditioned_fixtures.py``)."""

from __future__ import annotations

from typing import Any

from tests._conditioned_fixtures import norm


def expected_rows(*rows: tuple[Any, ...]) -> list[tuple]:
    """``rows`` normalised and sorted as ``_conditioned_fixtures.rows`` returns them."""
    return sorted((tuple(norm(v) for v in row) for row in rows), key=repr)
