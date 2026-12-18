"""The one minting door: every name SLayer generates for its own use comes from ``mint``."""

from __future__ import annotations

from itertools import count
from typing import Iterable

_PREFIX = "__slayer_"


def mint(base: str, *, taken: Iterable[str]) -> str:
    """The prefixed ``base``, else that with the first numeric suffix equal, without case, to none of ``taken``."""
    folded = {t.casefold() for t in taken}
    return next(name for name in _candidates(base) if name.casefold() not in folded)


def _candidates(base: str) -> Iterable[str]:
    yield _PREFIX + base
    for n in count(1):
        yield f"{_PREFIX}{base}_{n}"
