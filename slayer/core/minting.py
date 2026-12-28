"""The one minting door: every name SLayer generates for its own use comes from ``mint``."""

from __future__ import annotations

from itertools import count
from typing import Callable, Iterable

_PREFIX = "__slayer_"


def _as_is(name: str) -> str:
    return name


def _nothing(_name: str) -> bool:
    return False


def mint(base: str, *, taken: Iterable[str], fit: Callable[[str], str] = _as_is,
         avoid: Callable[[str], bool] = _nothing) -> str:
    """The prefixed ``base``, else that with the first numeric suffix, as ``fit`` emits it, equal without case to
    none of ``taken`` and not one ``avoid`` holds."""
    folded = {t.casefold() for t in taken}
    return next(name for name in map(fit, _candidates(base)) if name.casefold() not in folded and not avoid(name))


def may_be_minted(name: str) -> bool:
    """Whether ``name`` is spelled as ``mint`` spells, so may be a minted name; never its role."""
    return name.startswith(_PREFIX)


def _candidates(base: str) -> Iterable[str]:
    yield _PREFIX + base
    for n in count(1):
        yield f"{_PREFIX}{base}_{n}"
