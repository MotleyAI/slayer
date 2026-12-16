"""Names compared as Ossie compares identifiers: a regular identifier without regard to case, any other as written."""

from __future__ import annotations

import re
from collections.abc import Iterable

_REGULAR = re.compile(r"(?!\d)\w+")


def identifier_key(name: str, *, quoted: bool = False) -> str:
    """The comparison key of a declared name, or of a reference part (``quoted`` when written in double quotes)."""
    return name if quoted or not _REGULAR.fullmatch(name) else name.upper()


def names_match(declared: str, name: str, *, quoted: bool = False) -> bool:
    """Whether reference part ``name`` names ``declared``: exactly when ``quoted``, else as Ossie compares identifiers."""
    return declared == name if quoted else identifier_key(declared) == identifier_key(name)


def named(declared: Iterable[str], name: str, *, quoted: bool = False) -> str | None:
    """The first of ``declared`` that reference part ``name`` names."""
    return next((d for d in declared if names_match(d, name, quoted=quoted)), None)
