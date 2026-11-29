"""Result column names: a repeated name, ignoring case, takes the first free numeric suffix."""

from __future__ import annotations

from typing import List, Sequence


def result_names(names: Sequence[str]) -> List[str]:
    """``names`` with each repeat (case-insensitive) renamed ``<name>_<n>``, the smallest ``n`` no other column has."""
    used: set[str] = set()
    out: List[str] = []
    for i, name in enumerate(names):
        later = {n.casefold() for n in names[i + 1:]}
        chosen, n = name, 0
        while chosen.casefold() in used or (n and chosen.casefold() in later):
            n += 1
            chosen = f"{name}_{n}"
        used.add(chosen.casefold())
        out.append(chosen)
    return out
