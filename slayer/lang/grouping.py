"""Grouping sets: the sets a ``GROUP BY`` holding ``ROLLUP``, ``CUBE`` or ``GROUPING SETS`` expands to (SQL standard)."""

from __future__ import annotations

from itertools import combinations, product
from typing import List, Sequence, Tuple

from slayer.core.syntax import GroupingElement, SqlExpr

#: A grouping set: its keys as written.
GroupingSet = Tuple[SqlExpr, ...]


def grouping_sets(elements: Sequence[GroupingElement]) -> List[GroupingSet]:
    """The grouping sets of a ``GROUP BY`` list: the cross product of its elements' sets."""
    return _cross([element_sets(e) for e in elements])


def element_sets(element: GroupingElement) -> List[GroupingSet]:
    """The grouping sets one element expands to."""
    if element.kind == "key":
        assert element.expr is not None
        return [(element.expr,)]
    if element.kind == "empty":
        return [()]
    if element.kind == "composite":
        return _cross([element_sets(m) for m in element.members])
    members = [element_sets(m) for m in element.members]
    if element.kind == "ROLLUP":
        return [s for n in range(len(members), -1, -1) for s in _cross(members[:n])]
    if element.kind == "CUBE":
        return [s for n in range(len(members), -1, -1) for chosen in combinations(members, n) for s in _cross(chosen)]
    return [s for sets in members for s in sets]  # GROUPING SETS


def _cross(choices: Sequence[List[GroupingSet]]) -> List[GroupingSet]:
    return [tuple(k for s in combo for k in s) for combo in product(*choices)]
