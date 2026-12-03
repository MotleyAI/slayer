"""A relationship's Ossie steps: every direction Layer 3 walks it in (``relational_semantics.md`` §4)."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import Optional

from slayer.core.enums import RelationshipCardinality

__all__ = ["Keyed", "ossie_step_directions"]

#: ``keyed(dataset, fields)``: whether ``fields`` are a key of ``dataset``.
Keyed = Callable[[str, Sequence[str]], bool]


def ossie_step_directions(
    *, declaring: str, to: str, cardinality: Optional[RelationshipCardinality], declaring_keys: Sequence[str],
    to_keys: Sequence[str], keyed: Keyed,
) -> list[tuple[str, str]]:
    """Each ``(from, to)`` a relationship declared on ``declaring`` to ``to`` steps in: declaring→target for
    many-to-one and one-to-one, target→declaring for one-to-many and one-to-one, none for many-to-many or a
    self-relationship; an unset cardinality steps towards each side whose relationship keys are a key of it."""
    if declaring == to or cardinality is RelationshipCardinality.MANY_TO_MANY:
        return []
    forward, backward = (declaring, to), (to, declaring)
    if cardinality is RelationshipCardinality.MANY_TO_ONE:
        return [forward]
    if cardinality is RelationshipCardinality.ONE_TO_MANY:
        return [backward]
    if cardinality is RelationshipCardinality.ONE_TO_ONE:
        return [forward, backward]
    return [*([forward] if keyed(to, to_keys) else []), *([backward] if keyed(declaring, declaring_keys) else [])]
