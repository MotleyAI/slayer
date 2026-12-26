"""Ordering direction: the shared synonym table and the rank-family ``direction=`` / ``order_by=`` rules."""

from typing import Any

from slayer.core.errors import TransformArgumentError

DIRECTION_NORMALIZE = {
    "asc": "asc",
    "ascending": "asc",
    "desc": "desc",
    "descending": "desc",
}

#: Rank-family transforms whose ordering direction is required.
DIRECTED_RANK_TRANSFORMS = frozenset({"rank", "dense_rank"})
#: Rank-family transforms ordering ascending unless told otherwise.
ASCENDING_RANK_TRANSFORMS = frozenset({"ntile", "percent_rank"})
#: The rank family's ordering keywords.
RANK_ORDER_KWARGS = frozenset({"direction", "order_by"})
#: The sort-item wrappers of ``order_by=``.
SORT_ITEMS = frozenset({"asc", "desc"})

_ACCEPTED = "asc, desc, ascending or descending (any case)"
_SPELLING = "order_by=[desc(x), asc(y)]"


def normalize_direction(value: Any) -> str | None:
    """``asc`` / ``desc`` for a recognised direction word, else ``None``."""
    if not isinstance(value, str):
        return None
    return DIRECTION_NORMALIZE.get(value.strip().lower())


def with_direction_kwarg(*, op: str, accepted: frozenset[str]) -> frozenset[str]:
    """``accepted`` plus the ordering keywords when ``op`` is rank-family, for error listings."""
    return accepted | RANK_ORDER_KWARGS if op in DIRECTED_RANK_TRANSFORMS | ASCENDING_RANK_TRANSFORMS else accepted


def spells_direction(*, op: str, descending: bool) -> bool:
    """A one-key rank's direction appears in its spelling: always, but an ``ntile`` / ``percent_rank`` ``asc``."""
    return descending or op not in ASCENDING_RANK_TRANSFORMS


def rank_direction(*, op: str, given: bool, value: Any = None) -> str | None:
    """A one-key rank-family call's direction (``value`` is the literal, or any non-``str``); ``None`` off the family."""
    if op not in DIRECTED_RANK_TRANSFORMS | ASCENDING_RANK_TRANSFORMS:
        return None
    if not given:
        if op in ASCENDING_RANK_TRANSFORMS:
            return "asc"
        raise TransformArgumentError(
            summary=f"Transform '{op}' needs an ordering direction.",
            suggestion=(
                f"pass direction='asc' (lowest first) or direction='desc' (highest first), "
                f"e.g. {op}(sum(orders.amount), direction='desc'), or several sort keys as {op}({_SPELLING})."
            ),
        )
    normalized = normalize_direction(value)
    if normalized is None:
        got = repr(value) if isinstance(value, str) else "a value that is not a string literal"
        raise TransformArgumentError(
            summary=f"Transform '{op}' direction must be {_ACCEPTED}; got {got}.",
            suggestion=f"write {op}(..., direction='asc') or {op}(..., direction='desc').",
        )
    return normalized


def order_by_conflict(*, op: str, positional: bool, direction: bool) -> TransformArgumentError:
    """``order_by=`` given beside a positional value or ``direction=``."""
    if direction:
        return TransformArgumentError(
            summary=f"Transform '{op}' takes direction= or order_by=, not both: direction= is the one-key spelling "
            f"of order_by=.",
            suggestion=f"give each sort key its direction inside the list, e.g. {op}({_SPELLING}).",
        )
    assert positional
    return TransformArgumentError(
        summary=f"Transform '{op}' takes its value positionally or as order_by= sort keys, not both.",
        suggestion=f"move the value into the list as its first sort key, e.g. {op}({_SPELLING}).",
    )


def empty_order_by(*, op: str) -> TransformArgumentError:
    return TransformArgumentError(
        summary=f"Transform '{op}' got an empty order_by=; it needs at least one sort key.",
        suggestion=f"write {op}({_SPELLING}).",
    )


def bare_sort_item(*, op: str, written: str) -> TransformArgumentError:
    return TransformArgumentError(
        summary=f"Transform '{op}' order_by= item `{written}` has no direction; each item is asc(…) or desc(…).",
        suggestion=f"write asc({written}) or desc({written}), e.g. {op}({_SPELLING}).",
    )


def sort_item_outside_order_by(*, written: str) -> TransformArgumentError:
    return TransformArgumentError(
        summary=f"`{written}`: asc(…) and desc(…) are order_by= items only, of rank, dense_rank, ntile and "
        f"percent_rank.",
        suggestion=f"write rank({_SPELLING}), or use direction= for a single sort key.",
    )
