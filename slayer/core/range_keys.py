"""A dataset's range key: the declaration, and the as-of key whose end is the next start of the same key."""

from __future__ import annotations

from functools import lru_cache
from collections.abc import Callable, Hashable
from typing import Any, Sequence

from pydantic import ConfigDict, Field, ValidationInfo, field_validator

from slayer.core.assignment import AtomicAssignment
from slayer.core.enums import DataType
from slayer.core.field_expression import Expression, portable_text
from slayer.core.syntax import DottedRef, OrderItem, Ref, ScalarCall, WindowCall, parse_expr

__all__ = ["RangeKey", "Read", "ReadOf", "is_as_of_end", "orderable", "range_key_text", "reference_of"]


#: A range's bound as written: a field, or a point of several fields.
Bound = str | list[str]


def _fields(bound: str | list[str]) -> tuple[str, ...]:
    return (bound,) if isinstance(bound, str) else tuple(bound)


class RangeKey(AtomicAssignment):
    """Rows agreeing on ``key`` hold disjoint ranges ``[start, end)``, ``[start, end]`` when ``end_inclusive``."""

    model_config = ConfigDict(extra="forbid", validate_assignment=True)

    key: list[str] = Field(default_factory=list, description="The fields rows of one range agree on; empty: all rows.")
    start: Bound = Field(description="The field holding each row's range start, or an ordered list of fields "
                                     "compared lexicographically.")
    end: Bound = Field(description="The field or fields holding each row's range end, as many as the start's; an "
                                   "end whose first field is NULL is open.")
    end_inclusive: bool = Field(default=False, description="The end belongs to the range.")
    contiguous: bool = Field(default=False, description="Each row of a key starts where the previous one ends.")

    @field_validator("start", "end")
    @classmethod
    def _names_a_field(cls, bound: str | list[str], info: ValidationInfo) -> str | list[str]:
        if not bound:
            raise ValueError(f"a range key's {info.field_name} names no field")
        return bound

    @property
    def start_fields(self) -> tuple[str, ...]:
        """The start point's fields, in order."""
        return _fields(self.start)

    @property
    def end_fields(self) -> tuple[str, ...]:
        """The end point's fields, in order."""
        return _fields(self.end)

    @property
    def listed(self) -> bool:
        """A bound is written as a list."""
        return isinstance(self.start, list) or isinstance(self.end, list)

    @property
    def scalar(self) -> bool:
        """Each bound is one field."""
        return len(self.start_fields) == 1 and len(self.end_fields) == 1


def range_key_text(entry: RangeKey) -> str:
    """``entry`` as an author reads it, for messages."""
    closing = "]" if entry.end_inclusive else ")"
    return f"range key [{', '.join(entry.key)}] [{_point_text(entry.start)}, {_point_text(entry.end)}{closing}"


def _point_text(bound: str | list[str]) -> str:
    return bound if isinstance(bound, str) else f"({', '.join(bound)})"


_UNORDERED = (DataType.BOOLEAN, DataType.OPAQUE, DataType.ARRAY)


def orderable(datatype: DataType | None) -> bool:
    """Whether values of ``datatype`` have an order a range can use (unknown: assumed so)."""
    return datatype not in _UNORDERED


@lru_cache(maxsize=1024)
def _parsed(text: str) -> Any:
    try:
        return parse_expr(text)
    except ValueError:
        return None


#: What a reference reads, comparable across spellings; ``None``: unknown, never equal to anything.
Read = Hashable
ReadOf = Callable[[Any], Read | None]


def reference_of(node: Any) -> tuple[tuple[str, ...], bool] | None:
    """A parsed reference's written parts and whether a bare name is quoted; ``None`` for any other node."""
    if isinstance(node, Ref):
        return (node.name,), node.quoted
    if isinstance(node, DottedRef):
        return tuple(node.parts), False
    return None


def is_as_of_end(*, expression: Expression | None, start: Read, order: Sequence[Read], key: Sequence[Read],
                 reads: ReadOf) -> bool:
    """Whether ``expression``'s portable form is ``lead(<start>) over (partition by <key> order by <order>)``, the
    partition fields in any order; ``reads`` maps a reference of ``expression`` to what it reads."""
    text = portable_text(expression)
    window = _parsed(text) if text is not None else None
    if not isinstance(window, WindowCall) or window.frame is not None or window.excluding:
        return False
    call = window.function
    if not isinstance(call, ScalarCall) or call.name != "lead" or len(call.args) != 1 or reads(call.args[0]) != start:
        return False
    partition = [reads(p) for p in window.partition]
    if None in partition or len(partition) != len(set(partition)) or set(partition) != set(key):
        return False
    return len(window.order) == len(order) and all(
        _ascending_on(item=item, start=field, reads=reads) for item, field in zip(window.order, order))


def _ascending_on(item: OrderItem, start: Read, *, reads: ReadOf) -> bool:
    return not item.descending and reads(item.value) == start
