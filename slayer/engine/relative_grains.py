"""The context grain: relative partitions resolved against it (Axiom 5), an inner level's time axis (Axiom 11.3)."""

from __future__ import annotations

from typing import Any, Optional, Tuple, cast

from slayer.core.errors import ComputedDimensionError, PartitionKeyError, TimeAxisError, WindowFunctionError
from slayer.core.keys import (
    AggregateKey,
    FieldTypeFn,
    FillMemberKey,
    Grain,
    RelativeGrainKey,
    TimeTruncKey,
    TransformKey,
    ValueKey,
    WindowKey,
    is_ranked_over_cells,
    transform_operand_grain,
    value_type,
    walk_value_keys,
    window_kwarg_of,
)
from slayer.core.refs import key_display
from slayer.core.enums import TIME_TRANSFORMS
from slayer.core.granularity import nests_into
from slayer.core.syntax import FillKey, RelativeGrain, canonical_metric_text, walk_parsed

_FORMS = "partition_by=plus(k, …) / partition_by=except(k, …)"


def check_relative_value(value: Any) -> None:
    """Refuse a malformed relative ``partition_by=`` value: listed, nested or empty."""
    members = value if isinstance(value, tuple) else (value,)
    if isinstance(value, tuple) and any(isinstance(m, RelativeGrain) for m in members):
        raise _malformed(value, problem="a relative form is the whole partition_by= value, never one of a list")
    for rel in (m for m in members if isinstance(m, RelativeGrain)):
        if not rel.keys:
            raise _malformed(rel, problem=f"{rel.op}() names no key")
        if any(isinstance(n, RelativeGrain) for k in rel.keys for n in walk_parsed(k)):
            raise _malformed(rel, problem="a relative form cannot nest another")


def check_window_partition(partition: Tuple[Any, ...], *, row_level: bool) -> None:
    """Refuse a relative ``PARTITION BY`` inside a longer list, or on a row-level window."""
    relative = [p for p in partition if isinstance(p, RelativeGrain)]
    if not relative:
        return
    text = ", ".join(canonical_metric_text(p) for p in partition)
    if len(partition) > 1:
        raise WindowFunctionError(
            summary=f"PARTITION BY {text}: a relative partition ({relative[0].op}(…)) is the whole partition list.",
            suggestion="Write PARTITION BY plus(k, …) or PARTITION BY except(k, …) alone.",
        )
    if row_level:
        raise WindowFunctionError(
            summary=f"PARTITION BY {text}: a row-level window has no context grain, so it cannot partition "
            f"relatively ({relative[0].op}(…)).",
            suggestion="Name the partition keys absolutely.",
        )
    check_relative_value(relative[0])


def misplaced_relative_error(node: RelativeGrain) -> PartitionKeyError:
    return _malformed(node, problem="a relative form stands only as a partition_by= value")


def misplaced_fill_error(node: FillKey) -> PartitionKeyError:
    return PartitionKeyError(
        summary=f"`{canonical_metric_text(node)}` fills an inner level of a re-aggregation: it stands only as a "
        "partition_by= member of an aggregation inside another aggregation, finer than its consumer.",
        suggestion="To list every value as a query row, name a population, or use a spine time dimension.",
    )


def _malformed(node: Any, *, problem: str) -> PartitionKeyError:
    text = (f"[{', '.join(canonical_metric_text(n) for n in node)}]" if isinstance(node, tuple)
            else canonical_metric_text(node))
    return PartitionKeyError(
        summary=f"partition_by={text}: {problem}.",
        suggestion=f"Write {_FORMS} naming at least one key, or an absolute key list.",
    )


def relative_of(keys: Any) -> Optional[RelativeGrainKey]:
    """The relative grain a partition (a ``Grain`` or a window's key tuple) consists of, else ``None``."""
    if not keys:
        return None
    members = tuple(keys)
    return members[0] if len(members) == 1 and isinstance(members[0], RelativeGrainKey) else None


def resolve_relative_grains(key: ValueKey, *, context: Optional[Grain], query_grain: Grain,
                            location: str = "dimension") -> ValueKey:
    """``key`` with every relative grain resolved top-down against its context grain: the nearest enclosing
    aggregation's grain (a ``first`` / ``last`` over cells skipped, an ungrained one's the query grain); ``context``
    ``None``: a dimension position, which has none."""
    return _Resolver(query_grain=query_grain, location=location).visit(key, context=context)


class _Resolver:
    def __init__(self, *, query_grain: Grain, location: str) -> None:
        self.query_grain = query_grain
        self.location = location

    def visit(self, key: ValueKey, *, context: Optional[Grain]) -> ValueKey:
        if isinstance(key, AggregateKey):
            return self._aggregate(key, context=context)
        if isinstance(key, TransformKey):
            rel = relative_of(key.partition_keys)
            if rel is not None:
                key = key.model_copy(update={"partition_keys": self._resolved(rel, context=context)})
        elif isinstance(key, WindowKey):
            rel = relative_of(key.partition)
            if rel is not None:
                key = key.model_copy(update={"partition": _ordered(self._resolved(rel, context=context))})
        return cast(ValueKey, key.map_children(lambda c: self.visit(c, context=context)))

    def _aggregate(self, key: AggregateKey, *, context: Optional[Grain]) -> ValueKey:
        rel = relative_of(key.partition_keys)
        if rel is not None:
            key = key.model_copy(update={"partition_keys": self._resolved(rel, context=context)})
        if is_ranked_over_cells(key):
            inner = context
        else:
            inner = self.query_grain if key.partition_keys is None else key.partition_keys
        return cast(ValueKey, key.map_children(lambda c: self.visit(c, context=inner)))

    def _resolved(self, rel: RelativeGrainKey, *, context: Optional[Grain]) -> Grain:
        if context is None:
            raise ComputedDimensionError(
                summary=f"The relative partition_by={rel.op}(…) inside the computed dimension has no context "
                "grain: the query's own dimensions would include the dimension being defined. An aggregate in a "
                "dimension must declare partition_by= explicitly.",
                location=self.location,
            )
        written = [self.visit(k, context=context) for k in rel.keys]
        if rel.op == "plus":
            return context | frozenset(written)
        return Grain.of(m for m in context if not any(_removes(k, m) for k in written))


def _removes(written: ValueKey, member: ValueKey) -> bool:
    """Whether ``except(written)`` removes ``member``: itself, or each bucket of a written time field."""
    return member == written or (
        isinstance(member, TimeTruncKey) and not isinstance(written, TimeTruncKey) and member.source == written)


def _ordered(grain: Grain) -> Tuple[ValueKey, ...]:
    return tuple(sorted(grain, key=repr))


def attach_time_axes(key: ValueKey, *, context: Grain, query_grain: Grain,
                     active: Optional[TimeTruncKey]) -> ValueKey:
    """Each time-ordered transform's axis set: the finest bucket of the active time column its operand grain adds to
    its context grain, else ``active``; an unkeyed ``first`` / ``last`` over cells ranked by ``active``."""
    return _Axes(query_grain=query_grain, active=active).visit(key, context=context, nested=False)


class _Axes:
    def __init__(self, *, query_grain: Grain, active: Optional[TimeTruncKey]) -> None:
        self.query_grain = query_grain
        self.active = active

    def visit(self, key: ValueKey, *, context: Grain, nested: bool) -> ValueKey:
        if isinstance(key, AggregateKey):
            inner = context if is_ranked_over_cells(key) else (
                self.query_grain if key.partition_keys is None else key.partition_keys)
            rebuilt = cast(AggregateKey, key.map_children(lambda c: self.visit(c, context=inner, nested=True)))
            if (self.active is not None and is_ranked_over_cells(rebuilt) and not rebuilt.args
                    and window_kwarg_of(rebuilt) is None):
                return rebuilt.model_copy(update={"args": (self.active,)})
            return rebuilt
        rebuilt = cast(ValueKey, key.map_children(lambda c: self.visit(c, context=context, nested=nested)))
        if isinstance(rebuilt, TransformKey) and rebuilt.op in TIME_TRANSFORMS and rebuilt.time_key is None:
            axis = self._axis(rebuilt, context=context, nested=nested)
            if axis is not None:
                return rebuilt.model_copy(update={"time_key": axis})
        return rebuilt

    def _axis(self, key: TransformKey, *, context: Grain, nested: bool) -> Optional[ValueKey]:
        grain = transform_operand_grain(key.input, query_grain=self.query_grain, active_bucket=self.active)
        buckets = [b for b in grain if isinstance(b, TimeTruncKey)]
        if self.active is not None:
            column = self.active.source
        else:
            columns = {b.source for b in buckets}
            if len(columns) > 1:
                raise TimeAxisError(
                    summary=f"The transform {key.op!r} has no time axis: its operand is bucketed on several time "
                    "columns and the query has no time dimension.",
                    location=f"transform {key.op!r}",
                    suggestion="Add a time dimension, or set main_time_dimension to choose the axis column.",
                )
            if not columns:
                if nested:
                    raise TimeAxisError(
                        summary=f"The transform {key.op!r} requires an unambiguous time dimension: its operand "
                        "grain holds no time bucket and the query has no time dimension.",
                        location=f"transform {key.op!r}",
                        suggestion="Include a time bucket in the inner aggregate's partition_by=, e.g. "
                        "partition_by=plus(date_trunc('day', <time field>)), or add a time dimension.",
                    )
                return None
            (column,) = columns
        added = [b for b in buckets if b.source == column and b not in context]
        if not added:
            return self.active
        return max(added, key=lambda b: sum(nests_into(b.granularity, o.granularity) for o in added))


def normalized_fills(key: ValueKey, *, operands: frozenset, field_type: FieldTypeFn) -> ValueKey:
    """``key`` with each filled member of a re-aggregation operand (in ``operands``) moved to its aggregate's
    ``fills``, its member kept in the grain; a fill anywhere else, or over values of another kind, refused."""
    rebuilt = cast(ValueKey, key.map_children(
        lambda c: normalized_fills(c, operands=operands, field_type=field_type)))
    if isinstance(rebuilt, AggregateKey):
        fills = tuple(k for k in rebuilt.partition_keys or () if isinstance(k, FillMemberKey))
        if not fills:
            return rebuilt
        if key not in operands:
            raise misplaced_fill_key_error(fills[0])
        for f in fills:
            _check_comparable(f, field_type=field_type)
        grain = Grain.of(k.member if isinstance(k, FillMemberKey) else k for k in rebuilt.partition_keys or ())
        return rebuilt.model_copy(update={"partition_keys": grain, "fills": (*rebuilt.fills, *fills)})
    keys = (rebuilt.partition_keys if isinstance(rebuilt, TransformKey)
            else rebuilt.partition if isinstance(rebuilt, WindowKey) else ())
    stray = next((k for k in keys if isinstance(k, FillMemberKey)), None)
    if stray is not None:
        raise misplaced_fill_key_error(stray)
    return rebuilt


def misplaced_fill_key_error(fill: FillMemberKey) -> PartitionKeyError:
    return PartitionKeyError(
        summary=f"fill({key_display(fill.member)}, {key_display(fill.values)}) fills an inner level of a "
        "re-aggregation: it stands only as a partition_by= member of an aggregation inside another aggregation.",
        suggestion="To list every value as a query row, name a population, or use a spine time dimension.",
    )


def _check_comparable(fill: FillMemberKey, *, field_type: FieldTypeFn) -> None:
    """A fill set's values meet its member's cells by typed equality: both of one kind (a DATE meets a TIMESTAMP)."""
    member = value_type(fill.member, field_type=field_type)
    values = value_type(fill.values, field_type=field_type)
    if member is None or values is None or _kind(member) == _kind(values):
        return
    raise PartitionKeyError(
        summary=f"fill({key_display(fill.member)}, {key_display(fill.values)}): its values are {values.value}, "
        f"the member it fills is {member.value}; a fill set's values must compare with its member's.",
        suggestion="Fill from a field of the member's type.",
    )


def _kind(t: Any) -> str:
    return "temporal" if t.is_temporal else "number" if t.is_numeric else str(t.value)
