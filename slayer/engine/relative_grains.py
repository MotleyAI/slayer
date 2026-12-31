"""The context grain: relative partitions resolved against it (Axiom 5), an inner level's time axis (Axiom 11.3)."""

from __future__ import annotations

from typing import Any, Optional, Tuple, cast

from slayer.core.errors import PartKind, QueryPart, Remedy, RemedyKind, TimeAxisError
from slayer.core.keys import (
    AggregateKey,
    FieldKey,
    FieldSqlKey,
    FieldTypeFn,
    FillMemberKey,
    Grain,
    RelativeGrainKey,
    TimeTruncKey,
    TransformKey,
    ValueKey,
    WindowKey,
    Phase,
    is_attached_source,
    is_ranked_over_cells,
    transform_operand_grain,
    walk_value_keys,
    window_kwarg_of,
)
from slayer.core.enums import TIME_TRANSFORMS
from slayer.core.granularity import nests_into
from slayer.core.errors import PartitionKeyError, WindowFunctionError
from slayer.core.syntax import FillKey, RelativeGrain, canonical_metric_text, walk_parsed
from slayer.engine.elaborate_env import check_comparable_fill, misplaced_fill_key_error, relative_dimension_error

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
        summary=f"`{canonical_metric_text(node)}` stands only as a query dimension or as a partition_by= member of "
        "an aggregation inside another aggregation, finer than its consumer.",
        remedies=[Remedy(kind=RemedyKind.EVERY_VALUE)],
    )


def check_fill_key(node: FillKey, *, member: ValueKey) -> None:
    """A filled member's key is a row-level expression over some dataset's fields."""
    if member.phase is not Phase.ROW:
        problem = "it is aggregate-valued, and a fill lists a row-level expression's values"
    elif not any(isinstance(k, (FieldKey, FieldSqlKey)) for k in walk_value_keys(member)):
        problem = "it reads no dataset, so it has no values to list"
    else:
        return
    raise PartitionKeyError(
        summary=f"`{canonical_metric_text(node)}` fills `{canonical_metric_text(node.key)}`: {problem}.",
        suggestion="Fill a row-level expression over a dataset's fields, e.g. fill(orders.customer_id).",
    )


def fill_values_error(node: FillKey) -> PartitionKeyError:
    return PartitionKeyError(
        summary=f"`{canonical_metric_text(node)}`: a fill set is the values of one field, a dataset's or a query "
        f"stage's; `{canonical_metric_text(node.values)}` is no field.",
        suggestion="Fill from a field, e.g. fill(orders.customer_id, customers.id).",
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
        inner = inner_context(key, context=context, query_grain=self.query_grain)
        return cast(ValueKey, key.map_children(lambda c: self.visit(c, context=inner)))

    def _resolved(self, rel: RelativeGrainKey, *, context: Optional[Grain]) -> Grain:
        if context is None:
            raise relative_dimension_error(op=rel.op, location=self.location)
        written = [self.visit(k, context=context) for k in rel.keys]
        if rel.op == "plus":
            return context | frozenset(written)
        return Grain.of(m for m in context if not any(_removes(k, m) for k in written))


def inner_context(key: AggregateKey, *, context: Optional[Grain], query_grain: Grain) -> Optional[Grain]:
    """The context grain ``key`` gives its operands: its own grain's members (an ungrained one's the query grain); a
    ``first`` / ``last`` over cells passes its own context through."""
    if is_ranked_over_cells(key):
        return context
    if key.partition_keys is None:
        return query_grain
    return Grain.of(k.member if isinstance(k, FillMemberKey) else k for k in key.partition_keys)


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
            inner = inner_context(key, context=context, query_grain=self.query_grain)
            assert inner is not None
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
            time_field = self.active.source
        else:
            time_fields = {b.source for b in buckets}
            if len(time_fields) > 1:
                raise TimeAxisError(
                    summary=f"The transform {key.op!r} has no time axis: its operand is bucketed on several time "
                    "columns and the query has no time dimension.",
                    part=QueryPart(kind=PartKind.TRANSFORM, name=key.op),
                    suggestion="Add a time dimension, or set main_time_dimension to choose the axis column.",
                )
            if not time_fields:
                if nested:
                    raise TimeAxisError(
                        summary=f"The transform {key.op!r} requires an unambiguous time dimension: its operand "
                        "grain holds no time bucket and the query has no time dimension.",
                        part=QueryPart(kind=PartKind.TRANSFORM, name=key.op),
                        suggestion="Include a time bucket in the inner aggregate's partition_by=, e.g. "
                        "partition_by=plus(date_trunc('day', <time field>)), or add a time dimension.",
                    )
                return None
            (time_field,) = time_fields
        added = [b for b in buckets if b.source == time_field and b not in context]
        if not added:
            return self.active
        finest = [b for b in added if all(nests_into(b.granularity, o.granularity) for o in added)]
        if len(finest) != 1:
            raise TimeAxisError(
                summary=f"The transform {key.op!r} has no time axis: its operand adds the buckets "
                f"{', '.join(sorted(str(b.granularity) for b in added))}, none finer than all the others.",
                part=QueryPart(kind=PartKind.TRANSFORM, name=key.op),
                suggestion="Keep one of these buckets in the inner aggregate's partition_by=, or buckets that nest.",
            )
        return finest[0]


def normalized_fills(key: ValueKey, *, query_grain: Grain, field_type: FieldTypeFn,
                     consumer: Optional[Grain] = None) -> ValueKey:
    """``key`` with each filled member of a re-aggregation operand finer than its consumer's grain (``consumer``)
    moved to its aggregate's ``fills``, its member kept in the grain; a fill anywhere else, or over values of
    another kind, refused."""
    inner = _operand_consumer(key, consumer=consumer, query_grain=query_grain)
    rebuilt = cast(ValueKey, key.map_children(
        lambda c: normalized_fills(c, query_grain=query_grain, field_type=field_type, consumer=inner)))
    if isinstance(rebuilt, AggregateKey):
        return _with_fills(rebuilt, consumer=consumer, field_type=field_type)
    _refuse_stray_fill(rebuilt)
    return rebuilt


def _operand_consumer(key: ValueKey, *, consumer: Optional[Grain], query_grain: Grain) -> Optional[Grain]:
    """The grain consuming ``key``'s children: an attached aggregate's inner context, none below another."""
    if not isinstance(key, AggregateKey):
        return consumer
    if not is_attached_source(key.source):
        return None
    return inner_context(key, context=consumer, query_grain=query_grain)


def _with_fills(key: AggregateKey, *, consumer: Optional[Grain], field_type: FieldTypeFn) -> AggregateKey:
    """``key`` with its filled partition members moved to ``fills``."""
    fills = tuple(k for k in key.partition_keys or () if isinstance(k, FillMemberKey))
    if not fills:
        return key
    for f in fills:
        if consumer is None or not _finer_than(f.member, consumer):
            raise misplaced_fill_key_error(f)
        check_comparable_fill(f, field_type=field_type)
    grain = Grain.of(k.member if isinstance(k, FillMemberKey) else k for k in key.partition_keys or ())
    return key.model_copy(update={"partition_keys": grain, "fills": (*key.fills, *fills)})


def _refuse_stray_fill(key: ValueKey) -> None:
    keys: Tuple[ValueKey, ...] = ()
    if isinstance(key, TransformKey):
        keys = tuple(key.partition_keys)
    elif isinstance(key, WindowKey):
        keys = key.partition
    stray = next((k for k in keys if isinstance(k, FillMemberKey)), None)
    if stray is not None:
        raise misplaced_fill_key_error(stray)


def _finer_than(member: ValueKey, consumer: Grain) -> bool:
    """``member`` is no key of ``consumer``, nor a bucket of a column ``consumer`` buckets as finely or finer."""
    if member in consumer:
        return False
    return not (isinstance(member, TimeTruncKey) and any(
        isinstance(k, TimeTruncKey) and k.source == member.source and nests_into(k.granularity, member.granularity)
        for k in consumer))

