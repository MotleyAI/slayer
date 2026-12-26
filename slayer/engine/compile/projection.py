"""ValueRegistry, TransformLowerer, and ProjectionPlanner for query planning."""

from __future__ import annotations

from enum import Enum
from typing import AbstractSet, Dict, FrozenSet, Iterator, List, Optional, Sequence, Tuple

from pydantic import BaseModel, ConfigDict, Field

from slayer.core.enums import DataType
from slayer.core.format import NumberFormat
from slayer.engine.key_metadata import SlotTyping
from slayer.engine.elaborate_env import check_duplicate_metric_name
from slayer.core.keys import (
    display_token,
    AggregateKey,
    ArithmeticKey,
    ArrayLiteralKey,
    AttachedKey,
    EdgeRole,
    FieldKey,
    FieldSqlKey,
    InKey,
    KIND_POLICY,
    LiteralKey,
    Phase,
    REGROUP_LEAF_PREFIX,
    child_edges,
    is_slot_composite,
    map_child_edges,
    CastKey,
    ListSetKey,
    ScalarCallKey,
    StarKey,
    TimeTruncKey,
    TransformKey,
    VALUE_KEY_TYPES,
    ValueKey,
    WindowKey,
)
from slayer.sql.naming import canonical_aggregate_alias
from slayer.ir.planned import ProjectionColumn, SlotId, ValueSlot
from slayer.ir.bound import BoundExpr, BoundFilter, DeclaredMetric, OrderSpec

__all__ = [
    "DeclaredMetric",
    "OrderSpec",
    "ProjectionPlan",
    "ProjectionPlanner",
    "ReadPosition",
    "ValueRegistry",
    "filter_referenced_slot_ids",
    "phase_at",
]


class ReadPosition(Enum):
    """Where a value is read: at each row, or after aggregation."""

    PER_ROW = "per_row"
    AFTER_AGGREGATION = "after_aggregation"

    def through(self, role: EdgeRole) -> "ReadPosition":
        """The position a child reached through an edge of ``role`` is read at."""
        return ReadPosition.PER_ROW if role.row_phase else self


#: An attached value read after aggregation, as the aggregate it answers.
_AGGREGATE_READ = AggregateKey(source=StarKey(), agg="count")


def phase_at(key: ValueKey, *, position: ReadPosition, dims: AbstractSet[ValueKey]) -> Phase:
    """``key``'s phase read at ``position``; a bare attached value is ROW, the placeholder every phase shares."""
    if isinstance(key, AttachedKey):
        return Phase.ROW
    return _as_read(key, position=position, dims=dims).phase


def _as_read(key: ValueKey, *, position: ReadPosition, dims: AbstractSet[ValueKey]) -> ValueKey:
    """``key`` with each attached value read after aggregation as an aggregate; a dimension reads its own column."""
    if position is ReadPosition.PER_ROW or key in dims:
        return key
    if isinstance(key, AttachedKey):
        return _AGGREGATE_READ
    return map_child_edges(key, lambda c, role: _as_read(c, position=position.through(role), dims=dims))


# ValueRegistry


def _raised_flags(slot: ValueSlot, *, is_dimension: bool, preserve_native_type: bool) -> Dict[str, bool]:
    """The flags a re-intern raises on ``slot`` (a flag is never lowered)."""
    flags = (("is_dimension", is_dimension), ("preserve_native_type", preserve_native_type))
    return {name: True for name, on in flags if on and not getattr(slot, name)}


def _fill_missing_metadata(
    *,
    slot: ValueSlot,
    updates: Dict,
    type: Optional[DataType] = None,
    format: Optional[NumberFormat] = None,
) -> None:
    for field_name, new_value in (
        ("type", type),
        ("format", format),
    ):
        if getattr(slot, field_name) is None and new_value is not None:
            updates[field_name] = new_value


class ValueRegistry:
    """Interns ``ValueKey``s by structural identity into ``ValueSlot``s."""

    def __init__(self, *, typing: SlotTyping, dims: FrozenSet[ValueKey] = frozenset()) -> None:
        self._typing = typing
        self._dims = dims
        self._slots: Dict[SlotId, ValueSlot] = {}
        self._by_key: Dict[ValueKey, SlotId] = {}
        self._declared_names: Dict[str, SlotId] = {}
        self._counter = 0
        # Every alias name already taken (public names + each slot's declared_name);
        # hidden slots are uniquified against it so no alias maps to two expressions.
        self._taken_names: set = set()

    def _next_id(self) -> SlotId:
        self._counter += 1
        return f"s{self._counter}"

    def reserve_public_names(self, names) -> None:
        """Claim user-declared names before any hidden slot is interned (order-independent uniquification)."""
        for name in names:
            if name:
                self._taken_names.add(name)

    @property
    def taken_names(self) -> AbstractSet[str]:
        """Every alias name the registry holds."""
        return self._taken_names

    def _unique_hidden_name(self, declared_name: str) -> str:
        """``declared_name`` suffixed ``_2``/``_3``/… if taken — structural hidden names collide by construction (``cumsum(a)+cumsum(b)`` both ``_cumsum_inner``)."""
        if declared_name not in self._taken_names:
            return declared_name
        n = 2
        while f"{declared_name}_{n}" in self._taken_names:
            n += 1
        return f"{declared_name}_{n}"

    def intern(
        self,  # NOSONAR(S107) — keyword-only slot metadata, not positional sprawl
        *,
        key: ValueKey,
        declared_name: str,
        position: ReadPosition,
        public_name: Optional[str] = None,
        hidden: bool = False,
        type: Optional[DataType] = None,
        element_type: Optional[DataType] = None,
        type_is_explicit: bool = False,
        preserve_native_type: bool = False,
        expression: Optional["BoundExpr"] = None,
        format: Optional[NumberFormat] = None,
        is_dimension: bool = False,
    ) -> SlotId:
        existing_sid = self._by_key.get(key)
        if existing_sid is not None:
            return self._merge_into_existing(
                existing_sid=existing_sid,
                public_name=public_name,
                declared_name=declared_name,
                hidden=hidden,
                type=type,
                element_type=element_type,
                type_is_explicit=type_is_explicit,
                preserve_native_type=preserve_native_type,
                format=format,
                is_dimension=is_dimension,
            )

        # Fresh slot. Check declared_name collision against a different key.
        if public_name is not None:
            owner = self._declared_names.get(public_name)
            if owner is not None:
                check_duplicate_metric_name(
                    name=public_name,
                    occurrences=[
                        self._slots[owner].declared_name,
                        declared_name,
                    ],
                )

        sid = self._next_id()
        # Uniquify hidden names only; a public name is the user's contract and a
        # duplicate already raised above.
        if hidden:
            declared_name = self._unique_hidden_name(declared_name)
        self._taken_names.add(declared_name)
        if public_name is not None:
            self._taken_names.add(public_name)
        public_aliases = [public_name] if public_name is not None else []
        slot_type = type if type is not None else self._typing.type_of(key)
        if element_type is None:
            element_type = self._typing.element_type_of(key, slot_type)
        if not type_is_explicit:
            preserve_native_type = preserve_native_type or self._typing.preserves_native_type(key, slot_type)
        slot = ValueSlot(
            id=sid,
            key=key,
            declared_name=declared_name,
            public_name=public_name,
            public_aliases=public_aliases,
            hidden=hidden,
            phase=phase_at(key, position=position, dims=self._dims),
            type=slot_type,
            element_type=element_type,
            type_is_explicit=type_is_explicit,
            preserve_native_type=preserve_native_type,
            is_dimension=is_dimension,
            expression=expression if expression is not None else BoundExpr(value_key=key),
            format=format,
        )
        self._slots[sid] = slot
        self._by_key[key] = sid
        if public_name is not None:
            self._declared_names[public_name] = sid
        return sid

    def _merge_into_existing(
        self,
        *,
        existing_sid: SlotId,
        public_name: Optional[str],
        declared_name: str,
        hidden: bool,
        type: Optional[DataType] = None,
        element_type: Optional[DataType] = None,
        type_is_explicit: bool = False,
        preserve_native_type: bool = False,
        format: Optional[NumberFormat] = None,
        is_dimension: bool = False,
    ) -> SlotId:
        slot = self._slots[existing_sid]
        updates: Dict = {}
        if public_name is not None and public_name not in slot.public_aliases:
            updates = self._publish(existing_sid=existing_sid, public_name=public_name, declared_name=declared_name)
        elif not hidden and slot.hidden and public_name is None:
            # Re-intern as non-hidden — promote to public.
            updates["hidden"] = False
        # On hidden→public promotion, carry value metadata from the public
        # re-intern, filling missing fields only.
        _fill_missing_metadata(slot=slot, updates=updates, type=type, format=format)
        if element_type is not None and slot.element_type is None:
            updates["element_type"] = element_type
        if type_is_explicit and type is not None and (slot.type == type or not slot.type_is_explicit):
            updates["type"] = type
            updates["type_is_explicit"] = True
            updates["element_type"] = (element_type or slot.element_type) if type is DataType.ARRAY else None
        updates.update(_raised_flags(slot, is_dimension=is_dimension, preserve_native_type=preserve_native_type))
        if updates:
            new_slot = slot.model_copy(update=updates)
            self._slots[existing_sid] = new_slot
        return existing_sid

    def _publish(self, *, existing_sid: SlotId, public_name: str, declared_name: str) -> Dict:
        """The updates adding ``public_name`` to a slot (a hidden slot turns public under it)."""
        slot = self._slots[existing_sid]
        owner = self._declared_names.get(public_name)
        if owner is not None and owner != existing_sid:
            check_duplicate_metric_name(
                name=public_name,
                occurrences=[
                    self._slots[owner].declared_name,
                    declared_name,
                ],
            )
        updates: Dict = {"public_aliases": list(slot.public_aliases) + [public_name]}
        if slot.hidden:
            updates["hidden"] = False
            updates["public_name"] = public_name
        self._declared_names[public_name] = existing_sid
        return updates

    def mark_explicit(self, slot_id: SlotId, alias: str) -> None:
        """Record ``alias`` as user-chosen (never respelled downstream)."""
        slot = self._slots[slot_id]
        if alias not in slot.explicit_aliases:
            self._slots[slot_id] = slot.model_copy(
                update={"explicit_aliases": [*slot.explicit_aliases, alias]},
            )

    def get(self, slot_id: SlotId) -> ValueSlot:
        return self._slots[slot_id]

    def find_by_key(self, key: ValueKey) -> Optional[SlotId]:
        return self._by_key.get(key)

    @property
    def slots(self) -> List[ValueSlot]:
        return list(self._slots.values())


# ProjectionPlanner


class ProjectionPlan(BaseModel):
    """ProjectionPlanner output: registry + projection order + filters / order."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    registry: "ValueRegistry"
    public_projection: List[SlotId] = Field(default_factory=list)
    #: The hidden slots of the grain members no column shows, in their order.
    unshown_grain: List[SlotId] = Field(default_factory=list)
    columns: List[ProjectionColumn] = Field(default_factory=list)
    filters: List[BoundFilter] = Field(default_factory=list)
    order: List["OrderSpec"] = Field(default_factory=list)


_SLOTTABLE_KIND = tuple(k for k in VALUE_KEY_TYPES if KIND_POLICY[k].slottable)


def _iter_slot_deps(key: ValueKey) -> Iterator[ValueKey]:
    """Yield only ``ValueKey``s needing a materialised slot (:func:`_slot_reads`)."""
    return (dep for dep, _ in _slot_reads(key, position=ReadPosition.AFTER_AGGREGATION))


def _slot_reads(key: ValueKey, *, position: ReadPosition) -> Iterator[Tuple[ValueKey, ReadPosition]]:
    """Each ``ValueKey`` needing a materialised slot, with the position it is read at. Deliberately
    asymmetric kind-dispatch (any unclassified kind raises): stops at
    ``AggregateKey``, and yields ``TimeTruncKey`` without its inner field (a
    time dimension must not auto-add the raw field)."""
    if isinstance(key, AggregateKey):
        yield key, position
        return
    if isinstance(key, (TransformKey, WindowKey)):
        # input / partition_keys / time_key (a window's operands and keys) get their own slots so the generator
        # renders PARTITION BY / ORDER BY against named projections.
        yield key, position
        for child, role in child_edges(key):
            yield from _slot_reads(child, position=position.through(role))
        if isinstance(key, TransformKey):
            # A partition key is read by name in PARTITION BY, a composite one too.
            yield from ((pk, ReadPosition.PER_ROW) for pk in key.partition_keys if is_slot_composite(pk))
        return
    if is_slot_composite(key):
        # Inlined composites: surface their slot-worthy children.
        for child, role in child_edges(key):
            yield from _slot_reads(child, position=position.through(role))
        return
    if isinstance(key, (FieldKey, FieldSqlKey, TimeTruncKey, AttachedKey)):
        yield key, position
        return
    if isinstance(key, (StarKey, LiteralKey, ArrayLiteralKey)):
        return  # never slottable on their own
    raise TypeError(
        f"_slot_reads has no case for {type(key).__name__!r}: classify the "
        f"kind explicitly (slot-worthy, inlined composite, or never slottable)."
    )


class ProjectionPlanner:
    """Allocate slots for declared metrics + hidden slots for order/filter-only refs."""

    @staticmethod
    def intern_hidden(registry: "ValueRegistry", key: ValueKey, *, position: ReadPosition) -> SlotId:
        """``key``'s slot, interned hidden unless it already has one (the shared hidden-slot rule)."""
        found = registry.find_by_key(key)
        if found is not None:
            return found
        return registry.intern(
            key=key,
            declared_name=_canonical_name(key),
            hidden=True,
            position=position,
        )

    def plan(  # NOSONAR(S3776) — one sequential allocation pass (reserve names → intern metrics → filter/order deps) sharing the same registry + hidden-slot rule; splitting the loops scatters that shared mutation invariant.
        self,
        *,
        metrics: List[DeclaredMetric],
        filters: List[BoundFilter],
        order: List[OrderSpec],
        typing: SlotTyping,
        filter_positions: Sequence[ReadPosition],
        unshown: Sequence[ValueKey] = (),
    ) -> ProjectionPlan:
        """``filter_positions``: each filter's read position, aligned with ``filters``; ``unshown``: the grain
        members no column shows."""
        registry = ValueRegistry(typing=typing, dims=frozenset(
            [*(m.bound.value_key for m in metrics if m.is_dimension), *unshown]))
        # Claim every declared name before interning so hidden-name uniquification
        # is order-independent.
        registry.reserve_public_names(
            name
            for m in metrics
            for name in (m.declared_name, m.public_name)
        )
        # Interned first, under the one allocation a row supply also reads.
        unshown_grain = [
            registry.intern(key=k, declared_name=name, hidden=True, position=ReadPosition.PER_ROW, is_dimension=True)
            for k, name in unshown_grain_names(unshown, metrics=metrics).items()
        ]
        public_projection: List[SlotId] = []
        for m in metrics:
            position = ReadPosition.PER_ROW if m.is_dimension else ReadPosition.AFTER_AGGREGATION
            sid = registry.intern(
                key=m.bound.value_key,
                declared_name=m.declared_name,
                public_name=m.public_name,
                position=position,
                type=m.datatype,
                element_type=m.element_type,
                type_is_explicit=m.type_is_explicit,
                preserve_native_type=m.preserve_native_type,
                format=m.format,
                is_dimension=m.is_dimension,
            )
            if m.name_is_explicit and m.public_name is not None:
                registry.mark_explicit(sid, m.public_name)
            public_projection.append(sid)
            # Materialise the metric's aux deps (inner aggregate, partition/time
            # fields) as hidden slots — rendered but not publicly projected.
            for dep, at in _slot_reads(m.bound.value_key, position=position):
                if dep != m.bound.value_key:
                    self.intern_hidden(registry, dep, position=at)
        # Filter and order: intern each slot-worthy dep as a hidden slot.
        for f, position in zip(filters, filter_positions, strict=True):
            for dep, at in _slot_reads(f.value_key, position=position):
                self.intern_hidden(registry, dep, position=at)

        after = ReadPosition.AFTER_AGGREGATION
        for o in order:
            for dep, at in _slot_reads(o.bound.value_key, position=after):
                self.intern_hidden(registry, dep, position=at)
            # _slot_reads yields a composite's operands but not the composite
            # itself, so an ORDER BY on a composite had no slot and was silently
            # dropped. Intern the top-level key here (order only — a filter's
            # top-level composite renders inline into WHERE/HAVING).
            if is_slot_composite(o.bound.value_key):
                self.intern_hidden(registry, o.bound.value_key, position=after)

        occurrences: Dict[SlotId, int] = {}
        columns: List[ProjectionColumn] = []
        for m, sid in zip(metrics, public_projection):
            n = occurrences.get(sid, 0)
            occurrences[sid] = n + 1
            columns.append(ProjectionColumn(
                slot_id=sid, alias=registry.get(sid).alias_at(n), label=m.label, description=m.description,
            ))
        return ProjectionPlan(
            registry=registry,
            public_projection=public_projection,
            unshown_grain=unshown_grain,
            columns=columns,
            filters=filters,
            order=order,
        )


def unshown_grain_names(unshown: Sequence[ValueKey], *, metrics: Sequence[DeclaredMetric]) -> Dict[ValueKey, str]:
    """Each grain member no column shows, its hidden slot's name: its canonical name, suffixed off every entry's
    name and each earlier member's."""
    taken = {n for m in metrics for n in (m.declared_name, m.public_name) if n}
    names: Dict[ValueKey, str] = {}
    for k in dict.fromkeys(unshown):
        base = name = _canonical_name(k)
        n = 2
        while name in taken:
            name, n = f"{base}_{n}", n + 1
        taken.add(name)
        names[k] = name
    return names


def _canonical_name(key: ValueKey) -> str:  # NOSONAR(S3776) — sequential isinstance dispatch over the closed ValueKey union; each branch is the per-type canonical-name contract. Extracting per-type helpers would scatter the contract.
    """Best-effort canonical name for a hidden slot (``sum(revenue)`` → ``revenue_sum``, ``customers.regions.name`` → ``customers__regions__name``)."""
    if isinstance(key, FieldKey):
        return "__".join((*map(display_token, key.path), key.leaf))
    if isinstance(key, AttachedKey):
        return f"{REGROUP_LEAF_PREFIX}{key.attach}"
    if isinstance(key, FieldSqlKey):
        prefix = "__".join(map(display_token, key.path)) + "__" if key.path else ""
        return f"{prefix}{key.field_name}"
    if isinstance(key, TimeTruncKey):
        # Granularity lives in the SQL DATE_TRUNC, not the alias.
        return _canonical_name(key.source)
    if isinstance(key, AggregateKey):
        # Include args/kwargs so parametric aggregates over one field
        # (``percentile(revenue, p=0.5)`` vs ``p=0.95``) get distinct names.
        alias = canonical_aggregate_alias(key, profile="declared_name")
        # declared_name profile always yields a name.
        assert alias is not None
        return alias
    if isinstance(key, TransformKey):
        return f"_{key.op}_inner"
    if isinstance(key, WindowKey):
        return f"_{key.function}_window"
    if isinstance(key, ArithmeticKey):
        return f"_arith_{key.op}"
    if isinstance(key, ScalarCallKey):
        return f"_scalar_{key.name}"
    if isinstance(key, CastKey):
        return f"_cast_{_canonical_name(key.source)}"
    if isinstance(key, ListSetKey):
        return _canonical_name(key.source)
    if isinstance(key, LiteralKey):
        return f"_lit_{key.value}"
    if isinstance(key, StarKey):
        return "_star"
    if isinstance(key, InKey):
        return f"_in_{_canonical_name(key.field)}"
    return "_hidden"


ProjectionPlan.model_rebuild()


# Filter → slot id mapping for cross-dataset planner routing


def filter_referenced_slot_ids(
    bound_filter: "BoundFilter",
    registry: "ValueRegistry",
) -> "set":
    """``set[SlotId]`` that ``bound_filter``'s predicate references through interned slots (slot-worthy keys only; misses are skipped)."""
    result: set = set()
    for dep in _iter_slot_deps(bound_filter.value_key):
        sid = registry.find_by_key(dep)
        if sid is not None:
            result.add(sid)
    return result
