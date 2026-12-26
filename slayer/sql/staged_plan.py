"""Stage partitioning of a ``PlannedQuery``.

The SQL generator reads a value's placement from the planner-assigned
``ValueSlot.stage`` / ``needs_field`` rather than re-deriving it from key shape.
These pure helpers turn those facts into the slot-id sets each render phase
consumes — the host ``_base`` column set, the combined-SELECT expressions, the
post step — so both render paths share one derivation instead of the several
that used to disagree.
"""

from __future__ import annotations

from typing import AbstractSet, List, Set

from slayer.core.keys import Phase, is_slot_composite
from slayer.ir.planned import PlannedQuery, StageKind, ValueSlot, slots_in_phase

__all__ = [
    "base_render_order",
    "combined_composite_slot_ids",
    "sole_aggregate_slot",
]


def sole_aggregate_slot(planned_query: PlannedQuery) -> ValueSlot:
    """The one AGGREGATE-phase slot of a kernel producer's plan; refuses any other count."""
    aggregates = slots_in_phase(planned_query.slots, phase=Phase.AGGREGATE)
    if len(aggregates) != 1:
        raise RuntimeError(
            f"a kernel producer plan on {planned_query.source_relation!r} carries {len(aggregates)} "
            f"aggregate-phase slot(s); it must carry exactly one",
        )
    return aggregates[0]


def base_render_order(
    planned_query: PlannedQuery,
    *,
    isolated_slot_ids: AbstractSet[str] = frozenset(),
) -> List[str]:
    """Slot ids the host ``_base`` CTE projects: every value staged at BASE that a
    later stage needs as a column, projected slots first (in projection order),
    then hidden aux (in plan order). A value also joined at the combined SELECT
    (``isolated_slot_ids`` — a dual-role placeholder) is read from that producer
    CTE, not ``_base``, so it is excluded."""
    base_ids = {
        s.id
        for s in planned_query.slots
        if s.stage is not None
        and s.stage.kind is StageKind.BASE
        and s.needs_field
        and s.id not in isolated_slot_ids
    }
    order: List[str] = []
    # Projected base slots first, keeping projection multiplicity — a C13 slot with
    # two public names appears once per name so _base emits both aliases.
    for sid in planned_query.projection:
        if sid in base_ids:
            order.append(sid)
    # Then hidden aux base slots, once each, in plan order.
    proj_set = set(planned_query.projection)
    seen: Set[str] = set(order)
    for slot in planned_query.slots:
        if slot.id in base_ids and slot.id not in proj_set and slot.id not in seen:
            order.append(slot.id)
            seen.add(slot.id)
    return order


def combined_composite_slot_ids(planned_query: PlannedQuery) -> Set[str]:
    """Composite (``is_slot_composite``) metric or order slots the planner
    staged at COMBINED — they render at the combined SELECT reading producer
    columns. A DERIVED composite (one reading a transform) renders in the
    transform chain instead and is not returned here; a computed dimension
    groups in ``_base``."""
    return {
        s.id
        for s in planned_query.slots
        if is_slot_composite(s.key)
        and not s.is_dimension
        and s.stage is not None
        and s.stage.kind is StageKind.COMBINED
    }
