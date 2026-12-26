"""Readers for one statement's planned producers and emitted relations."""

from __future__ import annotations

from collections.abc import Hashable, Iterator
from typing import Any, List, Optional

from slayer.core.keys import AggregateKey, FieldKey, window_kwarg_of, Phase
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.ir.planned import PlannedQuery, RegroupAttachPlan, regroup_producer_identity, slots_in_phase
from tests import _one_relation_law as law


async def plan_and_render(engine: SlayerQueryEngine, payload: Any) -> Any:
    """The engine's planned stages and built statement for ``payload``."""
    main, named, ds, chain = await engine._normalize_input(payload, runtime_kwarg={}, prefer_data_source=None)
    return await engine._plan_and_render(
        query=main, named_queries=named, runtime_kwarg={}, prefer_data_source=ds, splice_chain=chain,
    )


def attaches(planned_list: List[PlannedQuery]) -> Iterator[RegroupAttachPlan]:
    """Every producer attach of every stage, nested producers included."""
    stack = [a for p in planned_list for a in p.regroup_attach_plans]
    while stack:
        attach = stack.pop()
        yield attach
        stack.extend(attach.producer_plan.regroup_attach_plans)


def producer_keys(attach: RegroupAttachPlan) -> List[AggregateKey]:
    return [s.key for s in slots_in_phase(attach.producer_plan.slots, phase=Phase.AGGREGATE) if isinstance(s.key, AggregateKey)]


def _computes(key: AggregateKey, *, agg: str, leaf: str, window: Optional[str]) -> bool:
    return (key.agg == agg and isinstance(key.source, FieldKey) and key.source.leaf == leaf
            and window_kwarg_of(key) == window)


def producer_identities(planned_list: List[PlannedQuery], *, agg: str, leaf: str,
                        window: Optional[str] = None) -> set[Hashable]:
    """The distinct identities of the producers computing ``agg`` over a field named ``leaf``."""
    return {
        regroup_producer_identity(a) for a in attaches(planned_list)
        if any(_computes(k, agg=agg, leaf=leaf, window=window) for k in producer_keys(a))
    }


def twins(statement: Any) -> list[tuple[str, str]]:
    """``(twin, first)`` CTE pairs with equal definitions in ``statement``."""
    return law.twin_relations(statement)


__all__ = ["attaches", "plan_and_render", "producer_identities", "producer_keys", "twins"]
