"""Compilers of well-typed queries: planning became compilation.

``compile_query`` is the public seam over an elaborated stage; it cannot bind or
type — those are ``elaborate_query``'s, and a shape error surviving into
compilation is a bug. Synthesized producers compile through ``compile_synthesized``.
"""

from __future__ import annotations

from typing import Dict, Hashable, Optional

from slayer.core.keys import TimePointCmpKey, walk_value_keys
from slayer.engine.compile.regroup import AttachTable
from slayer.engine.compile.stages import compile_stage
from slayer.engine.elaborate_env import check_dims_attributable
from slayer.ir.elaborated import ElaboratedStage
from slayer.ir.planned import PlannedQuery, _iter_plans_with_producers
from slayer.ir.prebound import PreboundQuery


def _has_unresolved_time_point(prebound: PreboundQuery) -> bool:
    roots = [
        *(dm.bound.value_key for dm in prebound.declared_metrics),
        *(bf.value_key for bf in prebound.bound_filters),
        *(spec.bound.value_key for spec in prebound.order_specs),
    ]
    return any(isinstance(k, TimePointCmpKey) for root in roots for k in walk_value_keys(root))


def compile_query(
    *,
    elaborated: ElaboratedStage,
    producer_registry: Optional[Dict[Hashable, PlannedQuery]] = None,
    attaches: Optional[AttachTable] = None,
) -> PlannedQuery:
    """Compile an elaborated stage to a ``PlannedQuery``, its attached values in its statement's ``attaches``."""
    if not isinstance(elaborated, ElaboratedStage):
        raise ValueError(
            "compile_query needs an environment produced by elaborate_query "
            "(its compile inputs are unset).",
        )
    if _has_unresolved_time_point(elaborated.prebound):
        raise RuntimeError("An unresolved time-point comparison reached compilation.")
    planned = compile_stage(elaborated, producer_registry=producer_registry, attaches=attaches)
    # Error mode refuses last, so every refusal that holds in all modes is raised first.
    for plan in _iter_plans_with_producers([planned]):
        for attach in plan.regroup_attach_plans:
            check_dims_attributable(
                alias=attach.broadcast_metric, policy=plan.mode_policy, unattributable=attach.broadcast_dimensions,
            )
    return planned
