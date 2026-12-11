"""A query's row-level windows (queries/window-functions): each names a dataset, spelled as its database computes it."""

from __future__ import annotations

from typing import Dict

from slayer.core.keys import ValueKey, is_query_window, walk_value_keys
from slayer.engine.elaborate_env import check_row_window
from slayer.ir.bound import BoundExpr, BoundFilter, DeclaredMetric, OrderSpec
from slayer.ir.prebound import PreboundQuery
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.sql.dialects import dialect_for_ds_type, get_dialect

__all__ = ["database_windows"]


def database_windows(prebound: PreboundQuery, *, bundle: ResolvedSourceBundle) -> PreboundQuery:
    """``prebound`` with each query window checked to name a dataset and rewritten as its database computes it."""
    roots = [*(dm.bound.value_key for dm in prebound.declared_metrics), *(bf.value_key for bf in prebound.bound_filters),
             *(sp.bound.value_key for sp in prebound.order_specs)]
    if not any(is_query_window(k) for r in roots for k in walk_value_keys(r)):
        return prebound
    dialect = dialect_for_ds_type(bundle.datasource_type) if bundle.datasource_type else get_dialect(bundle.dialect)
    memo: Dict[ValueKey, ValueKey] = {}

    def rewrite(key: ValueKey) -> ValueKey:
        if key not in memo:
            mapped = key.map_children(rewrite)
            if is_query_window(mapped):
                check_row_window(mapped)
                rewritten = dialect.rewrite_window_key(mapped)
                mapped = mapped if rewritten is mapped else rewrite(rewritten)
            memo[key] = mapped
        return memo[key]

    def bound(b: BoundExpr) -> BoundExpr:
        key = rewrite(b.value_key)
        return b if key is b.value_key else b.model_copy(update={"value_key": key})

    return prebound.model_copy(update={
        "declared_metrics": [_declared(dm, bound=bound) for dm in prebound.declared_metrics],
        "bound_filters": [_filter(bf, rewrite=rewrite) for bf in prebound.bound_filters],
        "order_specs": [_order(sp, bound=bound) for sp in prebound.order_specs],
        "ranking_candidates": tuple(rewrite(k) for k in prebound.ranking_candidates),
    })


def _declared(dm: DeclaredMetric, *, bound) -> DeclaredMetric:
    new = bound(dm.bound)
    return dm if new is dm.bound else dm.model_copy(update={"bound": new})


def _order(sp: OrderSpec, *, bound) -> OrderSpec:
    new = bound(sp.bound)
    return sp if new is sp.bound else sp.model_copy(update={"bound": new})


def _filter(bf: BoundFilter, *, rewrite) -> BoundFilter:
    key = rewrite(bf.value_key)
    if key is bf.value_key:
        return bf
    return bf.model_copy(update={"value_key": key, "referenced_keys": tuple(walk_value_keys(key))})
