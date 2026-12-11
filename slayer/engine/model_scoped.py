"""Model-scoped metrics expanded in place: a bare query name that is no alias reads its metric's expression."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from typing import Any, Dict, List, Optional

from slayer.core.query import OrderItem, QueryMetric, SlayerQuery
from slayer.core.semantic_model import ModelScopedMetric
from slayer.engine.extensions import declared_names
from slayer.engine.model_scope_tree import ModelScope
from slayer.storage.base import StorageBackend

__all__ = ["ModelScope", "expand_model_scoped", "model_scope"]


async def model_scope(storage: StorageBackend, queries: Sequence[SlayerQuery], *,
                      data_source: Optional[str]) -> ModelScope:
    """The model-scoped metrics of ``data_source``, else of the datasources the queries' populations live in, else of
    every datasource the caller sees."""
    if data_source is not None:
        chosen = [data_source]
    else:
        identities = await storage._list_all_dataset_identities()
        populations = {p for q in queries if (p := q.population_name)}
        chosen = sorted({ds for ds, n in identities if _names(populations, n)}) or sorted({ds for ds, _ in identities})
    metrics: List[ModelScopedMetric] = []
    for ds in chosen:
        metrics.extend(await storage.list_model_scoped_metrics(ds))
    return ModelScope(metrics)


def _names(populations: Iterable[str], name: str) -> bool:
    folded = name.casefold()
    return any(p == name or p.casefold() == folded for p in populations)


def expand_model_scoped(query: SlayerQuery, *, scope: ModelScope) -> SlayerQuery:
    """``query`` with its model-scoped names expanded in metrics, filters and order keys; a bare metric entry keys by
    the metric's declared name."""
    if not scope.names:
        return query
    aliases = declared_names(query)
    metrics = [_metric_entry(m, scope=scope, aliases=aliases) for m in query.metrics or []]
    aliases = declared_names(query.model_copy(update={"metrics": metrics or None}))
    update: Dict[str, Any] = {}
    if metrics != list(query.metrics or []):
        update["metrics"] = metrics
    conditions = query.filter_conditions
    filters = [scope.text(c, aliases=aliases) for c in conditions]
    if filters != conditions:
        update["filter"] = filters
    order = [_order_item(o, scope=scope, aliases=aliases) for o in query.order or []]
    if any(a is not b for a, b in zip(order, query.order or [])):
        update["order"] = order
    return query.model_copy(update=update) if update else query


def _metric_entry(m: QueryMetric, *, scope: ModelScope, aliases: Sequence[str]) -> QueryMetric:
    """``m`` expanded; a bare model-scoped metric keys by its declared name."""
    own = [a for a in aliases if a != m.alias] if m.alias else aliases
    named = None if m.alias else scope.bare(m.metric, aliases=own)
    expanded = scope.text(m.metric, aliases=own)
    if expanded == m.metric:
        return m
    return m.model_copy(update={"metric": expanded, **({"alias": named.name} if named else {})})


def _order_item(item: OrderItem, *, scope: ModelScope, aliases: Sequence[str]) -> OrderItem:
    expanded = scope.text(item.field, aliases=aliases)
    if expanded == item.field:
        return item
    return OrderItem.model_validate({"field": expanded, "direction": item.direction, "nulls": item.nulls,
                                     "implied": item.implied})
