"""Model-scoped metrics expanded in place: a bare query name that is no alias reads its metric's expression."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from typing import Any, Dict, List, Optional

from slayer.core.query import (
    OrderItem, QueryDimension, QueryMetric, ReplacedName, SlayerQuery, TimeDimension, noting_replaced,
)
from slayer.core.semantic_model import ModelScopedMetric
from slayer.engine.extensions import declared_names, query_names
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
    """``query`` with its model-scoped names expanded in every position; a bare metric or dimension entry keys by the
    metric's declared name."""
    if not scope.names:
        return query
    aliases = declared_names(query)
    own = {(e.kind, e.index): e.explicit for e in query_names(query)}
    metrics = [_metric_entry(m, scope=scope, aliases=aliases) for m in query.metrics or []]
    dimensions = [_dimension_entry(d, scope=scope, aliases=_without(aliases, own.get(("dimension", i))))
                  for i, d in enumerate(query.dimensions or [])]
    time_dimensions = [_time_dimension_entry(td, scope=scope, aliases=_without(aliases, own.get(("time_dimension", i))))
                       for i, td in enumerate(query.time_dimensions or [])]
    aliases = declared_names(query.model_copy(update={"metrics": metrics or None}))
    update: Dict[str, Any] = {}
    for key, entries, before in (("metrics", metrics, query.metrics), ("dimensions", dimensions, query.dimensions),
                                 ("time_dimensions", time_dimensions, query.time_dimensions)):
        if entries != list(before or []):
            update[key] = entries
    conditions = query.filter_conditions
    filters = [scope.text(c, aliases=aliases) for c in conditions]
    if filters != conditions:
        update["filters"] = filters
    order = [_order_item(o, scope=scope, aliases=aliases) for o in query.order or []]
    if any(a is not b for a, b in zip(order, query.order or [])):
        update["order"] = order
    return query.model_copy(update=update) if update else query


def _metric_entry(m: QueryMetric, *, scope: ModelScope, aliases: Sequence[str]) -> QueryMetric:
    """``m`` expanded; a bare model-scoped metric keys by its declared name and, unless the entry gives one, takes its
    display label."""
    own = [a for a in aliases if a != m.alias] if m.alias else aliases
    declared = scope.bare(m.metric, aliases=own)
    expanded = scope.text(m.metric, aliases=own)
    if expanded == m.metric:
        return m
    keyed = {"alias": declared.name} if declared is not None and not m.alias else {}
    labelled = {"label": declared.label} if declared is not None and m.label is None and declared.label else {}
    return m.model_copy(update={"metric": expanded, **keyed, **labelled})


def _without(aliases: Sequence[str], name: Optional[str]) -> Sequence[str]:
    return [a for a in aliases if a != name] if name else aliases


def _dimension_entry(d: QueryDimension, *, scope: ModelScope, aliases: Sequence[str]) -> QueryDimension:
    """``d`` expanded; a bare model-scoped metric keys by its declared name."""
    bare = scope.bare(d.field, aliases=aliases)
    expanded = scope.text(d.field, aliases=aliases)
    if expanded == d.field:
        return d
    keyed = {"alias": bare.name} if bare is not None and not d.alias else {}
    return noting_replaced(entry=d.model_copy(update={"field": expanded, **keyed}),
                           names=_replaced(text=d.field, scope=scope, aliases=aliases, whole=bare is not None))


def _time_dimension_entry(td: TimeDimension, *, scope: ModelScope, aliases: Sequence[str]) -> TimeDimension:
    expanded = scope.text(td.field, aliases=aliases)
    if expanded == td.field:
        return td
    whole = scope.bare(td.field, aliases=aliases) is not None
    return noting_replaced(entry=td.model_copy(update={"field": expanded}),
                           names=_replaced(text=td.field, scope=scope, aliases=aliases, whole=whole))


def _replaced(text: str, *, scope: ModelScope, aliases: Sequence[str], whole: bool) -> List[ReplacedName]:
    """The model-scoped names ``text`` reads, each with its expression; ``whole`` when ``text`` is one such name."""
    return [ReplacedName(written=written, text=reads, model_metric=True, whole=whole)
            for written, reads in scope.reads(text=text, aliases=aliases)]


def _order_item(item: OrderItem, *, scope: ModelScope, aliases: Sequence[str]) -> OrderItem:
    expanded = scope.text(item.field, aliases=aliases)
    if expanded == item.field:
        return item
    return OrderItem.model_validate({"field": expanded, "direction": item.direction, "nulls": item.nulls,
                                     "implied": item.implied})
