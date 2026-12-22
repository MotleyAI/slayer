"""A statement's grain-relative forms (``PER``, ``WITH FILL``, ``PARTITION BY EXCLUDING``) in native terms."""

from __future__ import annotations

from typing import Any, List, Tuple

from pydantic import BaseModel

from slayer.core.errors import MeasureTypeError
from slayer.core.syntax import AggCall, DottedRef, NamedArg, Ref, RelativeGrain, WindowCall, map_refs, onto_path, parse_expr
from slayer.lang.catalog import CatalogDataset

PER = "PER"
WITH_FILL = "WITH FILL"
EXCLUDING = "PARTITION BY EXCLUDING"


def has_partition(node: AggCall) -> bool:
    """Whether ``node`` declares its own ``partition_by=``."""
    named = [*(name for name, _ in node.kwargs), *(a.name for a in node.args if isinstance(a, NamedArg))]
    return any(n.lower() == "partition_by" for n in named)


def with_grain(tree: Any, grain: RelativeGrain) -> Tuple[Any, int]:
    """``tree`` with each aggregate outside another's argument grouped by ``grain`` (one declaring its own
    ``partition_by=`` keeps it), and how many aggregates it holds there."""
    hits: List[int] = []
    return _grained(tree, grain=grain, hits=hits), len(hits)


def _grained(node: Any, *, grain: RelativeGrain, hits: List[int]) -> Any:
    if isinstance(node, (tuple, list)):
        return type(node)(_grained(n, grain=grain, hits=hits) for n in node)
    if not isinstance(node, BaseModel):
        return node
    if isinstance(node, AggCall):
        hits.append(1)
        return node if has_partition(node) else node.model_copy(
            update={"kwargs": (*node.kwargs, ("partition_by", grain))})
    if isinstance(node, WindowCall) and isinstance(node.function, AggCall):
        # A windowed aggregate runs over the cells; its arguments are their aggregates.
        function = node.function.model_copy(update={
            "source": _grained(node.function.source, grain=grain, hits=hits),
            "args": _grained(node.function.args, grain=grain, hits=hits)})
        return node.model_copy(update={"function": function, "partition": _grained(node.partition, grain=grain, hits=hits),
                                       "order": _grained(node.order, grain=grain, hits=hits)})
    return node.model_copy(update={f: _grained(getattr(node, f), grain=grain, hits=hits)
                                   for f in type(node).model_fields})


def metric_definition(ref: DottedRef, *, dataset: CatalogDataset, clause: str, seen: Tuple[str, ...] = ()) -> Any:
    """``ref``, a metric of ``dataset`` read through ``ref``'s prefix, written out as its aggregates over that prefix."""
    prefix, name = ref.parts[:-1], ref.parts[-1]
    metric = next((m for m in dataset.measures if m.name == name), None)
    if metric is None or metric.expression is None or name in seen:
        raise MeasureTypeError(construct=name, clause=clause,
                               reason=f"{PER} regroups the aggregates of a measure's definition; {name!r} has no "
                                      "portable one", hint=f"Write its aggregate inside {PER}'s expression")
    names = {m.name for m in dataset.measures}

    def expand(node: Ref | DottedRef) -> Any:
        if isinstance(node, DottedRef) and node.parts[:-1] == prefix and node.parts[-1] in names:
            return metric_definition(DottedRef(parts=node.parts), dataset=dataset, clause=clause, seen=(*seen, name))
        return node

    return map_refs(onto_path(parse_expr(metric.expression), prefix), expand)


__all__ = ["EXCLUDING", "PER", "WITH_FILL", "has_partition", "metric_definition", "with_grain"]
