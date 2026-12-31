"""The model-scoped metrics a statement may name bare, and their expansion in a parse tree; no storage access."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from typing import Any, Dict, List, Optional, Tuple

from slayer.core.errors import AggArgumentError, AmbiguousReferenceError, MetricCycleError, UnevaluableEntityError
from slayer.core.field_expression import portable_text
from slayer.core.names import match_name
from slayer.core.semantic_model import ModelScopedMetric
from slayer.core.syntax import DottedRef, Ref, canonical_metric_text, map_refs, parse_template

__all__ = ["ModelScope"]


class ModelScope:
    """The model-scoped metrics a statement may name bare, across the datasources it may read."""

    def __init__(self, metrics: Iterable[ModelScopedMetric]) -> None:
        self._metrics = list(metrics)
        self._trees: Dict[Tuple[str, str], Any] = {}

    @property
    def names(self) -> List[str]:
        return [m.name for m in self._metrics]

    def find(self, name: str, *, quoted: bool) -> Optional[ModelScopedMetric]:
        """The metric ``name`` reaches (``slayer.core.names.match_name``); one name in several datasources is ambiguous."""
        hits: Dict[str, ModelScopedMetric] = {}
        for ds in dict.fromkeys(m.data_source for m in self._metrics):
            own = [m for m in self._metrics if m.data_source == ds]
            found = match_name(name=name, declared=[m.name for m in own], quoted=quoted)
            if found is not None:
                hits[ds] = next(m for m in own if m.name == found)
        if len(hits) > 1:
            raise AmbiguousReferenceError(name, [f"{ds}.{m.name}" for ds, m in hits.items()],
                                          suggestion="Pin the query's data_source.")
        return next(iter(hits.values()), None)

    def tree(self, metric: ModelScopedMetric, *, chain: Tuple[str, ...] = ()) -> Any:
        """``metric``'s expression parsed, every model-scoped name in it expanded."""
        if metric.load_warning is not None:
            raise UnevaluableEntityError(entity=f"Metric '{metric.name}'", reason=metric.load_warning)
        if metric.name in chain:
            raise MetricCycleError([*chain[chain.index(metric.name):], metric.name])
        key = (metric.data_source, metric.name)
        if key not in self._trees:
            text = portable_text(metric.expression)
            if text is None:
                raise UnevaluableEntityError(entity=f"Metric '{metric.name}'", reason="has no portable SQL expression")
            self._trees[key] = self.expanded(parse_template(text), aliases=(), chain=(*chain, metric.name))
        return self._trees[key]

    def expanded(self, tree: Any, *, aliases: Sequence[str], chain: Tuple[str, ...] = ()) -> Any:
        """``tree`` with each bare non-alias model-scoped name read as its expression."""
        def expand(ref: Ref | DottedRef) -> Any:
            metric = self._read(ref=ref, aliases=aliases)
            return ref if metric is None else self.tree(metric=metric, chain=chain)
        return map_refs(node=tree, fn=expand)

    def _read(self, ref: Ref | DottedRef, *, aliases: Sequence[str]) -> Optional[ModelScopedMetric]:
        """The metric ``ref`` reads: a bare non-alias model-scoped name."""
        if not isinstance(ref, Ref) or (aliases and match_name(name=ref.name, declared=aliases,
                                                              quoted=ref.quoted) is not None):
            return None
        metric = self.find(name=ref.name, quoted=ref.quoted)
        if metric is not None and ref.evaluated:
            raise AggArgumentError(expression=canonical_metric_text(ref),
                                   reason=f"{metric.name!r} is a model-scoped metric")
        return metric

    def reads(self, text: str, *, aliases: Sequence[str]) -> List[Tuple[str, str]]:
        """Each bare non-alias model-scoped name ``text`` reads, as written, with the expression it reads as."""
        try:
            tree = parse_template(text)
        except ValueError:
            return []
        found: List[Tuple[str, str]] = []

        def note(ref: Ref | DottedRef) -> Any:
            metric = self._read(ref=ref, aliases=aliases)
            if metric is not None:
                found.append((canonical_metric_text(ref), canonical_metric_text(self.tree(metric=metric))))
            return ref
        map_refs(node=tree, fn=note)
        return found

    def text(self, text: str, *, aliases: Sequence[str]) -> str:
        """``text`` with each bare non-alias model-scoped name read as its expression; an unparseable text is kept."""
        try:
            tree = parse_template(text)
        except ValueError:
            return text
        expanded = self.expanded(tree, aliases=aliases)
        return text if expanded is tree else canonical_metric_text(expanded)

    def bare(self, text: str, *, aliases: Sequence[str]) -> Optional[ModelScopedMetric]:
        """The metric ``text`` names when it is one bare non-alias model-scoped name."""
        try:
            tree = parse_template(text)
        except ValueError:
            return None
        if not isinstance(tree, Ref) or match_name(name=tree.name, declared=aliases, quoted=tree.quoted) is not None:
            return None
        return self.find(tree.name, quoted=tree.quoted)
