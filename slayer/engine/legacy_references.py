"""Pre-2.0 root-relative query references rewritten to their qualified twins, until SLayer 3.0.

In a query that names its population ``P``: a bare name that read ``P`` before 2.0, by its position, reads
``P.<name>``, ``*`` reads ``P.*``, and a dotted reference whose first segment names no dataset, stage or time spine reads
``P.<reference>``. The rewrite edits only the reference spans, so the rest of each text stays as written.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from typing import Any, Dict, List, Optional, Tuple

from pydantic import BaseModel, ConfigDict

from slayer.core.deprecation import deprecated_input
from slayer.core.enums import BUILTIN_AGGREGATION_PARAM_ORDER, BUILTIN_AGGREGATIONS, normalize_aggregation_name
from slayer.core.errors import AmbiguousReferenceError, NameCollisionError
from slayer.core.names import match_name, spelled_name
from slayer.core.query import (
    BarePosition, BareReading, QueryDimension, QueryMetric, QueryRefinement, SlayerQuery, TimeDimension,
    broadcast_already_warned, pre_qualified_reading,
)
from slayer.core.models import SlayerDataset
from slayer.core.syntax import (
    AggCall, DottedRef, NamedArg, Ref, ScalarCall, StarSource, dotted_quoting, keyword_spelling, reference_spans,
    walk_references,
)
from slayer.core.time_spine import TIME_SPINE_DATASET, TIME_SPINE_FIELD, is_spine_spelling
from slayer.core.warnings import DeprecatedInputWarning
from slayer.engine.extensions import EntryNames, declared_names, query_names, stage_output_names
from slayer.storage.base import StorageBackend

__all__ = [
    "AnchorNames", "Conversions", "anchor_names", "convert_query", "convert_refinement", "convert_text",
    "population_relative", "qualified_input",
]


class AnchorNames(BaseModel):
    """The names a first segment anchors at (datasets, query stages, the time spine), and per folded population name
    its field and metric names (a stage's or unexpanded query-backed dataset's fields: its output columns) and folded
    custom aggregation names (``aggregations``)."""

    model_config = ConfigDict(frozen=True)

    names: frozenset[str]
    fields: Dict[str, frozenset[str]] = {}
    metrics: Dict[str, frozenset[str]] = {}
    aggregations: Dict[str, frozenset[str]] = {}
    #: Per folded population name, the names a pre-2.0 dotted first segment read from it: its fields and edges.
    heads: Dict[str, frozenset[str]] = {}
    #: Model-scoped metric names, which a bare name reads before any conversion.
    model_metrics: frozenset[str] = frozenset()

    def reading(self, name: str, *, population: str, quoted: bool, position: BarePosition, aliases: List[str]
                ) -> Optional[BareReading]:
        """``pre_qualified_reading`` of ``name`` over ``population`` (``None``: unknown; ambiguous: an alias)."""
        pop = population.casefold()
        if pop not in self.fields:
            return None
        try:
            return pre_qualified_reading(name, quoted=quoted, position=position, aliases=aliases,
                                         fields=self.fields[pop], metrics=self.metrics.get(pop, frozenset()))
        except AmbiguousReferenceError:
            return "alias"

    def extended_by(self, *sources: Any) -> "AnchorNames":
        """These names, each known population also offering the metrics ``sources``' own extensions add to it."""
        metrics = dict(self.metrics)
        for e in (e for s in sources for e in getattr(s, "extensions", None) or []):
            pop = e.dataset.casefold()
            if pop in self.fields:
                metrics[pop] = metrics.get(pop, frozenset()) | {m.name for m in e.metrics or [] if m.name}
        return self.model_copy(update={"metrics": metrics})

    def names_model_metric(self, name: str, *, quoted: bool) -> bool:
        return _is_alias(name, declared=list(self.model_metrics), quoted=quoted)

    def reads_head(self, *, population: str, name: str, quoted: bool) -> bool:
        """Whether a dotted reference starting at ``name`` read from ``population`` before 2.0 (unknown: assumed)."""
        declared = self.heads.get(population.casefold())
        if declared is None:
            return True
        try:
            return match_name(name=name, declared=declared, quoted=quoted) is not None
        except AmbiguousReferenceError:
            return True

    def names_parameter(self, *, population: str, agg: str, name: str) -> bool:
        """Whether ``name = …`` in ``agg(…)`` may name one of its parameters: any in a custom (or overridden)
        aggregation, else a built-in's or a routing one."""
        canonical = normalize_aggregation_name(agg)
        if canonical not in BUILTIN_AGGREGATIONS or agg.casefold() in self.aggregations.get(population.casefold(), ()):
            return True
        builtin = BUILTIN_AGGREGATION_PARAM_ORDER.get(canonical, [])
        return name.casefold() in {"partition_by", "window", *(p.casefold() for p in builtin)}

    def reads_keyword(self, *, population: str, call: str, name: str) -> bool:
        """Whether ``name = …`` in a ``call(…)`` read from ``population`` was no reference before 2.0: a parameter of
        the population's custom aggregation ``call``, or (when the population is known) none of its members."""
        pop = population.casefold()
        if call.casefold() in self.aggregations.get(pop, ()):
            return True
        members = {n.casefold() for n in (*self.fields.get(pop, ()), *self.metrics.get(pop, ()))}
        return pop in self.fields and name.casefold() not in members

    def anchors(self, name: str, *, quoted: bool) -> bool:
        try:
            return match_name(name=name, declared=self.names, quoted=quoted) is not None
        except AmbiguousReferenceError:
            return True


class Conversions:
    """The conversions of one input document: each distinct one reported once (none when ``report`` is off)."""

    def __init__(self, *, report: bool = True) -> None:
        self._reported: Dict[Tuple[str, str], DeprecatedInputWarning] = {}
        self._report = report

    def note(self, old: str, new: str) -> None:
        if self._report and (old, new) not in self._reported:
            self._reported[(old, new)] = deprecated_input(old, new, removal="3.0")

    @property
    def payloads(self) -> List[DeprecatedInputWarning]:
        return list(self._reported.values())


def convert_text(
    text: str, *, population: str, aliases: Iterable[str], anchors: AnchorNames, conversions: Conversions,
    edges: Iterable[str] = (), position: BarePosition = "filter", short_forms: Optional[Mapping[str, str]] = None,
    short_entries: Optional[Mapping[str, str]] = None,
) -> str:
    """``text`` with each root-relative reference read from ``population`` at ``position``, a result key's
    ``short_forms`` read as that key (``short_entries``: each key's entry text); each conversion is noted."""
    parsed, spans = reference_spans(text)
    declared = list(aliases)
    shorts = dict(short_forms or {})
    prefix = spelled_name(population)
    keyword_names = _keyword_names(parsed)
    local_edges = list(edges)
    edits: Dict[Tuple[int, int], str] = {}
    for call, arg in _named_args(parsed):
        span = spans.get(id(arg))
        if span is not None and _converts_argument(call=call.agg, name=arg.name, population=population,
                                                   anchors=anchors, declared=declared, position=position):
            written = text[span[0]:span[1]]
            conversions.note(written, f"{prefix}.{written}")
            edits[span] = f"{prefix}.{written}"
    for node, aggregation in walk_references(parsed):
        span = spans.get(id(node))
        call = keyword_names.get(id(node))
        if span is None or (call is not None and anchors.reads_keyword(population=population, call=call,
                                                                        name=node.name)):
            continue
        edit = _reference_edit(node, written=text[span[0]:span[1]], aggregation=aggregation, population=population,
                               anchors=anchors, declared=declared, shorts=shorts, entries=short_entries or {},
                               edges=local_edges, position=position)
        if edit is not None:
            conversions.note(edit[0], edit[1])
            edits[span] = edit[2]
    out = text
    for (start, end), replacement in sorted(edits.items(), reverse=True):
        out = out[:start] + replacement + out[end:]
    return out


def _reference_edit(node: Any, *, written: str, aggregation: Optional[str], population: str, anchors: AnchorNames,
                    declared: List[str], shorts: Dict[str, str], entries: Mapping[str, str], edges: List[str],
                    position: BarePosition) -> Optional[Tuple[str, str, str]]:
    """``(old, new, replacement)`` converting reference ``node`` (spelled ``written``), else ``None``."""
    prefix = spelled_name(population)
    if isinstance(node, StarSource):
        agg = aggregation or "count"
        return f"{agg}(*)", f"{agg}({prefix}.*)", f"{prefix}.*"
    replacement = _reference_replacement(node, written=written, population=population, anchors=anchors,
                                         declared=declared, shorts=shorts, entries=entries, edges=edges,
                                         position=position)
    return None if replacement is None else (written, replacement, replacement)


def _reference_replacement(node: Any, *, written: str, population: str, anchors: AnchorNames, declared: List[str],
                           shorts: Dict[str, str], entries: Mapping[str, str], edges: List[str],
                           position: BarePosition) -> Optional[str]:
    """The qualified twin of the ``Ref`` or ``DottedRef`` ``node`` (spelled ``written``), else ``None``."""
    if isinstance(node, Ref):
        key = _short_form_key(node, population=population, anchors=anchors, declared=declared, shorts=shorts,
                              entries=entries, position=position)
        if key is not None:
            return key
    if isinstance(node, DottedRef) and "count" in shorts and _is_qualified_count(node, population=population,
                                                                                 anchors=anchors):
        return _unclashed(written, key=shorts["count"], population=population, anchors=anchors, entries=entries)
    if _converts_reference(node, population=population, anchors=anchors, declared=declared, edges=edges,
                           position=position):
        return f"{spelled_name(population)}.{written}"
    return None


def _is_qualified_count(node: DottedRef, *, population: str, anchors: AnchorNames) -> bool:
    """Whether ``node`` is ``P.count`` for a population ``P`` known to have no member ``count``."""
    pop = population.casefold()
    if len(node.parts) != 2 or pop not in anchors.fields:
        return False
    head, leaf = dotted_quoting(node)
    members = [*anchors.fields[pop], *anchors.metrics.get(pop, ())]
    return (_is_alias(node.parts[0], declared=[population], quoted=head)
            and _is_alias(node.parts[1], declared=["count"], quoted=leaf)
            and not _is_alias(node.parts[1], declared=members, quoted=leaf))


def _short_form_key(node: Ref, *, population: str, anchors: AnchorNames, declared: List[str],
                    shorts: Dict[str, str], entries: Mapping[str, str], position: BarePosition) -> Optional[str]:
    """The derived result key bare ``node`` reads as its root-relative short form, by ``position``'s precedence; one
    that also names a metric of the population is refused."""
    if not shorts or _is_alias(node.name, declared=declared, quoted=node.quoted):
        return None
    try:
        found = match_name(name=node.name, declared=list(shorts), quoted=node.quoted)
    except AmbiguousReferenceError:
        return None
    if found is None:
        return None
    reading = anchors.reading(node.name, population=population, quoted=node.quoted, position=position,
                              aliases=[*declared, found])
    if reading == "population":
        return None
    return _unclashed(node.name, key=shorts[found], population=population, anchors=anchors, entries=entries)


def _unclashed(short: str, *, key: str, population: str, anchors: AnchorNames, entries: Mapping[str, str]) -> str:
    """``key``, the result key short form ``short`` reads; refused when it also names a metric of the population."""
    leaf = key.rsplit(".", 1)[-1]
    if _is_alias(leaf, declared=list(anchors.metrics.get(population.casefold(), ())), quoted=False):
        raise NameCollisionError(
            summary=f"{short!r} is the short form of the result key {key!r} of {entries.get(key, key)!r}, which "
                    f"also names the metric {key!r} of {population!r}.",
            suggestion=f"Alias {entries.get(key, key)!r} and read it by that alias.",
        )
    return key


def _converts_argument(*, call: str, name: str, population: str, anchors: AnchorNames, declared: List[str],
                       position: BarePosition) -> bool:
    """Whether ``name = …`` in ``call(…)`` was a root-relative reference."""
    if anchors.names_parameter(population=population, agg=call, name=name):
        return False
    if anchors.reads_keyword(population=population, call=call, name=name):
        return False
    return _reads_population(name, quoted=False, population=population, anchors=anchors, declared=declared,
                             position=position)


def _reads_population(name: str, *, quoted: bool, population: str, anchors: AnchorNames, declared: List[str],
                      position: BarePosition) -> bool:
    """Whether bare ``name`` read ``population`` before 2.0; an unknown population's: unless an alias."""
    reading = anchors.reading(name, population=population, quoted=quoted, position=position, aliases=declared)
    if reading is None:
        return not (declared and _is_alias(name, declared=declared, quoted=quoted))
    return reading == "population"


def _converts_reference(node: Any, *, population: str, anchors: AnchorNames, declared: List[str],
                        edges: List[str], position: BarePosition) -> bool:
    """Whether the ``Ref`` or ``DottedRef`` ``node`` was read from ``population``."""
    if isinstance(node, Ref):
        return not anchors.names_model_metric(node.name, quoted=node.quoted) and _reads_population(
            node.name, quoted=node.quoted, population=population, anchors=anchors, declared=declared,
            position=position)
    head, quoted = node.parts[0], node.quoted_at(0)
    if anchors.anchors(head, quoted=quoted):
        return False
    return anchors.reads_head(population=population, name=head, quoted=quoted) or _is_alias(
        head, declared=edges, quoted=quoted)


def _named_args(node: Any) -> List[Tuple[AggCall, NamedArg]]:
    """Every ``name = value`` argument of an aggregation call in ``node``, with its call."""
    out: List[Tuple[AggCall, NamedArg]] = []
    stack = [node]
    while stack:
        current = stack.pop()
        if isinstance(current, AggCall):
            out.extend((current, a) for a in (current.source, *current.args) if isinstance(a, NamedArg))
        if isinstance(current, BaseModel):
            stack.extend(getattr(current, f) for f in type(current).model_fields)
        elif isinstance(current, (tuple, list)):
            stack.extend(current)
    return out


def _keyword_names(node: Any) -> Dict[int, str]:
    """The ``name`` Refs of every ``name = value`` argument of a scalar call in ``node``, by id, to the call's name."""
    out: Dict[int, str] = {}
    stack = [node]
    while stack:
        current = stack.pop()
        if isinstance(current, ScalarCall):
            for arg in current.args:
                if keyword_spelling(arg) is not None:
                    out[id(arg.left)] = current.name
        if isinstance(current, BaseModel):
            stack.extend(getattr(current, f) for f in type(current).model_fields)
        elif isinstance(current, (tuple, list)):
            stack.extend(current)
    return out


def _is_alias(name: str, *, declared: List[str], quoted: bool) -> bool:
    try:
        return match_name(name=name, declared=declared, quoted=quoted) is not None
    except AmbiguousReferenceError:
        return True


class _Converter(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    population: str
    aliases: List[str]
    anchors: AnchorNames
    conversions: Any
    edges: List[str] = []
    #: The names every entry read alongside declares; ``own``: the converted source's, by kind and position.
    names: List[EntryNames] = []
    own: Dict[Tuple[str, int], EntryNames] = {}

    def text(self, value: str, *, position: BarePosition = "filter", own: Optional[EntryNames] = None) -> str:
        """``value`` converted at ``position``; the ``own`` entry's names shadow nothing in its own field."""
        aliases = [a for a in self.aliases if a != own.explicit] if own is not None and own.explicit else self.aliases
        others = [e for e in self.names if e is not own]
        shorts = {s: key for e in others for s, key in e.short_forms}
        entries = {key: e.text for e in others for _, key in e.short_forms}
        try:
            return convert_text(value, population=self.population, aliases=aliases, anchors=self.anchors,
                                conversions=self.conversions, edges=self.edges, position=position, short_forms=shorts,
                                short_entries=entries)
        except NameCollisionError:
            raise
        except ValueError:
            return value  # an unparseable text is reported where it binds

    def entries(self, data: Dict[str, Any], source: Any) -> None:
        """``data`` with the converted entries of ``source`` (a query or refinement) in place of its own."""
        dims = getattr(source, "dimensions", None)
        if dims:
            data["dimensions"] = [self._dimension(d, own=self.own.get(("dimension", i))) for i, d in enumerate(dims)]
        tds = getattr(source, "time_dimensions", None)
        if tds:
            data["time_dimensions"] = [self._time_dimension(td, own=self.own.get(("time_dimension", i)))
                                       for i, td in enumerate(tds)]
        metrics = getattr(source, "metrics", None)
        if metrics:
            data["metrics"] = [self._metric(m, own=self.own.get(("metric", i))) for i, m in enumerate(metrics)]
        flt = getattr(source, "filter", None)
        if isinstance(flt, str):
            data["filter"] = self.text(flt)
        elif flt:
            data["filter"] = [self.text(c) for c in flt]
        order = getattr(source, "order", None)
        if order:
            data["order"] = [o.model_copy(update={
                "field": self.text(o.field),
                **({"raw_expression": self.text(o.raw_expression)} if o.raw_expression else {}),
            }) for o in order]
        main = getattr(source, "main_time_dimension", None)
        if main:
            data["main_time_dimension"] = self.text(main, position="entry")

    def _dimension(self, d: QueryDimension, *, own: Optional[EntryNames]) -> QueryDimension:
        new = self.text(d.field, position="entry", own=own)
        if new == d.field:
            return d
        return d.model_copy(update={"field": new, **({"alias": None} if _noop_alias(d) else {})})

    def _time_dimension(self, td: TimeDimension, *, own: Optional[EntryNames]) -> TimeDimension:
        new = self.text(td.field, position="entry", own=own)
        return td if new == td.field else td.model_copy(update={"field": new})

    def _metric(self, m: QueryMetric, *, own: Optional[EntryNames]) -> QueryMetric:
        new = self.text(m.metric, position="entry", own=own)
        return m if new == m.metric else m.model_copy(update={"metric": new})


def _by_position(names: List[EntryNames]) -> Dict[Tuple[str, int], EntryNames]:
    return {(e.kind, e.index): e for e in names}


def _extension_edges(query: SlayerQuery, *, population: str) -> List[str]:
    """The names of the edges ``query``'s extensions declare at ``population``, on either side."""
    folded = population.casefold()
    return [r.name for e in query.extensions or [] for r in e.relationships or []
            if r.name and folded in (e.dataset.casefold(), r.to.casefold())]


def _noop_alias(d: QueryDimension) -> Optional[str]:
    """A 1.x alias naming a plain reference by its own name, which renamed nothing."""
    return d.alias if d.alias is not None and d.ref is not None and not d.is_computed else None


def _live_aliases(*sources: Any) -> List[str]:
    """The declared aliases of ``sources`` that rename something."""
    noop = {a for s in sources for d in (getattr(s, "dimensions", None) or []) if (a := _noop_alias(d))}
    return [a for a in declared_names(*sources) if a not in noop]


def _rebuilt(entity: Any, data: Dict[str, Any]) -> Any:
    """``entity``'s class validated over ``data``, keeping ``entity``'s recorded deprecations."""
    with broadcast_already_warned():
        rebuilt = type(entity).model_validate(data)
    rebuilt._deprecated_inputs = entity._deprecated_inputs
    return rebuilt


def convert_query(query: SlayerQuery, *, anchors: AnchorNames, conversions: Conversions) -> SlayerQuery:
    """``query`` with its root-relative references qualified by its population; one that names none is kept."""
    population = query.population_name
    if population is None:
        return query
    names = query_names(query)
    converter = _Converter(population=population, aliases=_live_aliases(query), anchors=anchors.extended_by(query),
                           conversions=conversions, edges=_extension_edges(query, population=population),
                           names=names, own=_by_position(names))
    data: Dict[str, Any] = {name: getattr(query, name) for name in query.model_fields_set | {"version"}}
    before = dict(data)
    converter.entries(data, query)
    if all(data[k] is before.get(k) or data[k] == before.get(k) for k in data):
        return query
    return _rebuilt(query, data)


def convert_refinement(
    refinement: QueryRefinement, *, saved: SlayerQuery, anchors: AnchorNames, conversions: Conversions,
) -> QueryRefinement:
    """``refinement`` with its root-relative references qualified by the population of ``saved``."""
    population = saved.population_name
    if population is None:
        return refinement
    own = query_names(refinement, root=population)
    converter = _Converter(population=population, aliases=_live_aliases(saved, refinement),
                           anchors=anchors.extended_by(saved, refinement), conversions=conversions,
                           edges=_extension_edges(saved, population=population),
                           names=[*query_names(saved), *own], own=_by_position(own))
    data: Dict[str, Any] = {name: getattr(refinement, name) for name in refinement.model_fields_set}
    converter.entries(data, refinement)
    data = {k: v for k, v in data.items() if k in refinement.model_fields_set}
    return _rebuilt(refinement, data)


def population_relative(query: SlayerQuery) -> SlayerQuery:
    """``query``, whose every reference is spelled from its population (an internal producer's spelling), as
    qualified references with the same meaning; nothing is reported."""
    return convert_query(query, anchors=AnchorNames(names=frozenset()), conversions=Conversions(report=False))


async def anchor_names(storage: StorageBackend, queries: Sequence[SlayerQuery], *,
                       data_source: Optional[str], refinement: Optional[QueryRefinement] = None) -> AnchorNames:
    """What a first segment of ``queries`` (and ``refinement``) may anchor at: the datasets the caller sees in their
    populations' datasources (``data_source`` when pinned; a query-backed dataset's empty one pins nothing), their
    stages and the spine."""
    identities = await storage._list_all_dataset_identities()
    stage_names = {q.name for q in queries if q.name}
    chosen = _chosen_data_sources(queries, identities=identities, stage_names=stage_names, data_source=data_source)
    names = {n for ds, n in identities if ds in chosen}
    names |= stage_names | {q.population_name for q in queries if q.population_name}
    names.add(TIME_SPINE_DATASET)
    dotted = _dotted_heads([*queries, *([refinement] if refinement is not None else [])])
    fields: Dict[str, frozenset[str]] = {}
    metrics: Dict[str, frozenset[str]] = {}
    aggregations: Dict[str, frozenset[str]] = {}
    heads: Dict[str, frozenset[str]] = {}
    by_stage = {q.name: q for q in queries if q.name}
    populations = {q.population_name for q in queries if q.population_name}
    for population in populations:
        stage = _stage_named(population, stage_names=stage_names)
        if stage is not None:
            fields[population.casefold()] = frozenset(stage_output_names(by_stage[stage]))
    for population in (p for p in populations if _stage_named(p, stage_names=stage_names) is None):
        found = await _population_dataset(storage, population, identities=identities, chosen=chosen)
        if found is None:
            if is_spine_spelling(population):
                fields[population.casefold()] = heads[population.casefold()] = frozenset({TIME_SPINE_FIELD})
            continue
        dataset_source, dataset = found
        own_fields = _output_names(dataset)
        if own_fields is not None:
            fields[population.casefold()] = own_fields
            metrics[population.casefold()] = frozenset(m.name for m in dataset.metrics if m.name)
        aggregations[population.casefold()] = frozenset(a.name.casefold() for a in dataset.aggregations)
        own = [*(f.name for f in dataset.fields), *(r.name for r in dataset.relationships if r.name)]
        if any(not _is_alias(h, declared=[*names, *own], quoted=q) for h, q in dotted):
            # Only an edge declared on a peer is left: reading every peer is the expensive part.
            own += await storage.incident_edge_names(dataset.name, data_source=dataset_source)
        heads[population.casefold()] = frozenset(own)
    model_metrics: set[str] = set()
    for ds in sorted(chosen):
        model_metrics.update(m.name for m in await storage.list_model_scoped_metrics(ds))
    return AnchorNames(names=frozenset(names), fields=fields, metrics=metrics, aggregations=aggregations, heads=heads,
                       model_metrics=frozenset(model_metrics))


def _chosen_data_sources(
    queries: Sequence[SlayerQuery], *, identities: Sequence[Tuple[str, str]], stage_names: set[str],
    data_source: Optional[str],
) -> set[str]:
    """``data_source`` when pinned, else those the populations name a dataset in (every one when none does)."""
    if data_source:
        return {data_source}
    sources = {ds for q in queries if (p := q.population_name) and _stage_named(p, stage_names=stage_names) is None
               for ds, n in identities if n == _matched(p, identities=identities, data_source=ds)}
    return sources or {ds for ds, _ in identities}


def _stage_named(population: str, *, stage_names: set[str]) -> Optional[str]:
    """The stage ``population`` names, as the binder matches it."""
    return match_name(name=population, declared=stage_names, quoted=False)


def _output_names(dataset: SlayerDataset) -> Optional[frozenset[str]]:
    """``dataset``'s field names; an unexpanded query-backed one's: its last stage's output columns (``None``: none)."""
    if not dataset.awaits_fields:
        return frozenset(f.name for f in dataset.fields)
    last = (dataset.source_queries or [None])[-1]
    return frozenset(stage_output_names(last)) if isinstance(last, SlayerQuery) else None


def _dotted_heads(sources: Sequence[Any]) -> List[Tuple[str, bool]]:
    """``(first segment, quoted)`` of every dotted reference in the entries of ``sources`` (queries, refinements)."""
    out: List[Tuple[str, bool]] = []
    for text in (t for source in sources for t in _entry_texts(source)):
        try:
            parsed = reference_spans(text)[0]
        except ValueError:
            continue
        out.extend((n.parts[0], n.quoted_at(0)) for n, _ in walk_references(parsed) if isinstance(n, DottedRef))
    return out


def _entry_texts(source: Any) -> List[str]:
    texts = [d.field for d in getattr(source, "dimensions", None) or []]
    texts += [td.field for td in getattr(source, "time_dimensions", None) or []]
    texts += [m.metric for m in getattr(source, "metrics", None) or []]
    flt = getattr(source, "filter", None)
    texts += [flt] if isinstance(flt, str) else list(flt or [])
    for o in getattr(source, "order", None) or []:
        texts += [o.field, *([o.raw_expression] if o.raw_expression else [])]
    main = getattr(source, "main_time_dimension", None)
    return [*texts, *([main] if main else [])]


async def _population_dataset(
    storage: StorageBackend, population: str, *, identities: Sequence[Tuple[str, str]], chosen: Iterable[str],
) -> Optional[Tuple[str, SlayerDataset]]:
    """The datasource and stored dataset ``population`` names in the ``chosen`` datasources, when exactly one does."""
    hits = [(ds, n) for ds, n in identities
            if ds in set(chosen) and n == _matched(population, identities=identities, data_source=ds)]
    if len(hits) != 1:
        return None
    dataset = await storage.get_dataset(hits[0][1], data_source=hits[0][0])
    return None if dataset is None else (hits[0][0], dataset)


def _matched(population: str, *, identities: Sequence[Tuple[str, str]], data_source: str) -> Optional[str]:
    """The dataset of ``data_source`` that ``population`` names (unquoted)."""
    try:
        return match_name(name=population, declared=[n for ds, n in identities if ds == data_source], quoted=False)
    except AmbiguousReferenceError:
        return None


async def qualified_input(queries: List[Any], *, storage: StorageBackend, data_source: Optional[str],
                          deprecations_out: List[DeprecatedInputWarning]) -> List[Any]:
    """``queries`` (one input document) with their root-relative references qualified; deprecations to the list."""
    stages = [q for q in queries if isinstance(q, SlayerQuery)]
    if not any(q.population is not None for q in stages):
        return queries
    anchors = await anchor_names(storage, stages, data_source=data_source)
    conversions = Conversions()
    out = [convert_query(q, anchors=anchors, conversions=conversions) if isinstance(q, SlayerQuery) else q
           for q in queries]
    deprecations_out.extend(conversions.payloads)
    return out
