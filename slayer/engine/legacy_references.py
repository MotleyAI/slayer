"""Pre-2.0 root-relative query references rewritten to their qualified twins, until SLayer 3.0.

In a query that names its population ``P``: a bare name that read ``P`` before 2.0, by its position, reads
``P.<name>``, ``*`` reads ``P.*``, and a dotted reference whose first segment names no dataset, stage or time spine reads
``P.<reference>``. The rewrite edits only the reference spans, so the rest of each text stays as written.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Tuple

from pydantic import BaseModel, ConfigDict, InstanceOf

from slayer.core.deprecation import deprecated_input
from slayer.core.direction import normalize_direction
from slayer.core.enums import BUILTIN_AGGREGATION_PARAM_ORDER, BUILTIN_AGGREGATIONS, normalize_aggregation_name
from slayer.core.errors import AmbiguousReferenceError, NameCollisionError
from slayer.core.names import match_name, qualified_reference, quoted_name, spelled_name
from slayer.core.query import (
    BarePosition, BareReading, QueryDimension, QueryMetric, QueryRefinement, ReplacedName, SlayerQuery, TimeDimension,
    broadcast_already_warned, declared_aliases, field_ref_of, noting_replaced, pre_qualified_reading,
)
from slayer.core.models import SlayerDataset
from slayer.core.syntax import (
    AggCall, DottedRef, Literal, NamedArg, Ref, ScalarCall, StarSource, TransformCall, WindowCall, _BaseNode, drop_root_hop,
    canonical_metric_text, dotted_quoting, keyword_spelling, map_refs, parse_expr, parse_template,
    quote_blind_metric_text, reference_spans, rebased_ref, root_relative, walk_parsed, walk_references,
)
from slayer.core.time_spine import TIME_SPINE_DATASET, TIME_SPINE_FIELD, is_spine_spelling
from slayer.core.warnings import DeprecatedInputWarning
from slayer.engine.extensions import EntryNames, declared_names, naming_datasets, query_names
from slayer.engine.population.stage_reading import final_stage_names, stage_names as read_stage_names

if TYPE_CHECKING:  # pragma: no cover — typing only: storage modules import the frozen old derivation from here
    from slayer.storage.base import StorageBackend

__all__ = [
    "AnchorNames", "Conversions", "anchor_names", "convert_query", "convert_refinement", "convert_text",
    "old_computed_dimension_name", "old_metric_alias", "population_relative", "qualified_input", "renamed_stages",
    "own_renames", "renamed_text", "stage_naming_datasets", "stage_renames", "StageRenames",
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
    #: The datasources the populations read.
    data_sources: frozenset[str] = frozenset()
    #: Their datasets, loaded only when a stage's output names are read (``naming_datasets``).
    datasets: Dict[str, InstanceOf[SlayerDataset]] = {}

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
    short_entries: Optional[Mapping[str, str]] = None, replaced: Optional[List[ReplacedName]] = None,
) -> str:
    """``text`` with each root-relative reference read from ``population`` at ``position``, a result key's
    ``short_forms`` read as that key (``short_entries``: each key's entry text); each conversion is noted, a
    reference's also in ``replaced``."""
    parsed, spans = reference_spans(text)
    declared = list(aliases)
    shorts = dict(short_forms or {})
    prefix = spelled_name(population)
    keyword_names = _keyword_names(parsed)
    local_edges = list(edges)
    edits: Dict[Tuple[int, int], str] = {}
    seen: Dict[str, int] = {}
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
        _note_replaced(replaced, node=node, edit=edit, written=text[span[0]:span[1]], seen=seen)
    out = text
    for (start, end), replacement in sorted(edits.items(), reverse=True):
        out = out[:start] + replacement + out[end:]
    return out


def _note_replaced(replaced: Optional[List[ReplacedName]], *, node: Any, edit: Optional[Tuple[str, str, str]],
                   written: str, seen: Dict[str, int]) -> None:
    """Count reference ``node`` (spelled ``written``) among those reading as its text, as the binder spells it, and add
    it to ``replaced``, when one is kept, when its ``edit`` converts it."""
    if replaced is None or isinstance(node, StarSource):
        return
    now = parse_expr(written if edit is None else edit[2])
    reads_as = canonical_metric_text(now.model_copy(update={"evaluated": node.evaluated}))
    occurrence = seen.get(reads_as, 0)
    seen[reads_as] = occurrence + 1
    if edit is not None:
        replaced.append(ReplacedName(written=edit[0], text=reads_as, occurrence=occurrence))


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


def _names_member(node: Ref, *, population: str, anchors: AnchorNames) -> bool:
    """Whether bare ``node`` names a field or metric of ``population``."""
    pop = population.casefold()
    members = [*anchors.fields.get(pop, ()), *anchors.metrics.get(pop, ())]
    return _is_alias(node.name, declared=members, quoted=node.quoted) if members else False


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
    if found is None or _names_member(node, population=population, anchors=anchors):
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


def _is_alias(name: str, *, declared: Iterable[str], quoted: bool) -> bool:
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

    def text(self, value: str, *, position: BarePosition = "filter", own: Optional[EntryNames] = None,
             replaced: Optional[List[ReplacedName]] = None) -> str:
        """``value`` converted at ``position``; the ``own`` entry's names shadow nothing in its own field. Each
        reference converted is added to ``replaced``."""
        aliases = [a for a in self.aliases if a != own.explicit] if own is not None and own.explicit else self.aliases
        others = [e for e in self.names if e is not own]
        shorts = {s: key for e in others for s, key in e.short_forms}
        entries = {key: e.text for e in others for _, key in e.short_forms}
        try:
            return convert_text(value, population=self.population, aliases=aliases, anchors=self.anchors,
                                conversions=self.conversions, edges=self.edges, position=position, short_forms=shorts,
                                short_entries=entries, replaced=replaced)
        except NameCollisionError:
            raise
        except ValueError:
            return value  # an unparseable text is reported where it binds

    def entries(self, data: Dict[str, Any], source: SlayerQuery | QueryRefinement) -> None:
        """``data`` with the converted entries of ``source`` in place of its own."""
        dims = source.dimensions
        if dims:
            data["dimensions"] = [self._dimension(d, own=self.own.get(("dimension", i))) for i, d in enumerate(dims)]
        tds = source.time_dimensions
        if tds:
            data["time_dimensions"] = [self._time_dimension(td, own=self.own.get(("time_dimension", i)))
                                       for i, td in enumerate(tds)]
        metrics = source.metrics
        if metrics:
            data["metrics"] = [self._metric(m, own=self.own.get(("metric", i))) for i, m in enumerate(metrics)]
        flt = source.filters
        if isinstance(flt, str):
            data["filters"] = self.text(flt)
        elif flt:
            data["filters"] = [self.text(c) for c in flt]
        order = source.order
        if order:
            data["order"] = [o.model_copy(update={
                "field": self.text(o.field),
                **({"raw_expression": self.text(o.raw_expression)} if o.raw_expression else {}),
            }) for o in order]
        main = source.main_time_dimension
        if main:
            data["main_time_dimension"] = self.text(main, position="entry")

    def _dimension(self, d: QueryDimension, *, own: Optional[EntryNames]) -> QueryDimension:
        replaced: List[ReplacedName] = []
        new = self.text(d.field, position="entry", own=own, replaced=replaced)
        if new == d.field:
            return d
        return noting_replaced(entry=d.model_copy(update={"field": new}), names=replaced)

    def _time_dimension(self, td: TimeDimension, *, own: Optional[EntryNames]) -> TimeDimension:
        replaced: List[ReplacedName] = []
        new = self.text(td.field, position="entry", own=own, replaced=replaced)
        return td if new == td.field else noting_replaced(entry=td.model_copy(update={"field": new}), names=replaced)

    def _metric(self, m: QueryMetric, *, own: Optional[EntryNames]) -> QueryMetric:
        new = self.text(m.metric, position="entry", own=own)
        return m if new == m.metric else m.model_copy(update={"metric": new})


def _with_entry_names(aliases: List[str], names: List[EntryNames]) -> List[str]:
    """``aliases`` and every entry's derived name, each a name of the query (queries/measure-naming)."""
    return list(dict.fromkeys([*aliases, *(e.explicit for e in names if e.explicit)]))


def _by_position(names: List[EntryNames]) -> Dict[Tuple[str, int], EntryNames]:
    return {(e.kind, e.index): e for e in names}


def _extension_edges(query: SlayerQuery, *, population: str) -> List[str]:
    """The names of the edges ``query``'s extensions declare at ``population``, on either side."""
    folded = population.casefold()
    return [r.name for e in query.extensions or [] for r in e.relationships or []
            if r.name and folded in (e.dataset.casefold(), r.to.casefold())]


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
    converter = _Converter(population=population, aliases=_with_entry_names(declared_names(query), names),
                           anchors=anchors.extended_by(query),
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
    saved_names = query_names(saved)
    converter = _Converter(population=population,
                           aliases=_with_entry_names(declared_names(saved, refinement), [*saved_names, *own]),
                           anchors=anchors.extended_by(saved, refinement), conversions=conversions,
                           edges=_extension_edges(saved, population=population),
                           names=[*saved_names, *own], own=_by_position(own))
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
    populations = {q.population_name for q in queries if q.population_name}
    # Only the populations' own datasources: binding loads the same datasets.
    read = _population_sources(queries, identities=identities, stage_names=stage_names, data_source=data_source)
    naming = _NamingDatasets(storage=storage, data_sources=read)
    fields.update(await _stage_fields(queries, populations=populations, stage_names=stage_names, naming=naming,
                                      data_source=data_source))
    for population in (p for p in populations if _stage_named(p, stage_names=stage_names) is None):
        found = await _population_dataset(storage, population, identities=identities, chosen=chosen)
        if found is None:
            if is_spine_spelling(population):
                fields[population.casefold()] = heads[population.casefold()] = frozenset({TIME_SPINE_FIELD})
            continue
        dataset_source, dataset = found
        own_fields = _output_names(dataset, datasets=await naming.get() if dataset.awaits_fields else {})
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
                       model_metrics=frozenset(model_metrics), data_sources=frozenset(read), datasets=naming.loaded)


class _NamingDatasets:
    """The datasets of ``data_sources``, loaded on first use (``naming_datasets``)."""

    def __init__(self, *, storage: StorageBackend, data_sources: set[str]) -> None:
        self.storage = storage
        self.data_sources = data_sources
        self.loaded: Dict[str, SlayerDataset] = {}

    async def get(self) -> Dict[str, SlayerDataset]:
        if not self.loaded and self.data_sources:
            self.loaded = await naming_datasets(self.storage, data_sources=self.data_sources)
        return self.loaded


async def _stage_fields(
    queries: Sequence[SlayerQuery], *, populations: set[str], stage_names: set[str], naming: _NamingDatasets,
    data_source: Optional[str],
) -> Dict[str, frozenset[str]]:
    """Per folded population naming a stage, that stage's output columns, read among the other stages."""
    by_stage = {q.name: q for q in queries if q.name}
    out: Dict[str, frozenset[str]] = {}
    for population in populations:
        stage = _stage_named(population, stage_names=stage_names)
        if stage is not None:
            among = [q for name, q in by_stage.items() if name != stage]
            out[population.casefold()] = frozenset(read_stage_names(
                by_stage[stage], among=among, datasets=await naming.get(), data_source=data_source).outputs)
    return out


async def stage_naming_datasets(storage: StorageBackend, queries: Sequence[SlayerQuery], *,
                                data_source: Optional[str]) -> Dict[str, SlayerDataset]:
    """The datasets ``queries``' stage output names are read over: their populations' datasources' (``data_source``
    when pinned)."""
    identities = await storage._list_all_dataset_identities()
    read = _population_sources(queries, identities=identities, stage_names={q.name for q in queries if q.name},
                               data_source=data_source)
    return await naming_datasets(storage, data_sources=read)


def _chosen_data_sources(
    queries: Sequence[SlayerQuery], *, identities: Sequence[Tuple[str, str]], stage_names: set[str],
    data_source: Optional[str],
) -> set[str]:
    """``data_source`` when pinned, else those the populations name a dataset in (every one when none does)."""
    return _population_sources(queries, identities=identities, stage_names=stage_names, data_source=data_source) or {
        ds for ds, _ in identities}


def _population_sources(
    queries: Sequence[SlayerQuery], *, identities: Sequence[Tuple[str, str]], stage_names: set[str],
    data_source: Optional[str],
) -> set[str]:
    """``data_source`` when pinned, else those the populations name a dataset in."""
    if data_source:
        return {data_source}
    return {ds for q in queries if (p := q.population_name) and _stage_named(p, stage_names=stage_names) is None
            for ds, n in identities if n == _matched(p, identities=identities, data_source=ds)}


def _stage_named(population: str, *, stage_names: set[str]) -> Optional[str]:
    """The stage ``population`` names, as the binder matches it."""
    return match_name(name=population, declared=stage_names, quoted=False)


def _output_names(dataset: SlayerDataset, *, datasets: Mapping[str, SlayerDataset]) -> Optional[frozenset[str]]:
    """``dataset``'s field names; an unexpanded query-backed one's: its last stage's output columns, read over
    ``datasets`` (``None``: none)."""
    if not dataset.awaits_fields:
        return frozenset(f.name for f in dataset.fields)
    try:
        return frozenset(final_stage_names(dataset.source_queries or [], datasets=datasets,
                                           data_source=dataset.data_source).outputs)
    except ValueError:  # its final stage does not read
        return None


def _dotted_heads(sources: Sequence[SlayerQuery | QueryRefinement]) -> List[Tuple[str, bool]]:
    """``(first segment, quoted)`` of every dotted reference in the entries of ``sources`` (queries, refinements)."""
    out: List[Tuple[str, bool]] = []
    for text in (t for source in sources for t in _entry_texts(source)):
        try:
            parsed = reference_spans(text)[0]
        except ValueError:
            continue
        out.extend((n.parts[0], n.quoted_at(0)) for n, _ in walk_references(parsed) if isinstance(n, DottedRef))
    return out


def _entry_texts(source: SlayerQuery | QueryRefinement) -> List[str]:
    texts = [d.field for d in source.dimensions or []]
    texts += [td.field for td in source.time_dimensions or []]
    texts += [m.metric for m in source.metrics or []]
    texts += source.filter_conditions
    for o in source.order or []:
        texts += [o.field, *([o.raw_expression] if o.raw_expression else [])]
    main = source.main_time_dimension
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

    def known(query: SlayerQuery) -> frozenset[str]:
        pop = (query.population_name or "").casefold()
        return anchors.fields.get(pop, frozenset()) | anchors.metrics.get(pop, frozenset())

    datasets = anchors.datasets
    if not datasets and any(entry_renames(q) for q in stages):
        datasets = await naming_datasets(storage, data_sources=anchors.data_sources)
    renamed = renamed_stages(queries, note=conversions.note, known=known, datasets=datasets)
    out = [convert_query(q, anchors=anchors, conversions=conversions) if isinstance(q, SlayerQuery) else q
           for q in renamed]
    deprecations_out.extend(conversions.payloads)
    return out


# --------------------------------------------------------------------------- #
# Old derived names (queries/measure-naming › Old derived names resolve as deprecated spellings): the derivation
# before the one namer, frozen, used only to recognise an old name.
# --------------------------------------------------------------------------- #

_OLD_NON_IDENT_RE = re.compile(r"\W+")
_OLD_PLAIN_SOURCE_RE = re.compile(r"\*|[a-zA-Z_]\w*(?:\.[a-zA-Z_]\w*)*(?:\.\*)?")
_OLD_PLAIN_NAME_RE = re.compile(r"[a-zA-Z_]\w*")


def _old_auto_name(expression: str) -> str:
    base = _OLD_NON_IDENT_RE.sub("_", expression.strip()).strip("_").lower() or "expr"
    if base[0].isdigit():
        base = f"e_{base}"
    if len(base) > 48:
        digest = hashlib.sha256(expression.encode("utf-8")).hexdigest()[:8]
        base = f"{base[:28]}_{digest}_{base[-8:]}"
    return re.sub(r"_+", "_", base).strip("_")


class _ColonAggregate(_BaseNode):
    """An aggregation over a plain reference as the old seed spelled it: ``source:agg(params)``."""

    text: str

    def __str__(self) -> str:
        return self.text


def _old_param_text(value: Any) -> str:
    if isinstance(value, tuple):
        return f"[{', '.join(quote_blind_metric_text(v) for v in value)}]"
    return quote_blind_metric_text(value)


def _old_bare_direction(node: TransformCall) -> TransformCall:
    """A transform's recognised ``direction=`` as the old seed wrote it: a bare word, last."""
    bare = [Ref(name=d) for a in node.args if isinstance(a, NamedArg) and a.name == "direction"
            and isinstance(a.value, Literal) and (d := normalize_direction(a.value.value))]
    bare += [Ref(name=d) for k, v in node.kwargs if k == "direction"
             and isinstance(v, Literal) and (d := normalize_direction(v.value))]
    if not bare:
        return node
    args = tuple(a for a in node.args if not (isinstance(a, NamedArg) and a.name == "direction"))
    return node.model_copy(update={"args": (*args, *bare), "kwargs": tuple(kv for kv in node.kwargs
                                                                            if kv[0] != "direction")})


def _old_colon_aggregate(node: AggCall) -> _ColonAggregate:
    """An aggregation over a plain reference in the old seed's colon spelling."""
    params = [f"{a.name}={_old_param_text(a.value)}" if isinstance(a, NamedArg) else _old_param_text(a)
              for a in node.args]
    params += [f"{k}={_old_param_text(v)}" for k, v in node.kwargs]
    call = "(" + ", ".join(params) + ")" if params else ""
    text = f"{quote_blind_metric_text(node.source)}:{node.agg}{call}"
    if node.filter is not None:
        text += f" FILTER (WHERE {quote_blind_metric_text(node.filter)})"
    return _ColonAggregate(text=text)


def _old_spelled(node: Any) -> Any:
    """``node`` as the old seed rendered it, its children first."""
    if isinstance(node, tuple):
        return tuple(_old_spelled(v) for v in node)
    if not isinstance(node, _BaseNode):
        return node
    # A window's aggregation kept its functional spelling.
    kept = {"function"} if isinstance(node, WindowCall) and isinstance(node.function, AggCall) else set()
    node = node.model_copy(update={f: _old_spelled(getattr(node, f)) for f in type(node).model_fields if f not in kept})
    if isinstance(node, ScalarCall) and node.list_membership is not None:
        return node.model_copy(update={"list_membership": None})
    if isinstance(node, TransformCall):
        return _old_bare_direction(node)
    if isinstance(node, AggCall) and isinstance(node.source, (Ref, DottedRef, StarSource)):
        return _old_colon_aggregate(node)
    return node


def _old_seed(parsed: Any) -> str:
    return quote_blind_metric_text(_old_spelled(parsed))


def _old_expression_alias(parsed: Any) -> str:
    if (isinstance(parsed, AggCall) and not parsed.args and not parsed.kwargs and parsed.filter is None
            and isinstance(parsed.source, (Ref, DottedRef, StarSource)) and _OLD_PLAIN_NAME_RE.fullmatch(parsed.agg)):
        base = quote_blind_metric_text(parsed.source)
        if base == "*":
            return f"_{parsed.agg}"
        if _OLD_PLAIN_SOURCE_RE.fullmatch(base):
            return f"{base[:-2]}._{parsed.agg}" if base.endswith(".*") else f"{base}_{parsed.agg}"
    return _old_auto_name(_old_seed(parsed))


def _old_common_head(parsed: Any) -> Tuple[str, ...]:
    paths = [n.parts[:-1] if isinstance(n, DottedRef) else () for n in walk_parsed(parsed)
             if isinstance(n, (Ref, DottedRef))]
    return _old_common_prefix(paths)


def _old_common_prefix(paths: Sequence[Tuple[str, ...]]) -> Tuple[str, ...]:
    head = paths[0] if paths else ()
    for path in paths[1:]:
        n = 0
        while n < min(len(head), len(path)) and head[n] == path[n]:
            n += 1
        head = head[:n]
    return tuple(head)


def old_computed_dimension_name(expression: str) -> str:
    """An unnamed computed dimension's or expression time dimension's old name."""
    try:
        parsed = parse_expr(expression)
        for head in () if isinstance(parsed, (Ref, DottedRef)) else _old_common_head(parsed):
            parsed = root_relative(parsed, head)
        seed = _old_seed(parsed)
    except ValueError:
        seed = expression
    return _old_auto_name(seed)


def old_metric_alias(expression: str, *, root: Optional[str]) -> str:
    """An unnamed metric's old public alias, read from ``root``."""
    return _old_expression_alias(root_relative(parse_expr(expression), root))


def _old_flat(key: Sequence[str], *, root: Optional[str], head_quoted: bool = False) -> str:
    return "__".join(drop_root_hop(key, root, head_quoted=head_quoted))


def _old_over_leaf(parsed: Any) -> Any:
    if isinstance(parsed, AggCall) and parsed.filter is None and not isinstance(
            parsed.source, (Ref, DottedRef, StarSource)):
        return parsed.model_copy(update={"source": Ref(name=_old_auto_name(_old_seed(parsed.source)))})
    return parsed


def _old_metric_field_name(text: str, *, root: Optional[str], aliases: Sequence[str]) -> str:
    parsed = parse_expr(text)
    paths: List[Tuple[str, ...]] = []
    for node, _agg in walk_references(parsed):
        if isinstance(node, DottedRef):
            paths.append(node.parts[:-1])
        elif not (isinstance(node, Ref) and _is_alias(node.name, declared=list(aliases), quoted=node.quoted)):
            paths.append(())
    head = _old_common_prefix(paths)

    def rebased(ref: Ref | DottedRef) -> Any:
        return rebased_ref(ref, ref.parts[len(head):]) if isinstance(ref, DottedRef) else ref

    name = _old_expression_alias(_old_over_leaf(map_refs(parsed, rebased) if head else parsed))
    return _old_flat((*head, *name.split(".")), root=root)


def _reference_name(text: str, *, root: Optional[str]) -> Optional[str]:
    ref = field_ref_of(text)
    return None if ref is None else _old_flat(ref.parts, root=root, head_quoted=bool(ref.quoted and ref.quoted[0]))


def _parsed_or_none(text: str) -> Any:
    try:
        return parse_template(text)
    except ValueError:
        return None


def _unnamed_expression(entry: Any) -> bool:
    return entry.alias is None and entry.ref is None and _parsed_or_none(entry.template) is not None


def _old_metric_name(m: QueryMetric, *, root: Optional[str], aliases: Sequence[str]) -> Optional[str]:
    """An unnamed formula metric's old field name; ``None`` for a named or reference metric."""
    if m.alias is not None or _reference_name(m.metric, root=root) is not None or _parsed_or_none(m.template) is None:
        return None
    try:
        return _old_metric_field_name(m.template, root=root, aliases=aliases)
    except ValueError:
        return None


def _old_names(query: SlayerQuery) -> List[Optional[str]]:
    """Each entry's old field name (dimensions, time dimensions, metrics; ``None``: not derived), aligned with
    ``stage_entry_names``."""
    root = query.population_name
    dims = list(query.dimensions or [])
    old = [old_computed_dimension_name(d.template) if _unnamed_expression(d) else None for d in dims]
    tds = [old_computed_dimension_name(td.template) if td.alias is None and td.field_ref is None
           and _parsed_or_none(td.template) is not None else None for td in query.time_dimensions or []]
    aliases = [*declared_aliases(query), *(n for n in old if n is not None)]
    return [*old, *tds, *(_old_metric_name(m, root=root, aliases=aliases) for m in query.metrics or [])]


def entry_renames(
    stored: SlayerQuery, *, current: Optional[SlayerQuery] = None, among: Sequence[Any] = (),
    datasets: Optional[Mapping[str, SlayerDataset]] = None,
) -> Dict[str, str]:
    """Each unnamed entry whose old field name, derived from ``stored``, is not its current one, read from ``current``
    (``stored`` rewritten; entries paired by position) among the stages ``among`` and over ``datasets``: old name →
    current name."""
    out: Dict[str, str] = {}
    n_dims = len(stored.dimensions or [])
    tds = list(stored.time_dimensions or [])
    current_names = read_stage_names(current or stored, among=among, datasets=datasets or {}, data_source=None).entries
    for i, (old, new) in enumerate(zip(_old_names(stored), current_names)):
        if old is None:
            continue
        td = tds[i - n_dims] if n_dims <= i < n_dims + len(tds) else None
        if td is not None and new.endswith(f"__{td.granularity}"):
            old = f"{old}__{td.granularity}"
        if old != new:
            out.setdefault(old, new)
    return {**_pre_quoting_renames(current_names), **out}


def _pre_quoting_renames(names: Sequence[str]) -> Dict[str, str]:
    """Each of ``names`` that SLayer emitted otherwise before quoted names: old name → name, the first one kept."""
    out: Dict[str, str] = {}
    for new in names:
        if (old := pre_quoting_name(new)) != new:
            out.setdefault(old, new)
    return out


def _entry_references(query: SlayerQuery) -> List[Optional[str]]:
    """Each unaliased reference entry's reference (dimensions, time dimensions, metrics; ``None``: other), aligned
    with ``stage_entry_names``."""
    dims = [d.ref.full_name if d.ref is not None and not d.is_computed else None for d in query.dimensions or []]
    tds = [td.field_ref.full_name if td.alias is None and td.field_ref is not None else None
           for td in query.time_dimensions or []]
    metrics = [ref.full_name if m.alias is None and (ref := field_ref_of(m.metric)) is not None else None
               for m in query.metrics or []]
    return [*dims, *tds, *metrics]


def entry_references(
    stored: SlayerQuery, *, current: Optional[SlayerQuery] = None, among: Sequence[Any] = (),
    datasets: Optional[Mapping[str, SlayerDataset]] = None,
) -> Dict[str, str]:
    """Each reference entry's pre-quoting field name → the reference reading that entry, read from ``current``."""
    read = current or stored
    names = read_stage_names(read, among=among, datasets=datasets or {}, data_source=None).entries
    return {old: ref for new, ref in zip(names, _entry_references(read))
            if ref is not None and (old := pre_quoting_name(new)) != new}


def pre_quoting_name(name: str) -> str:
    """The name SLayer emitted for ``name`` before quoted names: each run of characters a regular identifier cannot
    hold as ``_``, a leading digit guarded with ``e_``."""
    old = _OLD_NON_IDENT_RE.sub("_", name)
    return f"e_{old}" if old[:1].isdigit() else old


class StageRenames(BaseModel):
    """A stage's old names → current names, and the names a reference reads by their current meaning."""

    model_config = ConfigDict(frozen=True)

    renames: Dict[str, str]
    current: frozenset[str]
    #: Old names of reference entries → the reference reading the entry, in the stage's own texts.
    references: Dict[str, str] = {}


def _old_reached(name: str, *, renames: StageRenames, quoted: bool) -> Optional[str]:
    """The old name ``name`` reaches (matched as an identifier), unless it reads a current name."""
    if _is_alias(name, declared=renames.current, quoted=quoted):
        return None
    try:
        return match_name(name=name, declared=renames.renames, quoted=quoted)
    except AmbiguousReferenceError:
        return None


def _renamed_to(name: str, *, renames: StageRenames, quoted: bool) -> Optional[str]:
    """The current name of the old name ``name`` reaches, unless it reads a current name."""
    old = _old_reached(name, renames=renames, quoted=quoted)
    return renames.renames[old] if old is not None else None


def _renamed_reference(node: Any, *, written: str, own: StageRenames, stages: Mapping[str, StageRenames],
                       note: Callable[[str, str], None]) -> Optional[str]:
    """``written`` (the reference ``node``) renamed when it names an old name and nothing by its current meaning."""
    if isinstance(node, Ref):
        old = _old_reached(node.name, renames=own, quoted=node.quoted)
        if old is None:
            return None
        new = own.renames[old]
        written_new = own.references.get(old) or (quoted_name(new) if node.quoted else spelled_name(new))
        note(node.name, written_new)
        return written_new
    if not (isinstance(node, DottedRef) and len(node.parts) == 2):
        return None
    try:
        declared = match_name(name=node.parts[0], declared=list(stages), quoted=node.quoted_at(0))
    except AmbiguousReferenceError:
        return None
    stage = stages.get(declared) if declared is not None else None
    if stage is None:
        return None
    leaf = node.parts[1]
    quoted = node.quoted_at(1)
    new = _renamed_to(leaf, renames=stage, quoted=quoted)
    if new is None:
        return None
    note(f"{node.parts[0]}.{leaf}", qualified_reference(node.parts[0], new))
    written_leaf = quoted_name(leaf) if quoted else leaf
    return f"{written[:len(written) - len(written_leaf)]}{quoted_name(new) if quoted else spelled_name(new)}"


def renamed_text(text: str, *, own: StageRenames, stages: Mapping[str, StageRenames], note: Callable[[str, str], None]) -> str:
    """``text`` with each reference naming an old name, and naming nothing by its current meaning, renamed."""
    try:
        parsed, spans = reference_spans(text)
    except ValueError:
        return text
    edits: Dict[Tuple[int, int], str] = {}
    for node, _agg in walk_references(parsed):
        span = spans.get(id(node))
        new = None if span is None else _renamed_reference(node, written=text[span[0]:span[1]], own=own,
                                                           stages=stages, note=note)
        if span is not None and new is not None:
            edits[span] = new
    out = text
    for (start, end), replacement in sorted(edits.items(), reverse=True):
        out = out[:start] + replacement + out[end:]
    return out


def stage_renames(
    stored: SlayerQuery, *, current: Optional[SlayerQuery] = None, among: Sequence[Any] = (), known: Iterable[str] = (),
    datasets: Optional[Mapping[str, SlayerDataset]] = None,
) -> StageRenames:
    """A stage's renames (``entry_renames``) and the names its rewritten form ``current`` reads by current meaning,
    among the stages ``among``."""
    read = current or stored
    names = read_stage_names(read, among=among, datasets=datasets or {}, data_source=None).outputs
    return StageRenames(renames=entry_renames(stored, current=current, among=among, datasets=datasets),
                        current=frozenset([*names, *declared_aliases(read), *known]),
                        references=entry_references(stored, current=current, among=among, datasets=datasets))


_NO_RENAMES = StageRenames(renames={}, current=frozenset())


def _silent(_old: str, _new: str) -> None:
    return None


def own_renames(
    query: SlayerQuery, *, stages: Mapping[str, StageRenames], among: Sequence[Any] = (), known: Iterable[str] = (),
    datasets: Optional[Mapping[str, SlayerDataset]] = None,
) -> StageRenames:
    """``query``'s own renames: its current names read, among the rewritten earlier stages ``among``, once its
    references to earlier stages' old names are renamed."""
    across = _rewritten(query, own=_NO_RENAMES, stages=stages, note=_silent) if stages else None
    return stage_renames(query, current=across, among=among, known=known, datasets=datasets)


def renamed_query(
    query: SlayerQuery, *, stages: Mapping[str, StageRenames], note: Callable[[str, str], None],
    among: Sequence[Any] = (), known: Iterable[str] = (), datasets: Optional[Mapping[str, SlayerDataset]] = None,
    own: Optional[StageRenames] = None,
) -> SlayerQuery:
    """``query`` with each reference to an old derived name — its own entries' or an earlier stage's (``among``,
    rewritten) — renamed."""
    own = own or own_renames(query, stages=stages, among=among, known=known, datasets=datasets)
    if not own.renames and not stages:
        return query
    return _rewritten(query, own=own, stages=stages, note=note)


def _rewritten(
    query: SlayerQuery, *, own: StageRenames, stages: Mapping[str, StageRenames], note: Callable[[str, str], None],
) -> SlayerQuery:
    def text(value: str) -> str:
        return renamed_text(value, own=own, stages=stages, note=note)

    update: Dict[str, Any] = {}
    if query.dimensions:
        update["dimensions"] = [d.model_copy(update={"field": text(d.field)}) for d in query.dimensions]
    if query.time_dimensions:
        update["time_dimensions"] = [td.model_copy(update={"field": text(td.field)}) for td in query.time_dimensions]
    if query.metrics:
        update["metrics"] = [m.model_copy(update={"metric": text(m.metric)}) for m in query.metrics]
    if isinstance(query.filters, str):
        update["filters"] = text(query.filters)
    elif query.filters:
        update["filters"] = [text(c) for c in query.filters]
    if query.order:
        update["order"] = [o.model_copy(update={
            "field": text(o.field), **({"raw_expression": text(o.raw_expression)} if o.raw_expression else {}),
        }) for o in query.order]
    if query.main_time_dimension:
        update["main_time_dimension"] = text(query.main_time_dimension)
    changed = {k: v for k, v in update.items() if v != getattr(query, k)}
    return query.model_copy(update=changed) if changed else query


def renamed_stages(
    queries: Sequence[Any], *, note: Callable[[str, str], None],
    known: Callable[[SlayerQuery], Iterable[str]] = lambda _q: (),
    datasets: Optional[Mapping[str, SlayerDataset]] = None,
) -> List[Any]:
    """``queries`` (one document's stages, in order) with references to old derived names renamed; a later stage's
    old name is the one its stored stage derived, its current name the rewritten stage's."""
    stages: Dict[str, StageRenames] = {}
    out: List[Any] = []
    for query in queries:
        among = [q for q in out if getattr(q, "name", None)]
        if isinstance(query, SlayerQuery):
            rewritten = renamed_query(query, stages=dict(stages), note=note, among=among, known=known(query),
                                      datasets=datasets)
            if query.name:
                stages[query.name] = stage_renames(query, current=rewritten, among=among, datasets=datasets)
            query = rewritten
        out.append(query)
    return out
