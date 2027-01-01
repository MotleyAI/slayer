"""Query-scoped extensions: one overlay step per stage over the datasets it reads, and the static scope its readers share."""

from __future__ import annotations

from collections import Counter
from functools import partial
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Dict, FrozenSet, List, Literal, Optional, Tuple

from pydantic import BaseModel, InstanceOf, ConfigDict, Field

from slayer.core.keys import KeyPath
from slayer.core.enums import JoinType
from slayer.core.errors import (
    Remedy,
    RemedyKind,
    SlayerError,
    AmbiguousRelationshipPathError,
    AmbiguousReferenceError,
    DatasetNotFoundError,
    QueryExtensionError,
    TimeSpineError,
)
from slayer.core.relationship_edges import EdgeMerge
from slayer.core.relationship_walker import OrientedRelationship, resolve_hop, walk
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.names import match_name, qualified_reference
from slayer.core.query import (
    DatasetExtension, FieldRef, JoinedRelation, QueryDimension, QueryMetric, SlayerQuery, TimeDimension,
    declared_aliases, extension_dataset_names, field_ref_of, flat_field_name, reference_field_name, relation_names,
)
from slayer.core.syntax import DateTrunc, drop_root_hop, name_segments, parse_template, text_paths, text_references
from slayer.core.time_spine import TIME_SPINE_DATASET, is_spine
from slayer.engine.population import dimension_routing
from slayer.engine.population.anchors import anchor_route, derived_entry_parts, derived_template_parts, find_anchor
from slayer.engine.statement_loads import statement_load
from slayer.sql.naming import derived_key, name_of_text, with_partition_aliases
from slayer.ir.source_bundle import (
    InnerRestriction,
    ResolvedSourceBundle,
    absorb_inherited,
    follow_sibling_chain,
    overlay_metrics,
    without_inherited,
)

if TYPE_CHECKING:  # pragma: no cover — typing only
    from slayer.storage.base import StorageBackend

__all__ = [
    "EntryKind",
    "EntryNames",
    "FieldKind",
    "QueryScope",
    "apply_query_extensions",
    "declared_names",
    "extend_over_inherited",
    "extension_fields",
    "extension_of",
    "query_field_texts",
    "query_names",
    "query_reference_parts",
    "query_references",
    "query_scopes",
    "resolve_path",
    "respelled",
    "respelled_stages",
    "sibling_host",
    "stage_entry_names",
    "stage_view",
    "with_own_extension",
]

FieldKind = Literal["ref", "expression", "filter"]
_Lookup = Callable[[str, Dict[str, SlayerDataset]], Optional[SlayerDataset]]


def extension_of(query: SlayerQuery, name: str) -> Optional[DatasetExtension]:
    """``query``'s extension of dataset ``name``, if any."""
    return next((e for e in query.extensions or [] if e.dataset == name), None)


def respelled(query: SlayerQuery, *, tiers: Sequence[Iterable[str]]) -> SlayerQuery:
    """``query`` with each dataset name it writes — its source and its extensions' datasets — spelled as the first of
    ``tiers`` that declares it (``slayer.core.names.match_name``); an undeclared name stays
    as written."""
    declared = [list(dict.fromkeys(tier)) for tier in tiers]

    def spell(name: str) -> str:
        found = (match_name(name=name, declared=names, quoted=False) for names in declared)
        return next((f for f in found if f is not None), name)

    def relationships(written: Optional[List[DatasetRelationship]]) -> Optional[List[DatasetRelationship]]:
        if not any(spell(j.to) != j.to for j in written or []):
            return written
        return [j.model_copy(update={"to": spell(j.to)}) for j in written or []]

    def extension(e: DatasetExtension) -> DatasetExtension:
        name, own = spell(e.dataset), relationships(e.relationships)
        return e if name == e.dataset and own is e.relationships else e.model_copy(update={"dataset": name, "relationships": own})

    update: Dict[str, object] = {}
    population = _respelled_population(query.population, spell=spell)
    if population is not query.population:
        update["population"] = population
    extensions = [extension(e) for e in query.extensions or []]
    if any(new is not old for new, old in zip(extensions, query.extensions or [])):
        update["extensions"] = extensions
    return query.model_copy(update=update) if update else query


def _respelled_population(spec: str | JoinedRelation | None, *, spell: Callable[[str], str]
                          ) -> str | JoinedRelation | None:
    """``spec`` with each dataset name spelled by ``spell``; ``spec`` itself when no name changes."""
    if isinstance(spec, JoinedRelation):
        return spec.respelled(spell) if any(spell(n) != n for n in spec.operands()) else spec
    return spell(spec) if spec is not None and spell(spec) != spec else spec


def respelled_stages(
    query: SlayerQuery, named_queries: Mapping[str, SlayerQuery], *, datasets: Iterable[str],
) -> Tuple[SlayerQuery, Dict[str, SlayerQuery]]:
    """``respelled`` per stage: the stages shadow ``datasets``."""
    datasets = list(datasets)

    def one(stage: SlayerQuery) -> SlayerQuery:
        return respelled(stage, tiers=_stage_tiers(stages=named_queries, datasets=datasets))

    return one(query), {name: one(stage) for name, stage in named_queries.items()}


def _stage_tiers(*, stages: Iterable[str], datasets: Iterable[str]) -> List[List[str]]:
    return [list(stages), list(datasets)]


def with_own_extension(dataset: Optional[SlayerDataset], query: SlayerQuery) -> Optional[SlayerDataset]:
    """``dataset`` with the metrics ``query`` extends it with."""
    extension = extension_of(query, dataset.name) if dataset is not None else None
    return overlay_metrics(dataset, extension) if dataset is not None and extension is not None else dataset


def query_field_texts(query: SlayerQuery) -> Iterator[Tuple[FieldKind, str]]:
    """Every reference-bearing text of ``query`` — dimensions, time dimensions, metrics, filters, order — and its kind."""
    yield from _dimension_texts(query)
    for metric in query.metrics or []:
        if metric.metric:
            yield "expression", metric.metric
    for f in query.filter_conditions:
        yield "filter", f
    for item in query.order or []:
        ref = item.ref
        yield ("ref", ref.full_name) if ref is not None else ("expression", item.raw_expression or item.field)


def _dimension_texts(query: SlayerQuery) -> Iterator[Tuple[FieldKind, str]]:
    for dim in query.dimensions or []:
        ref = dim.ref
        yield ("expression", dim.field) if dim.is_computed or ref is None else ("ref", ref.full_name)
    for td in query.time_dimensions or []:
        yield "expression", td.field


def query_reference_parts(query: SlayerQuery) -> List[Tuple[str, ...]]:
    """The dotted parts of every reference ``query_field_texts`` yields, aggregation arguments included."""
    out: List[Tuple[str, ...]] = []
    for kind, text in query_field_texts(query):
        out.extend([name_segments(text)] if kind == "ref" else text_paths(text, root=None))
    return out


def query_references(query: SlayerQuery) -> List[Tuple[Tuple[str, ...], Tuple[bool, ...]]]:
    """``query_reference_parts``, each with its segments' quoted flags."""
    refs = [d.ref for d in query.dimensions or [] if not d.is_computed] + [o.ref for o in query.order or []]
    out = [(r.parts, r.quoted_parts) for r in refs if r is not None]
    for kind, text in query_field_texts(query):
        out.extend(text_references(text) if kind != "ref" else ())
    return out


def extend_datasets(
    query: SlayerQuery, datasets: Mapping[str, SlayerDataset], *, lookup: _Lookup,
    on_conflict: Callable[[ValueError], None], where: Optional[str] = None,
    reserved_names: Sequence[str] = (), stored_edge_names: Optional[Sequence[str]] = None,
) -> Tuple[Dict[str, SlayerDataset], List[InnerRestriction]]:
    """``datasets`` as ``query`` extends them, and its INNER joins' population filters.

    ``lookup`` resolves a dataset an extension names (``None`` skips it); ``on_conflict`` sees each conflicting relationship.
    """
    out = dict(datasets)
    for extension in query.extensions or []:
        dataset = lookup(extension.dataset, out)
        if dataset is not None:
            out[dataset.name] = overlay_metrics(dataset, extension)
    merge = EdgeMerge(datasets=out, reserved_names=reserved_names, stored_edge_names=stored_edge_names)
    inner = [
        (extension.dataset, relationship)
        for extension in query.extensions or [] if extension.dataset in merge.datasets
        for relationship in extension.relationships or []
        if _merged(declaring=extension.dataset, relationship=relationship, merge=merge, lookup=lookup, on_conflict=on_conflict)
        and relationship.join_type is JoinType.INNER
    ]
    # Tokens come from the final graph: a later declaration may name an edge an earlier one created.
    final = EdgeMerge(datasets=merge.datasets)
    return merge.datasets, [_restriction(declaring=d, relationship=j, merge=final, where=where) for d, j in inner]


def extend_over_inherited(
    query: SlayerQuery, datasets: Mapping[str, SlayerDataset], *, lookup: _Lookup,
    on_conflict: Callable[[ValueError], None], where: Optional[str] = None,
    reserved_names: Sequence[str] = (), stored_edge_names: Optional[Sequence[str]] = None,
) -> Tuple[Dict[str, SlayerDataset], List[InnerRestriction]]:
    """``extend_datasets`` with inherited edges sitting out the merge, then yielding to what the extensions declared."""
    stripped = {n: without_inherited(m) for n, m in datasets.items()}
    out, restrictions = extend_datasets(
        query, {n: m for n, (m, _) in stripped.items()}, lookup=lookup, on_conflict=on_conflict, where=where,
        reserved_names=reserved_names, stored_edge_names=stored_edge_names)
    if not any(inherited for _, inherited in stripped.values()):
        return out, restrictions
    return absorb_inherited({
        n: m.model_copy(update={"relationships": [*m.relationships, *stripped[n][1]]})
        if n in stripped and stripped[n][1] else m
        for n, m in out.items()
    }), restrictions


def _merged(
    *, declaring: str, relationship: DatasetRelationship, merge: EdgeMerge, lookup: _Lookup, on_conflict: Callable[[ValueError], None],
) -> bool:
    """Merge one extension relationship into ``merge``; whether it merged."""
    if relationship.to not in merge.datasets and lookup(relationship.to, merge.datasets) is None:
        return False
    try:
        merge.add(declaring=declaring, relationship=relationship)
    except ValueError as exc:  # QueryExtensionError included
        on_conflict(exc)
        return False
    return True


def _restriction(*, declaring: str, relationship: DatasetRelationship, merge: EdgeMerge, where: Optional[str]) -> InnerRestriction:
    """The population filter of the INNER ``relationship``, read off the merged graph it already belongs to."""
    merged = merge.add(declaring=declaring, relationship=relationship)
    source, target = merge.datasets[declaring], merge.datasets[relationship.to]
    label = f"INNER join from {source.spelling!r} to {target.spelling!r}" + (f" in {where}" if where else "")
    return InnerRestriction(dataset=source.spelling, token=merged.token,
                            key=_matched_key(merged.edge.column_pairs, target=target, label=label), label=label)


def _matched_key(pairs: Sequence[Tuple[str, str]], *, target: SlayerDataset, label: str) -> str:
    """A target field never NULL on a matched row: a pair's, else the target's primary key's."""
    if pairs:
        return pairs[0][1]
    if target.primary_key:
        return target.primary_key[0]
    raise QueryExtensionError(f"The {label} has no key pair, and {target.spelling!r} has no primary key to tell a "
                              f"matched row; add a key pair or a primary key.")


def _flag(quoted: Sequence[bool], i: int) -> bool:
    return i < len(quoted) and quoted[i]


def resolve_path(
    hops: Sequence[str], *, root: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
    quoted: Sequence[bool] = (),
) -> Optional[Tuple[KeyPath, List[OrientedRelationship]]]:
    """``hops`` from ``root`` as the binder resolves them — its own qualifier dropped, walked, a lone unmatched hop
    short-form routed — with the edges walked; ``None`` when unresolvable or ambiguous. A hop flagged in ``quoted``
    matches only its exact spelling."""
    written = tuple(hops)
    own = drop_root_hop(written, root.spelling, head_quoted=_flag(quoted, 0))
    quoted = tuple(quoted[len(written) - len(own):])
    path: KeyPath = tuple(own)
    try:
        chain = walk(root=root, path=own, datasets_by_name=datasets_by_name, quoted=quoted, judge_revisits=False)
        if chain is None and len(own) == 1 and resolve_hop(
                current=root, token=own[0], datasets_by_name=datasets_by_name, quoted=_flag(quoted, 0)) is None:
            route = dimension_routing.short_form_route_or_none(
                root=root, target_dataset=own[0], datasets_by_name=datasets_by_name)
            path = tuple(route or ())
            chain = walk(root=root, path=(), via=path, datasets_by_name=datasets_by_name,
                         judge_revisits=False) if route else None
    except AmbiguousRelationshipPathError:
        return None
    return (path, chain) if chain is not None else None


def resolve_anchored_path(
    hops: Sequence[str], *, reader: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
    quoted: Sequence[bool] = (),
) -> Optional[Tuple[KeyPath, List[OrientedRelationship]]]:
    """A query reference's ``hops`` from ``reader`` as the binder resolves them — the first an anchor reached by the
    shared anchor resolver, the rest an explicit route — with the edges walked; ``None`` when refused. A hop flagged
    in ``quoted`` matches only its exact spelling."""
    if not hops:
        return (), []
    universe = {**datasets_by_name, reader.name: reader}
    try:
        anchor = find_anchor(hops[0], quoted=_flag(quoted, 0), reader=reader, datasets_by_name=universe)
        if anchor is None:
            return None
        route = anchor_route(reader=reader, anchor=anchor, datasets_by_name=universe, rest=hops[1:]).route
        path = (*route, *hops[1:])
        chain = walk(root=reader, path=hops[1:], via=route, datasets_by_name=universe,
                     quoted=tuple(_flag(quoted, i) for i in range(1, len(hops))), judge_revisits=False)
    except SlayerError:
        return None
    return (path, chain) if chain is not None else None


class QueryScope(BaseModel):
    """One query object's datasets as the engine resolves them, for the static readers (decision 18).

    Built with ``model_construct``: its datasets are already validated, and a sibling stage's host has no source.
    """

    model_config = ConfigDict(arbitrary_types_allowed=True, frozen=True)

    data_source: str
    # The query's source as bound; ``None`` when inferred.
    host: Optional[InstanceOf[SlayerDataset]] = None
    # The stored dataset a sibling stage's chain ends on (``None``: unresolved); ``""`` keys the host's own.
    bases: Dict[str, Optional[str]] = Field(default_factory=dict)
    datasets: Dict[str, InstanceOf[SlayerDataset]] = Field(default_factory=dict)
    # Each INNER extension join's population filter reference from the host: hops, edge token, target key.
    inner_refs: Tuple[Tuple[str, ...], ...] = ()
    # Stored dataset names a sibling stage stands in for.
    shadowed: FrozenSet[str] = frozenset()
    # The query object with its extension dataset names respelled (``respelled``).
    query: Optional[InstanceOf[SlayerQuery]] = None

    @property
    def siblings(self) -> FrozenSet[str]:
        return frozenset(n for n in self.bases if n)

    @property
    def base(self) -> Optional[str]:
        return self.bases.get("")

    def resolve(self, hops: Sequence[str], *, root: Optional[SlayerDataset] = None, quoted: Sequence[bool] = ()):
        """``resolve_path`` over this scope, from ``root`` (default: the host)."""
        start = root if root is not None else self.host
        return None if start is None else resolve_path(hops, root=start, datasets_by_name=self.datasets, quoted=quoted)

    def resolve_reference(self, hops: Sequence[str], *, quoted: Sequence[bool] = ()):
        """``resolve_anchored_path`` of the query's own reference ``hops`` from the host."""
        return None if self.host is None else resolve_anchored_path(
            hops, reader=self.host, datasets_by_name=self.datasets, quoted=quoted)


def query_scopes(
    queries: Sequence[SlayerQuery], *, datasets_by_ds: Mapping[str, Mapping[str, SlayerDataset]],
    data_source: Optional[str],
) -> List[List[QueryScope]]:
    """Per query of a query list (the root last), its scope in each datasource it may read (lenient: conflicts skip)."""
    staged = _respelled_leniently(queries, stored={})
    named = {q.name: q for q in staged[:-1] if q.name}
    respelled_by_ds: Dict[str, List[SlayerQuery]] = {}

    def scope(index: int, ds: str) -> QueryScope:
        stored = datasets_by_ds.get(ds, {})
        if ds not in respelled_by_ds:
            respelled_by_ds[ds] = _respelled_leniently(staged, stored=stored)
        stages = respelled_by_ds[ds]
        own = {q.name: q for q in stages[:-1] if q.name}
        return _scope(stages[index], data_source=ds, named=own, stored=stored)

    return [
        [scope(i, ds) for ds in _data_sources(query, named=named, datasets_by_ds=datasets_by_ds, data_source=data_source)]
        for i, query in enumerate(staged)
    ]


def _respelled_leniently(queries: Sequence[SlayerQuery], *, stored: Mapping[str, SlayerDataset]) -> List[SlayerQuery]:
    """``respelled_stages`` over ``stored``; an ambiguous name stays as written (the engine refuses it)."""
    stages = [q.name for q in queries[:-1] if q.name]
    out: List[SlayerQuery] = []
    for query in queries:
        try:
            out.append(respelled(query, tiers=_stage_tiers(stages=stages, datasets=stored)))
        except AmbiguousReferenceError:
            out.append(query)
    return out


def _chain_base(spec, *, named: Mapping[str, SlayerQuery]) -> Tuple[bool, Optional[str]]:
    """``(resolved, base name)`` of a sibling chain; a cycle does not resolve."""
    try:
        return True, follow_sibling_chain(spec=spec, named_queries=dict(named))
    except ValueError:
        return False, None


def _stored_base(spec, *, named: Mapping[str, SlayerQuery]) -> Optional[str]:
    """The stored dataset a sibling chain ends on; ``None`` for a cycle."""
    resolved, base = _chain_base(spec, named=named)
    return base if resolved else None


def _chain(query: SlayerQuery, *, named: Mapping[str, SlayerQuery]) -> Iterator[SlayerQuery]:
    """``query`` and the sibling stages its source chain passes through."""
    seen: set = set()
    current: Optional[SlayerQuery] = query
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        yield current
        spec = current.population
        current = named.get(spec) if isinstance(spec, str) else None


def _data_sources(
    query: SlayerQuery, *, named: Mapping[str, SlayerQuery], datasets_by_ds: Mapping[str, Mapping[str, SlayerDataset]],
    data_source: Optional[str],
) -> List[str]:
    """The datasources ``query`` may read: ``data_source`` when it holds a dataset the query's chain names, else every
    datasource that does."""
    resolved, base = _chain_base(query.population, named=named)
    if not resolved:
        return [data_source] if data_source is not None else []
    names = {base} if base is not None else {
        n for q in _chain(query, named=named)
        for n in [*extension_dataset_names(q), *(p[0] for p in query_reference_parts(q) if len(p) > 1)]
    }
    folded = {n.casefold() for n in names}

    def holds(datasets: Mapping[str, SlayerDataset]) -> bool:
        return any(m.casefold() in folded for m in datasets)

    if data_source is not None and (not names or holds(datasets_by_ds.get(data_source, {}))):
        return [data_source]
    holders = sorted(ds for ds, ds_datasets in datasets_by_ds.items() if holds(ds_datasets))
    return holders or ([data_source] if data_source is not None else [])


def stage_view(
    query: SlayerQuery, *, stored: Mapping[str, SlayerDataset], hosts: Mapping[str, SlayerDataset],
) -> Tuple[Dict[str, SlayerDataset], List[InnerRestriction]]:
    """``stored`` with the sibling stages' ``hosts`` standing in and ``query``'s extensions applied as binding applies
    them (lenient: conflicts skip)."""
    return extend_over_inherited(
        query, {**stored, **hosts}, lookup=lambda name, universe: universe.get(name), on_conflict=lambda _exc: None)


def _scope(
    query: SlayerQuery, *, data_source: str, named: Mapping[str, SlayerQuery], stored: Mapping[str, SlayerDataset],
) -> QueryScope:
    siblings = [n for n in named if n != query.name]
    spec = query.population if isinstance(query.population, str) else None
    host_name = spec if _chain_base(spec, named=named)[0] else None
    datasets, restrictions = stage_view(
        query, stored=stored, hosts={n: sibling_host(n, query=query, data_source=data_source) for n in siblings})
    host = datasets.get(host_name) if host_name is not None else None
    bases = {"": _stored_base(spec, named=named), **{n: _stored_base(n, named=named) for n in siblings}}
    return QueryScope.model_construct(
        data_source=data_source, host=host, bases=bases, datasets=datasets, shadowed=frozenset(siblings),
        query=query,
        inner_refs=tuple(r.parts for r in restrictions),
    )


def extension_fields(name: str, *, query: SlayerQuery) -> List[str]:
    """The output fields of sibling stage ``name`` that ``query``'s extension relationships name, on either side."""
    return list(dict.fromkeys(
        pair[0 if e.dataset == name else 1]
        for e in query.extensions or [] for j in e.relationships or [] if name in (e.dataset, j.to)
        for pair in j.column_pairs
    ))


def sibling_host(name: str, *, query: SlayerQuery, data_source: str) -> SlayerDataset:
    """Sibling stage ``name`` as ``query``'s names read it: the output fields its extension relationships name."""
    return SlayerDataset.model_construct(
        name=name, data_source=data_source, fields=[DatasetField(name=k) for k in extension_fields(name, query=query)])


EntryKind = Literal["dimension", "time_dimension", "metric"]


class EntryNames(BaseModel):
    """The names one entry of a query declares, read statically (queries/references › A bare name is a metric)."""

    model_config = ConfigDict(frozen=True)

    kind: EntryKind
    index: int
    #: The text the entry binds.
    text: str
    #: Its alias, else an unnamed computed entry's derived name.
    explicit: Optional[str] = None
    #: Its result keys when derived rather than spelled as the reference it reads.
    keys: Tuple[str, ...] = ()
    #: Each root-relative short form of a derived key, with that key spelled as a reference.
    short_forms: Tuple[Tuple[str, str], ...] = ()
    #: ``explicit`` is the entry's alias, one exact name, rather than a derived name spelled as a reference.
    aliased: bool = False

    @property
    def names(self) -> Tuple[str, ...]:
        return (*((self.explicit,) if self.explicit is not None else ()), *self.keys)

    @property
    def segments(self) -> Tuple[Tuple[str, ...], ...]:
        """Each of ``names`` as the segments a reference reads: the alias one name, a derived name read back."""
        keys = tuple(map(name_segments, self.keys))
        if self.explicit is None:
            return keys
        return ((self.explicit,) if self.aliased else name_segments(self.explicit), *keys)


def query_names(query: Any, *, root: Optional[str] = None,
                datasets: Optional[Mapping[str, SlayerDataset]] = None) -> List[EntryNames]:
    """The names each entry of ``query`` (a query or refinement read under ``root``, else its population) declares, in
    declaration order: dimensions, time dimensions, metrics; a derived one named as the binder names it."""
    namer = _EntryNamer(query, root=root, datasets=datasets)
    dims = [_dimension_entry_names(i, d, derived=namer.dimension(d)) for i, d in enumerate(namer.dims)]
    tds = _time_dimension_entry_names(namer.tds, derived=namer.time_dimensions(), dims=namer.dims)
    metrics = [_metric_entry_names(i, m, derived=namer.metric(m)) for i, m in enumerate(namer.metrics)]
    return [*dims, *tds, *metrics]


Derived = Optional[Tuple[str, str]]


def _written_source(td: TimeDimension, *, dims: Sequence[QueryDimension], tds: Sequence[TimeDimension],
                    derived: Derived) -> Tuple[str, str]:
    """What a time dimension buckets, its alias reads written out: a reference's spelling, else its formula."""
    written = written_out(td, dimensions=dims, time_dimensions=tds)
    twin = written_twin(td, written=written)
    if written is not None and twin is None and derived is not None:
        return "expr", derived[0]
    ref = (twin or td).field_ref
    return ("ref", qualified_reference(*ref.parts)) if ref is not None else ("expr", td.template)


def _dimension_entry_names(i: int, d: QueryDimension, *, derived: Derived) -> EntryNames:
    key, name = derived if derived is not None else (None, None)
    return EntryNames(kind="dimension", index=i, text=d.field, explicit=d.alias or name,
                      keys=(key,) if key is not None and key != name else (), aliased=d.alias is not None)


def _time_dimension_entry_names(tds: Sequence[TimeDimension], *, derived: Sequence[Derived],
                                dims: Sequence[QueryDimension]) -> List[EntryNames]:
    """Each time dimension's names; an unaliased one whose source another shares also its granularity-suffixed key."""
    sources = [_written_source(td, dims=dims, tds=tds, derived=d) for td, d in zip(tds, derived)]
    shared = Counter(sources)
    out: List[EntryNames] = []
    for i, (td, source, named) in enumerate(zip(tds, sources, derived)):
        key, name = named if named is not None else (None, None)
        own = (key,) if key is not None and key != name else ()
        base = key if key is not None else source[1]
        suffixed = (f"{base}.{td.granularity}",) if td.alias is None and shared[source] > 1 else ()
        out.append(EntryNames(kind="time_dimension", index=i, text=td.field, explicit=td.alias or name,
                              keys=(*own, *suffixed), aliased=td.alias is not None))
    return out


def _metric_entry_names(i: int, m: QueryMetric, *, derived: Derived) -> EntryNames:
    key, name = derived if derived is not None else (None, None)
    return EntryNames(kind="metric", index=i, text=m.metric, explicit=m.alias or name,
                      keys=(key,) if key is not None and key != name else (), short_forms=_short_forms(key, name),
                      aliased=m.alias is not None)


def _short_forms(key: Optional[str], name: Optional[str]) -> Tuple[Tuple[str, str], ...]:
    """``count``, the pre-2.0 spelling of a root-qualified row count's key ``P._count``, with that key."""
    forms: List[Tuple[str, str]] = []
    if key is not None and name == "_count" and name != key:
        forms.append(("count", qualified_reference(*name_segments(key)[:-1], name)))
    return tuple(forms)


class WrittenOut(BaseModel):
    """An alias-reading time dimension's field written out: the definition parsed, and as written when it is one
    entry's whole field."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    parsed: Any
    text: Optional[str] = None


def written_out(td: TimeDimension, *, dimensions: Sequence[QueryDimension],
                time_dimensions: Sequence[TimeDimension]) -> Optional[WrittenOut]:
    """An unaliased time dimension whose whole field names a dimension's or another time dimension's alias: that
    entry's definition in place of the name, through chains of such names; else ``None``."""
    if td.alias is not None:
        return None
    dims = {d.alias: d for d in dimensions if d.alias is not None}
    tds = {t.alias: t for t in time_dimensions if t.alias is not None and t is not td}
    return _alias_definition(td.field, dims=dims, tds=tds, seen=frozenset())


def _alias_definition(
    text: str, *, dims: Mapping[str, QueryDimension], tds: Mapping[str, TimeDimension], seen: FrozenSet[str],
) -> Optional[WrittenOut]:
    ref = field_ref_of(text)
    if ref is None or ref.path:
        return None
    try:
        name = match_name(name=ref.name, declared=[*dims, *tds], quoted=bool(ref.quoted and ref.quoted[-1]))
    except AmbiguousReferenceError:  # refused where it binds
        return None
    if name is None or name in seen:
        return None
    if name in dims:
        d = dims[name]
        return _alias_definition(d.field, dims=dims, tds=tds, seen=seen | {name}) or WrittenOut(
            parsed=parse_template(d.template), text=d.field)
    t = tds[name]
    inner = _alias_definition(t.field, dims=dims, tds=tds, seen=seen | {name})
    value = inner.parsed if inner is not None else parse_template(t.template)
    return WrittenOut(parsed=DateTrunc(unit=str(t.granularity), value=value))


def written_twin(td: TimeDimension, *, written: Optional[WrittenOut]) -> Optional[TimeDimension]:
    """``td`` with ``written`` in place of its field when that is a reference as written, else ``None``."""
    if written is None or written.text is None or field_ref_of(written.text) is None:
        return None
    return td.model_copy(update={"field": written.text})


def entry_naming_aliases(
    query: Any, *, root: Optional[str] = None, datasets: Optional[Mapping[str, SlayerDataset]] = None,
) -> Dict[Tuple[str, int], Dict[str, object]]:
    """Per entry ``(kind, index)``, the named formulas an unnamed entry's derived name reads them by."""
    namer = _EntryNamer(query, root=root, datasets=datasets)
    for d in namer.dims:
        namer.dimension(d)
    namer.time_dimensions()
    for m in namer.metrics:
        namer.metric(m)
    return namer.seen


class _EntryNamer:
    """Names a query's unnamed entries in declaration order, as the binder names them: a dimension reads the computed
    dimensions before it, a time dimension every computed dimension, a metric those and every uniquely named time
    dimension; ``seen`` records each entry's view."""

    def __init__(self, query: Any, *, root: Optional[str], datasets: Optional[Mapping[str, SlayerDataset]]) -> None:
        self.root = root or getattr(query, "population_name", None)
        self.datasets: Mapping[str, SlayerDataset] = datasets or {}
        self.reader = self.datasets.get(self.root) if self.root is not None else None
        self.dims = list(getattr(query, "dimensions", None) or [])
        self.tds = list(getattr(query, "time_dimensions", None) or [])
        self.metrics = list(getattr(query, "metrics", None) or [])
        self.aliases: Dict[str, object] = {}
        self.seen: Dict[Tuple[str, int], Dict[str, object]] = {}

    def derive(self, template: str) -> Tuple[str, str]:
        """``(key, name)``: an unnamed entry's derived key, and that key read from the root."""
        try:
            prefix, name = derived_template_parts(template, reader=self.reader, datasets_by_name=self.datasets,
                                                  aliases=self.aliases)
        except ValueError:  # an unparseable text is reported where it binds
            prefix, name = (), name_of_text(template)
        key = derived_key(prefix=prefix, name=name)
        return key, _root_relative(key, root=self.root)

    def dimension(self, d: QueryDimension) -> Derived:
        self.seen[("dimension", len([k for k in self.seen if k[0] == "dimension"]))] = dict(self.aliases)
        derived = self.derive(d.template) if d.alias is None and d.ref is None else None
        name = d.alias or (derived[1] if derived is not None else None)
        if name is not None and d.is_computed:
            _named_alias(self.aliases, name=name, text=_alias_text(d.template))
        return derived

    def derive_parsed(self, parsed: Any) -> Tuple[str, str]:
        """``derive`` of a parsed formula."""
        prefix, name = derived_entry_parts(parsed, reader=self.reader, datasets_by_name=self.datasets,
                                           aliases=self.aliases)
        key = derived_key(prefix=prefix, name=name)
        return key, _root_relative(key, root=self.root)

    def time_dimensions(self) -> List[Derived]:
        out: List[Derived] = []
        for i, td in enumerate(self.tds):
            self.seen[("time_dimension", i)] = dict(self.aliases)
            written = written_out(td, dimensions=self.dims, time_dimensions=self.tds)
            if written is not None and written_twin(td, written=written) is None:
                out.append(self.derive_parsed(written.parsed))
                continue
            out.append(self.derive(td.template) if td.alias is None and td.field_ref is None else None)
        names = [td.alias or (d[1] if d is not None else None) for td, d in zip(self.tds, out)]
        counts = Counter(n for n in names if n)
        for td, name in zip(self.tds, names):
            if name and counts[name] == 1 and (text := _alias_text(td.template, str(td.granularity))) is not None:
                self.aliases[name] = text
        return out

    def metric(self, m: QueryMetric) -> Derived:
        self.seen[("metric", len([k for k in self.seen if k[0] == "metric"]))] = dict(self.aliases)
        return self.derive(m.template) if m.alias is None and field_ref_of(m.metric) is None else None


def _root_relative(key: str, *, root: Optional[str]) -> str:
    """``key`` with its ``root`` qualifier dropped."""
    segments = name_segments(key)
    return qualified_reference(*segments[1:]) if root and len(segments) > 1 and segments[0] == root else key


async def naming_datasets(storage: StorageBackend, *, data_sources: Iterable[str]) -> Dict[str, SlayerDataset]:
    """The datasets of ``data_sources`` by name (the first datasource's on a clash), for reading stage output names
    from their anchors; unloadable ones skipped."""
    out: Dict[str, SlayerDataset] = {}
    for ds in sorted(data_sources):
        found, _unloaded = await statement_load(storage=storage, data_source=ds)
        for dataset in found:
            out.setdefault(dataset.name, dataset)
    return out


#: A reference's parts in the spelling its targets declare (``None``: as written).
Respell = Optional[Callable[[FieldRef], Tuple[str, ...]]]


def stage_entry_names(
    query: SlayerQuery, *, datasets: Optional[Mapping[str, SlayerDataset]], respell: Respell,
) -> List[str]:
    """Each entry's output column name (dimensions, time dimensions, metrics), read statically: references read from
    their anchors wherever ``datasets`` holds the stage's population, ``respell`` giving them their declared
    spelling."""
    root = query.population_name
    relations = relation_names(query.population)
    by_name: Mapping[str, SlayerDataset] = datasets or {}
    reader = by_name.get(root) if root is not None else None
    aliases: Dict[str, object] = {}

    derived = partial(_derived_field_name, relations=relations, reader=reader, datasets_by_name=by_name,
                      aliases=aliases)
    names: List[str] = []
    for d in query.dimensions or []:
        name = d.alias or reference_field_name(d.field, relations=relations, respell=respell) or derived(d.template)
        _named_alias(aliases, name=name, text=_alias_text(d.template) if d.is_computed else None)
        names.append(name)
    td_names = _time_dimension_field_names(
        query.time_dimensions or [], dims=query.dimensions or [], relations=relations, derived=derived,
        derived_parsed=partial(_derived_parsed_field_name, relations=relations, reader=reader,
                               datasets_by_name=by_name, aliases=aliases),
        respell=respell)
    _named_time_dimensions(aliases, tds=query.time_dimensions or [], names=td_names)
    names.extend(td_names)
    names.extend(m.alias or reference_field_name(m.metric, relations=relations, respell=respell) or derived(m.template)
                 for m in query.metrics or [])
    return names


def _named_time_dimensions(aliases: Dict[str, object], *, tds: Sequence[TimeDimension], names: Sequence[str]) -> None:
    """Record each aliased or expression time dimension's bucket under its field name."""
    for td, name in zip(tds, names):
        named = td.alias is not None or td.field_ref is None
        _named_alias(aliases, name=name, text=_alias_text(td.template, str(td.granularity)) if named else None)


def declared_names(*sources: Any, datasets: Optional[Mapping[str, SlayerDataset]] = None) -> List[str]:
    """The names the entries of ``sources`` (queries, refinements) declare: their aliases and each unaliased computed
    dimension's derived name, as a bare reference reads it."""
    by_name: Mapping[str, SlayerDataset] = datasets or {}
    return [*declared_aliases(*sources), *(n for s in sources for n in _derived_dimension_names(s, datasets=by_name))]


def _derived_dimension_names(source: Any, *, datasets: Mapping[str, SlayerDataset]) -> List[str]:
    """Each unaliased computed dimension's derived name in ``source``, its earlier dimensions' aliases expanded."""
    root = getattr(source, "population_name", None)
    reader = datasets.get(root) if root is not None else None
    aliases: Dict[str, object] = {}
    names: List[str] = []
    for d in source.dimensions or []:
        name = d.alias
        if name is None and d.ref is None:
            name = unaliased_dimension_name(d.template, reader=reader, datasets_by_name=datasets, aliases=aliases)
            names.append(name)
        if name is not None:
            _named_alias(aliases, name=name, text=_alias_text(d.template) if d.is_computed else None)
    return names


def unaliased_dimension_name(
    template: str, *, reader: Optional[SlayerDataset] = None,
    datasets_by_name: Optional[Mapping[str, SlayerDataset]] = None, aliases: Optional[Mapping[str, object]] = None,
) -> str:
    """An unaliased computed dimension's derived name, as a bare reference reads it."""
    try:
        _prefix, derived = derived_template_parts(template, reader=reader, datasets_by_name=datasets_by_name or {},
                                                  aliases=aliases)
    except ValueError:  # an unparseable text is reported where it binds
        derived = name_of_text(template)
    return derived_key(prefix=(), name=derived)


def _named_alias(aliases: Dict[str, object], *, name: str, text: Optional[object]) -> None:
    """Record ``name`` as naming ``text``, the aliases already recorded in ``text`` spelled by what they name."""
    if text is not None:
        aliases[name] = with_partition_aliases(text, aliases)


def _derived_field_name(
    template: str, *, relations: Sequence[str], reader: Optional[SlayerDataset],
    datasets_by_name: Mapping[str, SlayerDataset], aliases: Mapping[str, object],
) -> str:
    """An unnamed entry's field name: its derived key, relation qualifier dropped, flattened."""
    try:
        prefix, name = derived_template_parts(template, reader=reader, datasets_by_name=datasets_by_name,
                                              aliases=aliases)
    except ValueError:  # an unparseable text is reported where it binds
        prefix, name = (), name_of_text(template)
    return flat_field_name(list(name_segments(derived_key(prefix=prefix, name=name))), relations=relations)


def _derived_parsed_field_name(
    parsed: Any, *, relations: Sequence[str], reader: Optional[SlayerDataset],
    datasets_by_name: Mapping[str, SlayerDataset], aliases: Mapping[str, object],
) -> str:
    """``_derived_field_name`` of a parsed formula."""
    prefix, name = derived_entry_parts(parsed, reader=reader, datasets_by_name=datasets_by_name, aliases=aliases)
    return flat_field_name(list(name_segments(derived_key(prefix=prefix, name=name))), relations=relations)


def _alias_text(template: str, granularity: Optional[str] = None) -> Optional[object]:
    """A named entry's formula as a ``partition_by=`` naming it reads it (a time dimension's: its bucket)."""
    try:
        parsed = parse_template(template)
    except ValueError:
        return None
    return parsed if granularity is None else DateTrunc(unit=granularity, value=parsed)


def _time_dimension_field_names(
    tds: Sequence[TimeDimension], *, dims: Sequence[QueryDimension], relations: Sequence[str],
    derived: Callable[[str], str], derived_parsed: Callable[[Any], str], respell: Respell,
) -> List[str]:
    """Time-dimension field names, an alias read written out; an unaliased one whose source another one shares takes
    its granularity suffix."""
    sources: List[Tuple[str, str]] = []
    for td in tds:
        written = written_out(td, dimensions=dims, time_dimensions=tds)
        twin = written_twin(td, written=written)
        if written is not None and twin is None:
            sources.append(("written", derived_parsed(written.parsed)))
        elif f := reference_field_name((twin or td).field, relations=relations, respell=respell):
            sources.append(("ref", f))
        else:
            sources.append(("expr", td.template))
    shared = Counter(sources)
    out: List[str] = []
    for td, source in zip(tds, sources):
        base = td.alias or (derived(td.template) if source[0] == "expr" else source[1])
        out.append(f"{base}__{td.granularity}" if td.alias is None and shared[source] > 1 else base)
    return out


def _extended(
    name: str, *, datasets: Dict[str, SlayerDataset], bundle: ResolvedSourceBundle, where: Optional[str],
) -> SlayerDataset:
    dataset = datasets.get(name)
    if name == TIME_SPINE_DATASET or (dataset is not None and is_spine(dataset)):
        raise TimeSpineError(
            summary=f"{TIME_SPINE_DATASET!r} cannot be extended.",
            remedies=[Remedy(kind=RemedyKind.SPINE_EXTEND)],
        )
    if dataset is not None:
        return dataset
    failure = bundle.splice_failures.get(name)
    if failure is not None:
        raise failure
    raise DatasetNotFoundError(name, context=f"An extension of {where}" if where else None)


def _reserved_names(datasets: Dict[str, SlayerDataset], bundle: ResolvedSourceBundle) -> List[str]:
    return [
        *bundle.datasource_dataset_names, *(m.name for m in datasets.values() if m.explicit_spelling is None),
        *(m.explicit_spelling for m in datasets.values() if m.explicit_spelling is not None),
        *(d.name for d in bundle.stage_displays.values()),
    ]


def apply_query_extensions(
    *, query: SlayerQuery, bundle: ResolvedSourceBundle,
) -> ResolvedSourceBundle:
    """``query``'s extensions applied to the stage's datasets: metrics overlaid, relationships merged into the relationship graph,
    each INNER join recorded as a population filter, and each dataset of its ``row_filters`` filtered by them."""
    bundle = _with_row_filters(bundle, filters=query.row_filters)
    if not query.extensions:
        return bundle
    display = bundle.stage_displays.get(query.name) if query.name else None
    where = display.label if display is not None else None
    universe = _universe(bundle)

    def conflict(exc: ValueError) -> None:
        if isinstance(exc, QueryExtensionError):
            raise QueryExtensionError(f"{where}: {exc}" if where else str(exc)) from exc
        raise exc

    datasets, restrictions = extend_over_inherited(
        query, universe, where=where, on_conflict=conflict,
        lookup=lambda name, datasets_in: _extended(name, datasets=datasets_in, bundle=bundle, where=where),
        reserved_names=_reserved_names(universe, bundle),
        stored_edge_names=[
            *bundle.datasource_edge_names,
            *(j.name for m in universe.values() for j in m.relationships
              if j.name and not j.query_local and j.inherited_from is None),
        ],
    )
    source = datasets[bundle.population.name] if bundle.population is not None else None
    return bundle.model_copy(update={
        "population": source,
        "referenced_datasets": [datasets.get(m.name, m) for m in bundle.referenced_datasets],
        "inner_restrictions": (*bundle.inner_restrictions, *restrictions),
    })


def _with_row_filters(bundle: ResolvedSourceBundle, *, filters: Mapping[str, Sequence[str]]) -> ResolvedSourceBundle:
    """``bundle`` with each dataset ``filters`` names reading under its row filters, beside its own."""
    if not filters:
        return bundle

    def filtered(dataset: SlayerDataset) -> SlayerDataset:
        extra = [f for f in filters.get(dataset.name, ()) if f not in dataset.filters]
        return dataset.model_copy(update={"filters": [*dataset.filters, *extra]}) if extra else dataset

    population = bundle.population
    return bundle.model_copy(update={
        "population": filtered(population) if population is not None else None,
        "referenced_datasets": [filtered(m) for m in bundle.referenced_datasets],
    })


def _universe(bundle: ResolvedSourceBundle) -> Dict[str, SlayerDataset]:
    out: Dict[str, SlayerDataset] = {}
    if bundle.population is not None:
        out[bundle.population.name] = bundle.population
    for dataset in bundle.referenced_datasets:
        out.setdefault(dataset.name, dataset)
    return out

