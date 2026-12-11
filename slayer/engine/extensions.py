"""Query-scoped extensions: one overlay step per stage over the datasets it reads, and the static scope its readers share."""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from typing import Dict, FrozenSet, List, Literal, Optional, Tuple

from pydantic import BaseModel, InstanceOf, ConfigDict, Field

from slayer.core.enums import JoinType
from slayer.core.errors import (
    SlayerError,
    AmbiguousRelationshipPathError,
    AmbiguousReferenceError,
    CircularRelationshipPathError,
    DatasetNotFoundError,
    QueryExtensionError,
    TimeSpineError,
)
from slayer.core.relationship_edges import EdgeMerge
from slayer.core.relationship_walker import OrientedRelationship, resolve_hop, walk
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.names import match_name, qualified_reference
from slayer.core.query import (
    DatasetExtension, JoinedRelation, QueryDimension, QueryMetric, SlayerQuery, TimeDimension, computed_dimension_name,
    extension_dataset_names, field_ref_of,
)
from slayer.core.refs import auto_name_from_expression
from slayer.core.syntax import (
    AggCall, DottedRef, ParsedExpr, Ref, StarSource, drop_root_hop, legacy_result_name_seed, map_refs, parse_expr,
    text_paths, text_references, walk_references,
)
from slayer.core.time_spine import TIME_SPINE_DATASET, is_spine
from slayer.engine.population import dimension_routing
from slayer.engine.population.anchors import anchor_route, find_anchor
from slayer.ir.source_bundle import (
    InnerRestriction,
    ResolvedSourceBundle,
    absorb_inherited,
    follow_sibling_chain,
    overlay_metrics,
    without_inherited,
)
from slayer.sql.naming import expression_text_alias

__all__ = [
    "EntryKind",
    "EntryNames",
    "FieldKind",
    "QueryScope",
    "apply_query_extensions",
    "declared_names",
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
    "stage_output_names",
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
        out.extend([tuple(text.split("."))] if kind == "ref" else text_paths(text, root=None))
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
    return InnerRestriction(
        dataset=source.spelling, token=merged.token, key=merged.edge.column_pairs[0][1],
        label=f"INNER join from {source.spelling!r} to {target.spelling!r}" + (f" in {where}" if where else ""),
    )


def _flag(quoted: Sequence[bool], i: int) -> bool:
    return i < len(quoted) and quoted[i]


def resolve_path(
    hops: Sequence[str], *, root: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
    quoted: Sequence[bool] = (),
) -> Optional[Tuple[Tuple[str, ...], List[OrientedRelationship]]]:
    """``hops`` from ``root`` as the binder resolves them — its own qualifier dropped, walked, a lone unmatched hop
    short-form routed — with the edges walked; ``None`` when unresolvable or ambiguous. A hop flagged in ``quoted``
    matches only its exact spelling."""
    written = tuple(hops)
    hops = drop_root_hop(written, root.spelling, head_quoted=_flag(quoted, 0))
    quoted = tuple(quoted[len(written) - len(hops):])
    try:
        chain = walk(root=root, path=hops, datasets_by_name=datasets_by_name, quoted=quoted)
        if chain is None and len(hops) == 1 and resolve_hop(
                current=root, token=hops[0], datasets_by_name=datasets_by_name, quoted=_flag(quoted, 0)) is None:
            route = dimension_routing.short_form_route_or_none(
                root=root, target_dataset=hops[0], datasets_by_name=datasets_by_name)
            hops = tuple(route or ())
            chain = walk(root=root, path=(), via=hops, datasets_by_name=datasets_by_name) if route else None
    except (AmbiguousRelationshipPathError, CircularRelationshipPathError):
        return None
    return (hops, chain) if chain is not None else None


def resolve_anchored_path(
    hops: Sequence[str], *, reader: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
    quoted: Sequence[bool] = (),
) -> Optional[Tuple[Tuple[str, ...], List[OrientedRelationship]]]:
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
                     quoted=tuple(_flag(quoted, i) for i in range(1, len(hops))))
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
    query: SlayerQuery, *, stored: Mapping[str, SlayerDataset], siblings: Iterable[str], data_source: str,
    columns: Optional[Mapping[str, Sequence[str]]] = None,
) -> Tuple[Dict[str, SlayerDataset], List[InnerRestriction]]:
    """``stored`` with the sibling stages standing in (holding ``columns`` too) and ``query``'s extensions applied
    (lenient: conflicts skip)."""
    datasets: Dict[str, SlayerDataset] = {
        **stored, **{n: sibling_host(n, query=query, data_source=data_source, columns=(columns or {}).get(n, ()))
                     for n in siblings}}
    return extend_datasets(
        query, datasets, lookup=lambda name, universe: universe.get(name), on_conflict=lambda _exc: None)


def _scope(
    query: SlayerQuery, *, data_source: str, named: Mapping[str, SlayerQuery], stored: Mapping[str, SlayerDataset],
) -> QueryScope:
    siblings = [n for n in named if n != query.name]
    spec = query.population if isinstance(query.population, str) else None
    host_name = spec if _chain_base(spec, named=named)[0] else None
    datasets, restrictions = stage_view(query, stored=stored, siblings=siblings, data_source=data_source)
    host = datasets.get(host_name) if host_name is not None else None
    bases = {"": _stored_base(spec, named=named), **{n: _stored_base(n, named=named) for n in siblings}}
    return QueryScope.model_construct(
        data_source=data_source, host=host, bases=bases, datasets=datasets, shadowed=frozenset(siblings),
        query=query,
        inner_refs=tuple(r.parts for r in restrictions),
    )


def sibling_host(name: str, *, query: SlayerQuery, data_source: str, columns: Sequence[str] = ()) -> SlayerDataset:
    """Sibling stage ``name`` as ``query`` reads it: ``columns`` and the output fields its extension relationships name,
    on either side."""
    keys = [*columns, *(
        pair[0 if e.dataset == name else 1]
        for e in query.extensions or [] for j in e.relationships or [] if name in (e.dataset, j.to)
        for pair in j.column_pairs
    )]
    return SlayerDataset.model_construct(
        name=name, data_source=data_source, fields=[DatasetField(name=k) for k in dict.fromkeys(keys)])


EntryKind = Literal["dimension", "time_dimension", "metric"]


class EntryNames(BaseModel):
    """The names one entry of a query declares, read statically (queries/references › A bare name is a metric)."""

    model_config = ConfigDict(frozen=True)

    kind: EntryKind
    index: int
    #: The text the entry binds.
    text: str
    #: Its alias, a computed dimension's name or a time dimension's name.
    explicit: Optional[str] = None
    #: Its result keys when derived rather than spelled as the reference it reads.
    keys: Tuple[str, ...] = ()
    #: Each root-relative short form of a derived key, with that key spelled as a reference.
    short_forms: Tuple[Tuple[str, str], ...] = ()

    @property
    def names(self) -> Tuple[str, ...]:
        return (*((self.explicit,) if self.explicit is not None else ()), *self.keys)


def query_names(query: object, *, root: Optional[str] = None) -> List[EntryNames]:
    """The names each entry of ``query`` (a query or refinement read under ``root``, else its population) declares, in
    declaration order: dimensions, time dimensions, metrics."""
    root = root or getattr(query, "population_name", None)
    explicit = declared_names(query)
    out: List[EntryNames] = []
    for i, d in enumerate(getattr(query, "dimensions", None) or []):
        out.append(_dimension_names(i, d, aliases=explicit))
    out.extend(_time_dimension_names(getattr(query, "time_dimensions", None) or [], aliases=explicit))
    for i, m in enumerate(getattr(query, "metrics", None) or []):
        out.append(_metric_names(i, m, root=root, aliases=explicit))
    return out


def declared_names(*sources: object) -> List[str]:
    """The explicit names the entries of ``sources`` (queries, refinements) declare."""
    names: List[str] = []
    for source in sources:
        names.extend(m.alias for m in getattr(source, "metrics", None) or [] if m.alias)
        names.extend(d.name for d in getattr(source, "dimensions", None) or [] if d.alias or d.ref is None)
        names.extend(n for td in getattr(source, "time_dimensions", None) or [] if (n := td.effective_name))
    return names


def _dimension_names(i: int, d: QueryDimension, *, aliases: Sequence[str]) -> EntryNames:
    explicit = d.name if d.alias is not None or d.ref is None else None
    head = _expression_head(d.field, aliases=aliases) if d.alias is None and d.ref is None else ()
    return EntryNames(kind="dimension", index=i, text=d.field, explicit=explicit,
                      keys=(".".join((*head, d.name)),) if head else ())


def _time_dimension_names(tds: Sequence[TimeDimension], *, aliases: Sequence[str]) -> List[EntryNames]:
    sources = [("ref", ".".join(ref.parts)) if (ref := td.field_ref) is not None else ("expr", td.template)
               for td in tds]
    shared = Counter(sources)
    return [
        EntryNames(kind="time_dimension", index=i, text=td.field, explicit=td.effective_name,
                   keys=() if td.alias is not None else _time_dimension_keys(
                       td, source=source[1], suffixed=shared[source] > 1, aliases=aliases))
        for i, (td, source) in enumerate(zip(tds, sources))
    ]


def _time_dimension_keys(td: TimeDimension, *, source: str, suffixed: bool, aliases: Sequence[str]) -> Tuple[str, ...]:
    """An unaliased time dimension's derived keys: an expression's, and the granularity-suffixed one."""
    name = td.effective_name
    head = _expression_head(td.field, aliases=aliases) if name is not None else ()
    key = ".".join((*head, name)) if name is not None and head else (name or source)
    return (*((key,) if head else ()), *((f"{key}.{td.granularity}",) if suffixed else ()))


def _metric_names(i: int, m: QueryMetric, *, root: Optional[str], aliases: Sequence[str]) -> EntryNames:
    if m.alias is not None or field_ref_of(m.metric) is not None:
        return EntryNames(kind="metric", index=i, text=m.metric, explicit=m.alias)
    try:
        parts = _expression_key_parts(m.template, aliases=aliases)
    except ValueError:
        return EntryNames(kind="metric", index=i, text=m.metric)
    key = ".".join(parts)
    short: List[Tuple[str, str]] = []
    if len(parts) == 2 and root is not None and match_name(name=parts[0], declared=[root], quoted=False):
        spelled = qualified_reference(*parts)
        short.append((parts[1], spelled))
        if parts[1] == "_count":
            short.append(("count", spelled))
    return EntryNames(kind="metric", index=i, text=m.metric, keys=(key,), short_forms=tuple(short))


def _expression_head(text: str, *, aliases: Sequence[str]) -> Tuple[str, ...]:
    """The leading segments every reference of expression ``text`` shares before its leaf (a name reads none)."""
    try:
        parsed = parse_expr(text)
    except ValueError:
        return ()
    return _common_prefix(_reference_heads(parsed, aliases=aliases))


def _reference_heads(parsed: ParsedExpr, *, aliases: Sequence[str]) -> List[Tuple[str, ...]]:
    paths: List[Tuple[str, ...]] = []
    for node, _agg in walk_references(parsed):
        if isinstance(node, DottedRef):
            paths.append(node.parts[:-1])
        elif not (isinstance(node, Ref) and match_name(name=node.name, declared=aliases, quoted=node.quoted)):
            paths.append(())
    return paths


def stage_output_names(query: SlayerQuery) -> List[str]:
    """The output column names of stage ``query`` as its compiled schema names them, read statically."""
    root = query.population_name
    aliases = declared_names(query)
    names: List[str] = []
    for d in query.dimensions or []:
        names.append(d.alias or _reference_field_name(d.field, root=root) or computed_dimension_name(d.template))
    names.extend(_time_dimension_field_names(query.time_dimensions or [], root=root))
    for m in query.metrics or []:
        names.append(m.alias or _reference_field_name(m.metric, root=root) or _expression_field_name(
            m.metric, root=root, aliases=aliases))
    return list(dict.fromkeys(names))


def _expression_field_name(text: str, *, root: Optional[str], aliases: Sequence[str]) -> str:
    """An unaliased expression's field name: its key's root qualifier dropped, flattened."""
    return _flat_name(_expression_key_parts(text, aliases=aliases), root=root)


def _time_dimension_field_names(tds: Sequence[TimeDimension], *, root: Optional[str]) -> List[str]:
    """Time-dimension field names; an unaliased one whose source another one shares takes its granularity suffix."""
    sources = [("ref", f) if (f := _reference_field_name(td.field, root=root)) else ("expr", td.template)
               for td in tds]
    shared = Counter(sources)
    out: List[str] = []
    for td, source in zip(tds, sources):
        base = td.alias or (source[1] if source[0] == "ref" else computed_dimension_name(td.template))
        out.append(f"{base}__{td.granularity}" if td.alias is None and shared[source] > 1 else base)
    return out


def _flat_name(key: Sequence[str], *, root: Optional[str], head_quoted: bool = False) -> str:
    """A result key's field name: its root qualifier dropped, flattened."""
    return "__".join(drop_root_hop(key, root, head_quoted=head_quoted))


def _reference_field_name(text: str, *, root: Optional[str]) -> Optional[str]:
    ref = field_ref_of(text)
    return None if ref is None else _flat_name(ref.parts, root=root, head_quoted=bool(ref.quoted and ref.quoted[0]))


def _expression_key_parts(text: str, *, aliases: Sequence[str]) -> Tuple[str, ...]:
    """An unaliased expression's key, by segment: its references' common head, then its name read from that head."""
    parsed = parse_expr(text)
    head = _common_prefix(_reference_heads(parsed, aliases=aliases))

    def rebased(ref: Ref | DottedRef) -> ParsedExpr:
        if not isinstance(ref, DottedRef):
            return ref
        rest = ref.parts[len(head):]
        if rest == ("*",):
            return StarSource()
        return Ref(name=rest[0], evaluated=ref.evaluated) if len(rest) == 1 else DottedRef(
            parts=rest, evaluated=ref.evaluated)

    name = expression_text_alias(_over_leaf(map_refs(parsed, rebased) if head else parsed))
    return (*head, *name.split("."))


def _over_leaf(parsed: ParsedExpr) -> ParsedExpr:
    """An unfiltered aggregate over an expression as one over the expression's name: the engine names it
    ``<expression>_<agg>`` from its bound key."""
    if isinstance(parsed, AggCall) and parsed.filter is None and not isinstance(parsed.source, (Ref, DottedRef, StarSource)):
        return parsed.model_copy(update={"source": Ref(name=auto_name_from_expression(
            legacy_result_name_seed(parsed.source)))})
    return parsed


def _common_prefix(paths: Sequence[Tuple[str, ...]]) -> Tuple[str, ...]:
    """The longest prefix all ``paths`` share (``()`` for none)."""
    head = paths[0] if paths else ()
    for path in paths[1:]:
        n = 0
        while n < min(len(head), len(path)) and head[n] == path[n]:
            n += 1
        head = head[:n]
    return head


def _extended(
    name: str, *, datasets: Dict[str, SlayerDataset], bundle: ResolvedSourceBundle, where: Optional[str],
) -> SlayerDataset:
    dataset = datasets.get(name)
    if name == TIME_SPINE_DATASET or (dataset is not None and is_spine(dataset)):
        raise TimeSpineError(
            summary=f"{TIME_SPINE_DATASET!r} cannot be extended.",
            suggestion="Bucket its timestamp in time_dimensions; add fields or relationships to the datasets instead.",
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
    and each INNER join recorded as a population filter."""
    if not query.extensions:
        return bundle
    display = bundle.stage_displays.get(query.name) if query.name else None
    where = display.label if display is not None else None
    # Inherited edges sit out the merge, then yield to what the extensions declared.
    stripped = {n: without_inherited(m) for n, m in _universe(bundle).items()}
    universe = {n: m for n, (m, _) in stripped.items()}

    def conflict(exc: ValueError) -> None:
        if isinstance(exc, QueryExtensionError):
            raise QueryExtensionError(f"{where}: {exc}" if where else str(exc)) from exc
        raise exc

    datasets, restrictions = extend_datasets(
        query, universe, where=where, on_conflict=conflict,
        lookup=lambda name, datasets_in: _extended(name, datasets=datasets_in, bundle=bundle, where=where),
        reserved_names=_reserved_names(universe, bundle),
        stored_edge_names=[
            *bundle.datasource_edge_names,
            *(j.name for m in universe.values() for j in m.relationships if j.name and not j.query_local),
        ],
    )
    datasets = absorb_inherited({
        n: m.model_copy(update={"relationships": [*m.relationships, *stripped[n][1]]}) if n in stripped and stripped[n][1]
        else m
        for n, m in datasets.items()
    })
    source = datasets[bundle.population.name] if bundle.population is not None else None
    return bundle.model_copy(update={
        "population": source,
        "referenced_datasets": [datasets.get(m.name, m) for m in bundle.referenced_datasets],
        "inner_restrictions": (*bundle.inner_restrictions, *restrictions),
    })


def _universe(bundle: ResolvedSourceBundle) -> Dict[str, SlayerDataset]:
    out: Dict[str, SlayerDataset] = {}
    if bundle.population is not None:
        out[bundle.population.name] = bundle.population
    for dataset in bundle.referenced_datasets:
        out.setdefault(dataset.name, dataset)
    return out

