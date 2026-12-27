"""The datasets a dataset or a query reads: stage sources, query-written relationships, and every hop of every reference path."""

from __future__ import annotations

from collections.abc import Sequence
from typing import TypeVar

from slayer.core.composite import datasets_read, row_inputs
from slayer.core.errors import AmbiguousReferenceError, AmbiguousRelationshipPathError, CircularRelationshipPathError
from slayer.core.models import DatasetField, DatasetMetric, SlayerDataset
from slayer.core.names import match_name
from slayer.core.relationship_walker import OrientedRelationship, walk
from slayer.core.query import SlayerQuery, extension_dataset_names, population_operands
from slayer.core.syntax import drop_root_hop, text_paths
from slayer.engine.extensions import QueryScope, extension_of, query_reference_parts, query_scopes
from slayer.engine.param_binding import default_reference_sites
from slayer.engine.stage_ordering import set_stand_ins
from slayer.engine.reference_closure import parse_fragment_any_dialect
from slayer.sql.field_expansion import is_trivial_base, root_scope_field_ids
from slayer.sql.root_scope import reference_sites

Identity = tuple[str, str]


def datasets_read_by(
    subject: SlayerDataset | SlayerQuery, *, datasets: Sequence[SlayerDataset], data_source: str | None = None,
) -> frozenset[Identity]:
    """``(data_source, name)`` of every stored dataset ``subject`` reads, resolved against ``datasets``."""
    reads = _Reads(datasets)
    if isinstance(subject, SlayerDataset):
        reads.dataset(subject)
    else:
        reads.stages([subject], data_source=data_source)
    return frozenset(reads.out)


def stages_read_by(dataset: SlayerDataset, *, datasets: Sequence[SlayerDataset]) -> frozenset[Identity]:
    """``(data_source, name)`` of every stored dataset query-backed or composite ``dataset``'s stages read; its own
    definitions are not followed."""
    reads = _Reads(datasets)
    reads.stage_list(dataset)
    return frozenset(reads.out)


def datasets_read_closure(query: SlayerQuery, *, host: SlayerDataset, datasets: Sequence[SlayerDataset]) -> list[SlayerDataset]:
    """``host`` and every dataset ``query``, rooted at ``host``, reads — directly or through what it reads."""
    reads = _Reads(datasets)
    reads.dataset(host)
    scope = reads.stored_scope(host)
    for parts in query_reference_parts(query):
        reads.ref(parts, host=host, scope=scope)
    by_id = {(m.data_source, m.name): m for m in datasets}
    pending, seen = list(reads.out), set()
    while pending:
        key = pending.pop()
        if key in seen or key not in by_id:
            continue
        seen.add(key)
        pending.extend(datasets_read_by(by_id[key], datasets=datasets))
    return [host, *(by_id[key] for key in sorted(seen) if by_id[key] is not host)]


def placeholder(identity: Identity) -> SlayerDataset:
    """Stand-in for a stored dataset that cannot be loaded: no source, fields or relationships, so a path can only end on it."""
    data_source, name = identity
    return SlayerDataset.model_construct(name=name, data_source=data_source)


_Named = TypeVar("_Named", DatasetField, DatasetMetric)


def _reached(declared: Sequence[_Named], *, name: str) -> list[_Named]:
    """Every declaration a leaf of unknown quoting may name: its exact spelling, else each one equal up to case (a
    superset of the normalized-form match), so reads over-approximate."""
    try:
        found = match_name(name=name, declared=[d.name for d in declared if d.name is not None], quoted=False)
        hits = [] if found is None else [found]
    except AmbiguousReferenceError as err:
        hits = list(err.candidates)
    return [d for d in declared if d.name in hits]


def _is_placeholder(dataset: SlayerDataset) -> bool:
    return not (dataset.source or dataset.source_queries or dataset.composite)


def narrowing_datasets(datasets: Sequence[SlayerDataset]) -> dict[Identity, list[Identity]]:
    """Each narrowed dataset's transitively read tagged datasets whose tags do not cover its own (any, when it is untagged)."""
    by_id = {(m.data_source, m.name): m for m in datasets}
    reads = {key: datasets_read_by(m, datasets=datasets) for key, m in by_id.items()}
    out: dict[Identity, list[Identity]] = {}
    for key, dataset in by_id.items():
        own = set(dataset.access_tags)
        narrowing = sorted(
            r for r in _closure(key, reads=reads)
            if r in by_id and by_id[r].access_tags and not (own and own <= set(by_id[r].access_tags))
        )
        if narrowing:
            out[key] = narrowing
    return out


def _closure(start: Identity, *, reads: dict[Identity, frozenset[Identity]]) -> set[Identity]:
    seen: set[Identity] = set()
    stack = list(reads.get(start, ()))
    while stack:
        key = stack.pop()
        if key not in seen and key != start:
            seen.add(key)
            stack.extend(reads.get(key, ()))
    return seen


def _prefix_onto_placeholder(
    hops: tuple[str, ...], *, host: SlayerDataset, peers: dict[str, SlayerDataset],
) -> list[OrientedRelationship]:
    """The longest walkable prefix of ``hops`` when it ends on a placeholder, else ``[]``."""
    hops = drop_root_hop(hops, host.spelling, head_quoted=False)
    for end in range(len(hops) - 1, 0, -1):
        try:
            prefix = walk(judge_revisits=True, root=host, path=hops[:end], datasets_by_name=peers)
        except (AmbiguousRelationshipPathError, CircularRelationshipPathError):
            return []
        if prefix is not None:
            return prefix if prefix and _is_placeholder(peers[prefix[-1].to]) else []
    return []


class _Reads:
    """Accumulates read identities over the stored ``datasets``."""

    def __init__(self, datasets: Sequence[SlayerDataset]) -> None:
        self.by_ds: dict[str, dict[str, SlayerDataset]] = {}
        for m in datasets:
            self.by_ds.setdefault(m.data_source, {})[m.name] = m
        self.out: set[Identity] = set()
        # Keyed by host object, not name: two stages' overlays of one dataset may define a field differently.
        self._seen: set[tuple[int, str]] = set()
        self._hosts: list[SlayerDataset] = []  # keeps each visited host alive, so its id is never reused

    def stored_scope(self, dataset: SlayerDataset) -> QueryScope:
        """The scope a stored definition of ``dataset`` reads in: its datasource's datasets."""
        return QueryScope.model_construct(data_source=dataset.data_source, host=dataset, datasets={
            **self.by_ds.get(dataset.data_source, {}), dataset.name: dataset})

    def read(self, name: str, *, scope: QueryScope) -> None:
        if name not in scope.shadowed and name in self.by_ds.get(scope.data_source, {}):
            self.out.add((scope.data_source, name))

    def dataset(self, dataset: SlayerDataset) -> None:
        if dataset.composite is not None:
            self.names(datasets_read(dataset), host=dataset)
            return
        self.stage_list(dataset)
        self.definitions(dataset, scope=self.stored_scope(dataset))

    def names(self, names: list[str], *, host: SlayerDataset) -> None:
        scope = self.stored_scope(host)
        for name in names:
            self.read(name, scope=scope)

    def stage_list(self, dataset: SlayerDataset) -> None:
        if dataset.composite is not None:  # a composite's reading reads its row inputs
            self.names(row_inputs(dataset), host=dataset)
        elif dataset.source_queries:
            # A set query reads only its inputs, siblings of its list: its stand-in keeps its name shadowing.
            self.stages(set_stand_ins(list(dataset.source_queries))[0], data_source=dataset.data_source or None)

    def definitions(self, dataset: SlayerDataset, *, scope: QueryScope) -> None:
        for field in dataset.fields:
            self.field(host=dataset, name=field.name, scope=scope)
        for sql in dataset.filters:
            self.fragment(sql, host=dataset, scope=scope)
        for agg in dataset.aggregations:
            for quals, leaf in default_reference_sites(agg):
                self.ref((*quals, leaf), host=dataset, scope=scope)
        for metric in dataset.metrics:
            if metric.name:
                self.metric(host=dataset, name=metric.name, scope=scope)

    def field(self, *, host: SlayerDataset, name: str, scope: QueryScope) -> None:
        for col in _reached(host.fields, name=name):
            if not self._first_visit(host, f"field:{col.name}"):
                continue
            if col.definition_sql is not None and not is_trivial_base(field=col):
                self.fragment(col.definition_sql, host=host, scope=scope)
            if col.filter:
                self.fragment(col.filter, host=host, scope=scope)

    def metric(self, *, host: SlayerDataset, name: str, scope: QueryScope) -> None:
        for metric in _reached(host.metrics, name=name):
            if not metric.text or not self._first_visit(host, f"metric:{metric.name}"):
                continue
            for parts in text_paths(metric.text, root=None):
                self.ref(parts, host=host, scope=scope)

    def _first_visit(self, host: SlayerDataset, key: str) -> bool:
        mark = (id(host), key)
        if mark in self._seen:
            return False
        self._seen.add(mark)
        self._hosts.append(host)
        return True

    def fragment(self, sql: str, *, host: SlayerDataset, scope: QueryScope) -> None:
        parsed = parse_fragment_any_dialect(sql)
        if parsed is None:
            return
        for _node, quals, leaf in reference_sites(parsed, root_scope_field_ids(parsed=parsed)):
            self.ref((*quals, leaf), host=host, scope=scope)

    def path(self, hops: Sequence[str], *, host: SlayerDataset, scope: QueryScope) -> SlayerDataset | None:
        """The dataset ``hops`` lands on from ``host``, recording each hop; ``None`` when unresolvable."""
        if not drop_root_hop(hops, host.spelling, head_quoted=False):
            return host
        peers = {**scope.datasets, host.name: host}
        resolved = scope.resolve(hops, root=host)
        if resolved is None:
            self._record(_prefix_onto_placeholder(tuple(hops), host=host, peers=peers), scope=scope)
            return None
        chain = resolved[1]
        if not chain:
            return None
        self._record(chain, scope=scope)
        return peers.get(chain[-1].to)

    def _record(self, chain: Sequence[OrientedRelationship], *, scope: QueryScope) -> None:
        for edge in chain:
            self.read(edge.to, scope=scope)

    def ref(self, parts: Sequence[str], *, host: SlayerDataset, scope: QueryScope) -> None:
        """A reference rooted at ``host``: its hops, then the definition of a derived field or saved metric it names;
        one no path reaches from ``host`` is a product read of the dataset it names."""
        terminal = self.path(tuple(parts[:-1]), host=host, scope=scope)
        if terminal is None:
            if parts[0] != host.spelling:
                self.product_ref(tuple(parts), scope=scope)
            return
        self.field(host=terminal, name=parts[-1], scope=scope)
        self.metric(host=terminal, name=parts[-1], scope=scope)

    def stages(self, queries: list[SlayerQuery], *, data_source: str | None) -> None:
        scopes = query_scopes(queries, datasets_by_ds=self.by_ds, data_source=data_source)
        for query, query_scopes_ in zip(queries, scopes):
            for scope in query_scopes_:
                self.stage(query, scope=scope)

    def stage(self, query: SlayerQuery, *, scope: QueryScope) -> None:
        """What one query object reads in ``scope``: its source, the datasets its extensions name, what their own
        definitions read, every reference, and each INNER join's population filter."""
        query = scope.query or query
        self.sources(query, scope=scope)
        host = scope.host
        if host is not None and extension_of(query, host.name) is not None:
            self.definitions(host, scope=scope)
        self.extension_fields(query, scope=scope)
        for parts in [*query_reference_parts(query), *scope.inner_refs]:
            if host is not None:
                self.ref(parts, host=host, scope=scope)
            else:
                self.product_ref(parts, scope=scope)

    def sources(self, query: SlayerQuery, *, scope: QueryScope) -> None:
        """The stored datasets ``query`` names as its source and its extensions."""
        names = [*extension_dataset_names(query), *population_operands(query.population)]
        for name in names:
            self.read(name, scope=scope)

    def extension_fields(self, query: SlayerQuery, *, scope: QueryScope) -> None:
        """What each of ``query``'s extension metrics reads, over the dataset it extends."""
        for extension in query.extensions or []:
            extended = scope.datasets.get(extension.dataset)
            if extended is None:
                continue
            for name in [m.name for m in extension.metrics or [] if m.name]:
                self.field(host=extended, name=name, scope=scope)
                self.metric(host=extended, name=name, scope=scope)

    def product_ref(self, parts: tuple[str, ...], *, scope: QueryScope) -> None:
        """A reference rooted at the dataset of the scope its head names."""
        root = scope.datasets.get(parts[0]) if len(parts) > 1 else None
        if root is not None:
            self.read(root.name, scope=scope)
            self.ref(parts[1:], host=root, scope=scope)
