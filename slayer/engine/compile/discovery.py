"""The one regroup discovery walk: every producer root of a prebound query with
its phase (from the consumer position) and routing (from its resolved home)."""

from __future__ import annotations

from typing import Callable, Dict, Iterator, List, Literal, Optional, Sequence, Set, Tuple

from pydantic import BaseModel, ConfigDict

from slayer.core.enums import DataType
from slayer.core.models import SlayerDataset
from slayer.core.keys import (
    AggregateKey,
    AttachedKey,
    EdgeRole,
    child_edges,
    CastKey,
    ConsumerNode,
    FieldKey,
    FieldSqlKey,
    Grain,
    SourceMeasureKey,
    TimeTruncKey,
    TransformKey,
    ValueKey,
    attached_inputs,
    is_transform,
    value_grain,
    is_kernel_requiring,
    is_reaggregation_key,
    is_row_attach_root,
    restricts_own_rows,
    walk_consumer_positions,
    walk_value_keys,
    window_kwarg_of,
)
from slayer.core.scope import DatasetScope
from slayer.engine.elaborate_env import (
    ConsumerPosition,
    attached_filter_keys,
    combined_kind,
    consumer_roots,
    dimension_nodes,
    filter_constituents,
    is_dimension_transform_root,
    is_grained_aggregate,
    position_classes,
    uniform_coercions,
)
from slayer.engine.cardinality.relationship_safety import (
    crossing_local_root_predicate,
    grain_member_attributable,
    key_host_path,
    mixes_untrusted_branch,
    reads_population_spine,
)
from slayer.ir.bound import DeclaredMetric
from slayer.ir.elaborated import ConjunctTyping
from slayer.ir.planned import MaskTyping
from slayer.ir.prebound import PreboundQuery, walk_key_path
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.ir.terms import AggregateHomes

RootPhase = Literal["row", "combined"]
Routing = Literal[
    "inline", "local_producer", "target_rooted", "reaggregation",
    "reaggregation_constituent", "shifted",
]
#: Whether a ``(root, phase)`` nests as its own producer.
Nests = Callable[[ValueKey, str], bool]


class RootDisposition(BaseModel):
    """One consumer occurrence of a producer root."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    root: ValueKey
    phase: RootPhase
    routing: Routing
    #: Public metrics this root answers for (a row-attach root's inputs: the
    #: metrics containing that root).
    consumer_public_names: Tuple[str, ...] = ()
    declared_type: Optional[DataType] = None


def _routes_reaggregation(k: ValueKey) -> bool:
    """A re-aggregation whose operand a producer computes; one over attached values only aggregates them in place."""
    return is_reaggregation_key(k) and bool(attached_inputs(k))


def _is_bare_own_rows_local(k: ValueKey, *, homes: AggregateHomes) -> bool:
    """A bare local aggregate needing its own rows: windowed, ranked, or row-restricted by FILTER."""
    return (
        (is_kernel_requiring(k) or restricts_own_rows(k)) and k.partition_keys is None
        and not homes.target_rooted(k)
    )


def _input_routing(a: ValueKey, *, homes: AggregateHomes) -> Routing:
    if is_reaggregation_key(a):
        return "reaggregation_constituent"
    return "target_rooted" if homes.target_rooted(a) else "local_producer"


def row_attach_inputs(
    root: ValueKey, *, names: Tuple[str, ...], homes: AggregateHomes,
) -> List[RootDisposition]:
    """The row-phase dispositions of an inline row-attach root's attached inputs."""
    return [
        RootDisposition(root=a, phase="row", routing=_input_routing(a, homes=homes),
                        consumer_public_names=names)
        for a in attached_inputs(root)
    ]


def _off_grain_nodes(k: ValueKey, *, grain: Grain) -> Iterator[ValueKey]:
    """``k``'s nodes, not entering a grain member below ``k`` (a grouped value, Axioms 2.3, 9)."""
    yield k
    for c in k.children():
        if c not in grain:
            yield from _off_grain_nodes(c, grain=grain)


class TransformRouting(BaseModel):
    """Which transforms of a plan evaluate over its own rows: ``in_place`` always (the plan's rows are their cells);
    any other only when the plan's rows are its host's cells and it reads nothing but host-local aggregates at the
    plan grain — its domain is then the plan's rows (Axiom 11.6). Every other transform gets its own producer."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    route: bool = True
    in_place: frozenset = frozenset()
    rows_are_host_cells: bool = True


class _Walker:
    """Classifies each walked node by consumer position; ``out`` in first-seen order."""

    def __init__(
        self, *, prebound: PreboundQuery, scope: DatasetScope,
        bundle: ResolvedSourceBundle, homes: AggregateHomes,
        transforms: TransformRouting = TransformRouting(), attached_filters: Sequence[ValueKey] = (),
    ) -> None:
        self.out: List[RootDisposition] = []
        self.homes = homes
        n_grain = prebound.n_dims + prebound.n_time_dimensions
        self.classes = position_classes(
            prebound.declared_metrics, n_grain=n_grain, attached_filters=attached_filters,
        )
        self.row_attach_names: Dict[ValueKey, List[str]] = {}
        self.crossing = crossing_local_root_predicate(scope=scope, bundle=bundle, homes=homes)
        self.host = scope.population
        self.bundle = bundle
        self.grain = [dm.bound.value_key for dm in prebound.declared_metrics[:n_grain]]
        self.active_td = prebound.main_time_key
        self.transforms = transforms
        self.host_cells = transforms.rows_are_host_cells and all(
            self._over_host_cells(t) for t in transforms.in_place if is_transform(t)
        )

    def _host_inline(self, a: AggregateKey) -> bool:
        """An aggregate computed over the plan's host rows at the plan grain (inline, or host-rooted across its
        inputs' hops)."""
        return (
            a.written_grain is None and not attached_inputs(a) and not _routes_reaggregation(a)
            and not self.homes.target_rooted(a) and not _is_bare_own_rows_local(a, homes=self.homes)
            and not self.local_broadcasts(a)
        )

    def _over_host_cells(self, t: ValueKey) -> bool:
        """Whether ``t``'s domain is its host's cells at the plan grain."""
        grain = Grain.of(self.grain)
        return all(
            self._host_inline(k) if isinstance(k, AggregateKey)
            else value_grain(k, query_grain=grain, active_bucket=self.active_td) == grain
            for k in _off_grain_nodes(t, grain=grain) if isinstance(k, AggregateKey) or is_transform(k)
        )

    def routes(self, k: ValueKey) -> bool:
        """Whether transform ``k`` evaluates in its own domain producer; a ``time_shift`` reads its shifted producer."""
        # A dimensionless plan has one cell, the unit.
        if not (self.transforms.route and self.grain and is_transform(k)) or k in self.transforms.in_place:
            return False
        if isinstance(k, TransformKey) and k.op == "time_shift":
            return False
        return not (self.host_cells and self._over_host_cells(k))

    def emit(self, root: ValueKey, phase: RootPhase, routing: Routing, *,
             names: Tuple[str, ...] = (), declared_type: Optional[DataType] = None) -> None:
        d = RootDisposition(root=root, phase=phase, routing=routing,
                            consumer_public_names=names, declared_type=declared_type)
        if d in self.out:
            return
        self.out.append(d)
        if routing != "inline":
            self.carried_keys(root)

    def local_broadcasts(self, k: ValueKey) -> bool:
        """A local aggregate (plain, ranked or windowed) whose grain member — explicit key or query dimension — or
        partitioned window axis is unattributable from the host goes through the mode gate; a source measure never
        does (its engine counts each row once in every group)."""
        host = self.host
        if (
            host is None or not isinstance(k, AggregateKey) or isinstance(k, SourceMeasureKey) or is_reaggregation_key(k)
            or self.homes.target_rooted(k) or k.locus == "host" or self.crossing(k)
            or any(isinstance(r, AttachedKey) for r in walk_value_keys(k.source))  # a lowered re-aggregation outer
        ):
            return False
        written = k.written_grain
        if written is not None:
            # A requested key the host reaches but does not determine resolves per the mode axis, as does a fanning
            # window axis.
            return any(self._associable_key(pk, host=host) for pk in written) or (
                window_kwarg_of(k) is not None and self.active_td is not None
                and not self._attributable(self.active_td, host=host)
            )
        # The population's spine is counted over each home's own axis, never the product; a member mixing an
        # untrusted to-one branch with other reads counts each home row once by association.
        return any(
            reads_population_spine(g, host=host, datasets_by_name=self.bundle.datasets_by_name)
            or not self._attributable(g, host=host)
            or mixes_untrusted_branch(g, root_dataset=host, host_dataset=host, bundle=self.bundle)
            for g in (self.grain if k.partition_keys is None else k.partition_keys)
        )

    def _associable_key(self, pk: ValueKey, *, host: SlayerDataset) -> bool:
        """An explicit key the host reaches through relationships but does not attribute; a key from across a
        product hop resolves on the unrelated-dataset path instead."""
        return not self._attributable(pk, host=host) and all(
            walk_key_path(dataset=host, path=key_host_path(r), bundle=self.bundle) is not None
            for r in walk_value_keys(pk) if isinstance(r, (FieldKey, FieldSqlKey, TimeTruncKey))
        )

    def _attributable(self, key: ValueKey, *, host: SlayerDataset) -> bool:
        return grain_member_attributable(
            key=key, target_path=(), root_dataset=host, datasets_by_name=self.bundle.datasets_by_name,
            bundle=self.bundle, host_dataset=host, host_name=host.name,
        )

    def emit_named(self, k: ValueKey, phase: RootPhase, routing: Routing, *, top: bool,
                   name: Optional[str], declared: Optional[DataType]) -> None:
        """Emit ``k``; only the consumer root itself carries the public name and type."""
        self.emit(k, phase, routing, names=(name,) if name and top else (),
                  declared_type=declared if top else None)

    def dimension(self, vk: ValueKey, *, name: Optional[str], declared: Optional[DataType]) -> None:
        for k in dimension_nodes(vk):
            if _routes_reaggregation(k):
                self.emit_named(k, "row", "reaggregation", top=k == vk, name=name,
                                declared=declared)
                continue
            if is_dimension_transform_root(k) or is_grained_aggregate(k):
                self.emit(k, "row", "target_rooted" if self.local_broadcasts(k) else _input_routing(k, homes=self.homes))
            self.row_attach(k, attach_pk=False)

    def row_attach(self, k: ValueKey, *, attach_pk: bool, names: Sequence[str] = ()) -> None:
        if not attach_pk and is_row_attach_root(k):
            bucket = self.row_attach_names.setdefault(k, [])
            bucket.extend(n for n in names if n not in bucket)

    def consumer(
        self, vk: ValueKey, *, position: ConsumerPosition, name: Optional[str] = None,
        declared: Optional[DataType] = None, containing: Sequence[str] = (),
    ) -> None:
        """Route every node of a metric / order / filter root; a row-scope reference
        to a dimension's own value routes nowhere."""
        base = self.classes.opaque(position)

        def opaque(k: ValueKey) -> bool:
            return (base is not None and base(k)) or self.routes(k)

        for n in walk_consumer_positions(vk, dim_keys=self.classes.dim_keys,
                                         opaque=opaque):
            self._consume(n, root=vk, position=position, base=base, name=name, declared=declared,
                          containing=containing)

    def _consume(
        self, n: ConsumerNode, *, root: ValueKey, position: ConsumerPosition,
        base: Optional[Callable[[ValueKey], bool]], name: Optional[str], declared: Optional[DataType],
        containing: Sequence[str],
    ) -> None:
        top = n.key is root
        if base is not None and base(n.key):
            return
        if self.routes(n.key) and not n.dim_key and self.classes.combined_admits(n, position=position, root=root):
            self.emit_named(n.key, "combined", "local_producer", top=top, name=name, declared=declared)
            return
        if isinstance(n.key, (TransformKey, AttachedKey)):
            # Never emitted as a producer root, yet reads its keys at the plan's cells.
            self.carried_keys(n.key)
        if _routes_reaggregation(n.key):
            if self.classes.combined_admits(n, position=position, root=root):
                self.emit_named(n.key, "combined", "reaggregation", top=top, name=name, declared=declared)
            return
        self.combined_node(n, root=root, position=position,
                           names=(name,) if name and top else (),
                           declared=declared if top else None)
        self.row_attach(n.key, attach_pk=n.attach_pk, names=containing)

    def combined_node(
        self, n: ConsumerNode, *, root: ValueKey, position: ConsumerPosition,
        names: Tuple[str, ...], declared: Optional[DataType],
    ) -> None:
        k = n.key
        if isinstance(k, TransformKey) and k.op == "time_shift":
            self.emit(k, "combined", "shifted")
        kind = combined_kind(k, homes=self.homes)
        admitted = kind is not None and self.classes.combined_admits(n, position=position, root=root)
        if self.local_broadcasts(k):
            # A partitioned one is consumed combined only where admitted, like its local twin.
            if kind is None or admitted:
                self.emit(k, "combined", "target_rooted", names=names)
            return
        if admitted:
            self._emit_admitted_combined(k, local=kind == "local", names=names, declared=declared)
        if _is_bare_own_rows_local(k, homes=self.homes) or self.crossing(k):
            self.emit(k, "combined", "local_producer", names=names)

    def carried_keys(self, k: ValueKey) -> None:
        """A coordinate no dimension names is read at the plan's cells as a dimension value is (Axiom 13)."""
        for c, role in child_edges(k):
            if role is EdgeRole.COORDINATE and c not in self.classes.dim_keys:
                self.dimension(c, name=None, declared=None)

    def _emit_admitted_combined(
        self, k: ValueKey, *, local: bool, names: Tuple[str, ...], declared: Optional[DataType],
    ) -> None:
        if local:
            self.emit(k, "combined", "local_producer", names=names)
        else:
            self.emit(k, "combined", "target_rooted", names=names, declared_type=declared)

    def inline_row_attach_roots(self, *, nests: Nests) -> None:
        """Emit each row-attach root no nesting producer disposition routes, with its inputs; emitting an input
        carries its keys, which can register further roots."""
        done: Set[ValueKey] = set()
        while pending := [r for r in self.row_attach_names if r not in done]:
            for root in pending:
                done.add(root)
                if any(
                    d.root == root and d.routing != "inline"
                    and ((d.routing, d.phase) != ("local_producer", "combined") or nests(root, "combined"))
                    for d in self.out
                ):
                    continue
                ns = tuple(self.row_attach_names[root])
                self.emit(root, "combined", "inline", names=ns)
                for d in row_attach_inputs(root, names=ns, homes=self.homes):
                    routing = "target_rooted" if self.local_broadcasts(d.root) else d.routing
                    self.emit(d.root, d.phase, routing, names=d.consumer_public_names)


def _produced_root(
    key: ValueKey, *, dm: Optional[DeclaredMetric], uniform: Dict[ValueKey, CastKey],
) -> Tuple[ValueKey, Optional[DataType]]:
    """``(root, declared type)`` a producer computes; a uniform coercion's producer computes its value cast."""
    if isinstance(key, CastKey) and key.source in uniform:
        return key.source, key.data_type
    return key, dm.datatype if dm is not None and dm.type_is_explicit else None


def discover_roots(
    prebound: PreboundQuery, *, filter_typings: Sequence[ConjunctTyping],
    scope: DatasetScope, bundle: ResolvedSourceBundle, homes: AggregateHomes,
    transforms: TransformRouting = TransformRouting(route=False), nests: Nests = lambda _root, _phase: True,
) -> List[RootDisposition]:
    """Every producer root of ``prebound``, one disposition per consumer occurrence, routed by its home; a field
    filter's attached constituents route at row phase like a computed dimension's; a row-attach root whose producer
    ``nests`` rejects is inline."""
    attached = frozenset(attached_filter_keys(prebound.bound_filters, filter_typings))
    w = _Walker(prebound=prebound, scope=scope, bundle=bundle, homes=homes, transforms=transforms,
                attached_filters=list(attached))
    metric_typed = frozenset(
        i for i, ct in enumerate(filter_typings) if ct.typing == MaskTyping.METRIC
    )
    roots = list(consumer_roots(
        declared_metrics=prebound.declared_metrics, order_specs=prebound.order_specs,
        bound_filters=prebound.bound_filters, metric_typed=metric_typed,
    ))
    uniform = uniform_coercions(r.key for r in roots)
    for r in roots:
        dm = r.metric
        key, declared = _produced_root(r.key, dm=dm, uniform=uniform)
        name = dm.public_name if dm is not None else None
        if r.position == "dimension":
            w.dimension(key, name=name, declared=declared)
            continue
        for c in (filter_constituents(r.key, dim_keys=w.classes.dim_keys)[0] if r.key in attached else ()):
            w.dimension(c, name=None, declared=None)
        w.consumer(key, position=r.position, name=name, declared=declared,
                   containing=(name,) if r.position == "metric" and name else ())
    w.inline_row_attach_roots(nests=nests)
    return w.out
