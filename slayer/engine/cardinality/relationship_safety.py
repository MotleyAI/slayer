"""Relationship-arity safety: a hop is *provably many-to-one* iff, on its traversal
orientation, its target-side fields cover a declared PK/unique set or its
oriented cardinality is ``many_to_one``/``one_to_one``. Unknown = unsafe.
Both orientations of every declared edge participate; proof is per orientation,
so one direction may be provably to-one while the other fans out."""

from __future__ import annotations

from typing import Callable, Dict, FrozenSet, Iterable, Iterator, List, Mapping, Optional, Sequence, Set, Tuple, TypeVar, cast

from pydantic import BaseModel

from slayer.core.enums import RelationshipCardinality
from slayer.core.errors import (
    AmbiguousRelationshipPathError, NonCellKey, QueryPart, UnresolvableDimensionRelationshipError,
)
from slayer.core.granularity import nests_into
from slayer.core.relationship_search import HopFilter, routes
from slayer.core.relationship_walker import (
    OrientedRelationship,
    OrientedLike,
    canonical_path,
    edges_between,
    follow,
    is_product_edge,
    reaches_spine,
    provably_to_one,
    resolve_hop,
    reverse_token,
    trusted_to_one,
)
from slayer.core.time_spine import TIME_SPINE_FIELD, TIME_SPINE_DATASET, axis_field, is_spine
from slayer.core.keys import (
    PathToken,
    AttachedKey,
    KeyPath,
    TransformKey,
    cell_read_keys,
    display_token,
    unanchored_leaves,
    is_ranked,
    is_reaggregation_key,
    SLOT_COMPOSITE_KINDS,
    AggregateKey,
    FieldKey,
    FieldSqlKey,
    Grain,
    LiteralKey,
    SqlFragmentKey,
    StarKey,
    TimeTruncKey,
    ValueKey,
    is_query_window,
    reroot_value_key,
    source_anchor_path,
    substitute_value_keys,
    walk_value_keys,
    window_kwarg_of,
)
from slayer.core.models import DatasetRelationship, SlayerDataset, is_key_set_unique, relationship_key_error
from slayer.core.refs import key_display
from slayer.core.scope import DatasetScope
from slayer.engine.reference_closure import (
    aggregate_input_closure,
    field_default_key,
    definition_refs,
    key_closure,
)
from slayer.engine.elaborate_env import GrainWitness, check_inputs_trusted, check_partition_key_analysable
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.ir.terms import AggregateHomes
from slayer.engine.cardinality.inference import (
    CardinalityVerdict,
    RelationshipCardinalityFinding,
    RelationshipCardinalityReport,
)

__all__ = [
    "is_untrusted_hop",
    "mixes_untrusted_branch",
    "determined_through_pin",
    "untrusted_branch",
    "refuse_untrusted_inputs",
    "provably_fans",
    "safe_reachable",
    "may_inline_crossing_inputs",
    "audit_relationship_safety",
    "RelationshipSafetyFinding",
]


def may_inline_crossing_inputs(crossed_paths: Sequence[tuple]) -> bool:  # NOSONAR(S1172) — crossed_paths is the documented seam; the cardinality-aware decision reads it, hardcoded False until then.
    """Whether a crossing-input local aggregate may stay inline in the host base.
    Hardcoded ``False`` (always a producer); the seam that will flip."""
    return False


def is_untrusted_hop(*, edge: OrientedRelationship, target: SlayerDataset) -> bool:
    """A provably to-one hop that is not trusted: lowered without assuming its arity."""
    return provably_to_one(edge=edge, target_dataset=target) and not trusted_to_one(edge=edge, target_dataset=target)


def untrusted_branch(
    *, root: SlayerDataset, path: KeyPath, datasets_by_name: Dict[str, SlayerDataset],
) -> Optional[KeyPath]:
    """``path``'s canonical prefix through its first untrusted to-one hop from ``root``; ``None`` when it crosses none."""
    try:
        chain = follow(root=root, path=path, datasets_by_name=datasets_by_name) or []
    except AmbiguousRelationshipPathError:
        return None
    for i, edge in enumerate(chain):
        target = datasets_by_name.get(edge.to)
        if target is not None and is_untrusted_hop(edge=edge, target=target):
            return canonical_path(chain[: i + 1])
    return None


def mixes_untrusted_branch(
    key: ValueKey, *, root_dataset: SlayerDataset, host_dataset: SlayerDataset, bundle: ResolvedSourceBundle,
) -> bool:
    """Whether ``key`` reads an untrusted to-one branch together with anything outside it (the root's own fields,
    another branch, a value attached through a branch column): no distinct projection of one branch evaluates it once
    per row."""
    datasets = bundle.datasets_by_name
    groups: set = set()
    for r in walk_value_keys(key):
        if not isinstance(r, (FieldKey, FieldSqlKey, StarKey)):
            continue
        closure = key_closure(key=r, anchor_dataset=host_dataset, anchor_relation=host_dataset.name, bundle=bundle)
        for path in _effective_dependency_paths(closure or (), key_host_path(r)):
            groups.add(untrusted_branch(root=root_dataset, path=path, datasets_by_name=datasets) if path else None)
    return len(groups) > 1 and any(g is not None for g in groups)


def determined_through_pin(*, key: ValueKey, root: SlayerDataset, bundle: ResolvedSourceBundle) -> bool:
    """Whether ``key``, read from ``root``, reaches a field through an alias ``root``'s aliases pin: the joined relation
    may still repeat ``root``'s rows, so no join of them to it evaluates ``key`` once per row."""
    datasets = bundle.datasets_by_name
    for r in walk_value_keys(key):
        if not isinstance(r, (FieldKey, FieldSqlKey, StarKey)):
            continue
        closure = key_closure(key=r, anchor_dataset=root, anchor_relation=root.name, bundle=bundle)
        for path in _effective_dependency_paths(closure or (), key_host_path(r)):
            try:
                chain = follow(root=root, path=path, datasets_by_name=datasets) or []
            except AmbiguousRelationshipPathError:
                continue
            if pinned_hops(chain=chain, datasets_by_name=datasets):
                return True
    return False


def untrusted_input_hop(
    *, agg: AggregateKey, host: SlayerDataset, bundle: ResolvedSourceBundle, homes: AggregateHomes,
) -> Optional[Tuple[str, str]]:
    """The first provably but untrusted to-one hop ``agg``'s inputs cross from its home, as ``(from, to)``; ``None``
    when an input also crosses an unproven hop, which every mode refuses."""
    target_path = homes.of(agg).path if homes.target_rooted(agg) else ()
    closure = aggregate_input_closure(key=agg, anchor_dataset=host, anchor_relation=host.name, bundle=bundle)
    datasets = bundle.datasets_by_name
    try:
        home_chain = follow(root=host, path=target_path, datasets_by_name=datasets) if target_path else []
    except AmbiguousRelationshipPathError:
        return None
    home = datasets.get(home_chain[-1].to) if home_chain else host
    if home is None:
        return None
    hops = [_path_hops(root=home, path=path[len(target_path):], datasets_by_name=datasets)
            for path in closure or () if path[:len(target_path)] == target_path and len(path) > len(target_path)]
    if any(h is None for h in hops):
        return None
    return next((h[0] for h in hops if h), None)


def _path_hops(
    *, root: SlayerDataset, path: KeyPath, datasets_by_name: Dict[str, SlayerDataset],
) -> Optional[List[Tuple[str, str]]]:
    """``path``'s untrusted to-one hops in order; ``None`` when a hop is unproven or the path is ambiguous."""
    try:
        chain = follow(root=root, path=path, datasets_by_name=datasets_by_name) or []
    except AmbiguousRelationshipPathError:
        return None
    if not all(to_one_hops(chain=chain, datasets_by_name=datasets_by_name)):
        return None
    # A pinned hop is evaluated by association, which assumes no arity.
    pinned = pinned_hops(chain=chain, datasets_by_name=datasets_by_name)
    return [(edge.source_dataset, edge.to) for i, edge in enumerate(chain)
            if i not in pinned and not trusted_to_one(edge=edge, target_dataset=datasets_by_name[edge.to])]


def refuse_untrusted_inputs(
    *, roots: Iterable[ValueKey], host: Optional[SlayerDataset], bundle: ResolvedSourceBundle,
    homes: AggregateHomes, grain: Grain,
) -> None:
    """Under ``to_many_handling: "error"``, refuse an aggregate or transform reading an input across an untrusted
    to-one hop: a key the grain determines but does not name is one (semantics Axiom 13)."""
    if host is None:
        return
    for root in roots:
        for k, host_judged in _judged_keys(root, host_judged=True):
            for hop in _untrusted_hops(k, host_judged=host_judged, host=host, bundle=bundle, homes=homes, grain=grain):
                check_inputs_trusted(alias=key_display(k), hop=hop)


def _untrusted_hops(
    k: ValueKey, *, host_judged: bool, host: SlayerDataset, bundle: ResolvedSourceBundle, homes: AggregateHomes,
    grain: Grain,
) -> Iterator[Optional[Tuple[str, str]]]:
    """``k``'s input hop, then, when the host judges its grain, its carried-key hop."""
    if isinstance(k, AggregateKey) and k in homes.by_key:
        yield untrusted_input_hop(agg=k, host=host, bundle=bundle, homes=homes)
        if host_judged and not is_reaggregation_key(k):
            yield _carried_key_hop(k.partition_keys or (), host=host, grain=grain, bundle=bundle)
    elif host_judged and (cell_keys := cell_read_keys(k)):
        yield _carried_key_hop(cell_keys, host=host, grain=grain, bundle=bundle)


def _judged_keys(key: ValueKey, *, host_judged: bool) -> Iterator[Tuple[ValueKey, bool]]:
    """``key``'s nodes, each with whether the host judges its grain: a re-aggregation's operand dataset judges its
    own outer keys' grains."""
    yield key, host_judged
    outer = (key.partition_keys or ()) if is_reaggregation_key(key) else ()
    for c in (key.ungrained() if is_reaggregation_key(key) else key).children():
        yield from _judged_keys(c, host_judged=host_judged)
    for p in outer:
        yield from _judged_keys(p, host_judged=False)


def _carried_key_hop(
    keys: Iterable[ValueKey], *, host: SlayerDataset, grain: Grain, bundle: ResolvedSourceBundle,
) -> Optional[Tuple[str, str]]:
    """The first untrusted to-one hop a key the grain determines but does not name is pinned across."""
    member = grain_member(grain)
    for pk in keys:
        if member(pk) or grain_witness(
                key=pk, grain=grain, host_dataset=host, datasets_by_name=bundle.datasets_by_name, bundle=bundle,
        ) is not None:
            continue
        hop = _untrusted_key_hop(pk, host=host, bundle=bundle, member=member)
        if hop is not None:
            return hop
    return None


def _untrusted_key_hop(
    key: ValueKey, *, host: SlayerDataset, bundle: ResolvedSourceBundle, member: Callable[[ValueKey], bool],
) -> Optional[Tuple[str, str]]:
    """The first untrusted to-one hop a field of ``key`` no grain member names is pinned across from ``host``, a
    derived field's definition included."""
    for r in walk_value_keys(key):
        if not isinstance(r, (FieldKey, FieldSqlKey)) or member(r):
            continue
        closure = key_closure(key=r, anchor_dataset=host, anchor_relation=host.name, bundle=bundle) or ()
        for path in closure:
            hops = _path_hops(root=host, path=path, datasets_by_name=bundle.datasets_by_name)
            if hops:
                return hops[0]
    return None


def provably_fans(*, edge: OrientedLike, target_dataset: SlayerDataset) -> bool:
    """Is ``edge`` provably fanning onto ``to`` in its orientation?
    True iff it is NOT provably many-to-one and its declared cardinality is
    ``one_to_many``/``many_to_many`` — proof beats a contradictory to-many
    declaration, so a reverse-PK-covered or undeclared hop is unproven, not
    fanning (absence of a target unique key permits a fan but does not prove one)."""
    if provably_to_one(edge=edge, target_dataset=target_dataset):
        return False
    return edge.cardinality in (
        RelationshipCardinality.ONE_TO_MANY, RelationshipCardinality.MANY_TO_MANY,
    )


def _rows_of(*, relation: SlayerDataset, rows: str) -> Optional[FrozenSet[str]]:
    """The aliases of joined ``relation`` whose rows, or joint rows, dataset ``rows`` holds."""
    for members, name in relation.joint_rows.items():
        if name == rows:
            return members
    return next((frozenset({j.name}) for j in relation.relationships
                 if j.to == rows and j.name in relation.joined_aliases), None)


def pinned_hops(*, chain: Sequence[OrientedRelationship], datasets_by_name: Mapping[str, SlayerDataset]) -> Set[int]:
    """The hops of ``chain`` that step from aliases' rows into their joined relation, or out of it to rows of aliases
    those pin (semantics Axiom 16): each such pair is to-one."""
    out: Set[int] = set()
    for i, (back, ahead) in enumerate(zip(chain, chain[1:])):
        relation = datasets_by_name.get(back.to)
        if relation is None or relation.repetition is None or ahead.source_dataset != relation.name:
            continue
        home = _rows_of(relation=relation, rows=back.source_dataset)
        reached = _rows_of(relation=relation, rows=ahead.to)
        if home is not None and reached is not None and reached <= relation.repetition.closure(home):
            out.update((i, i + 1))
    return out


def to_one_hops(
    *, chain: Sequence[OrientedRelationship], datasets_by_name: Mapping[str, SlayerDataset], pins: bool = True,
) -> List[bool]:
    """Each hop of ``chain`` as provably many-to-one or not: the one judgement of a hop chain. A hop to an unknown
    dataset is not. ``pins`` off judges each hop alone."""
    pinned = pinned_hops(chain=chain, datasets_by_name=datasets_by_name) if pins else set()
    out: List[bool] = []
    for i, edge in enumerate(chain):
        target = datasets_by_name.get(edge.to)
        out.append(target is not None and (i in pinned or provably_to_one(edge=edge, target_dataset=target)))
    return out


def safe_reachable(
    *,
    root: SlayerDataset,
    path: Sequence[PathToken],
    datasets_by_name: dict[str, SlayerDataset],
    pins: bool = True,
) -> bool:
    """Is the (possibly composed) ``path`` a reachable chain of provably many-to-one hops
    from ``root``? Any declared edge traverses in either orientation; an unresolvable
    hop fails the walk. Empty path is safe. An ambiguous hop raises."""
    chain = follow(root=root, path=path, datasets_by_name=datasets_by_name)
    return chain is not None and all(to_one_hops(chain=chain, datasets_by_name=datasets_by_name, pins=pins))


class RelationshipSafetyFinding(BaseModel):
    """One audit record per declared edge: the provability of both orientations
    plus, when the declared (forward) orientation is unproven, its
    consequence and remedies. Detection contradictions are separate findings."""

    data_source: str
    dataset: str
    to: str
    message: str
    severity: str = "warning"
    forward_provably_to_one: bool = False
    reverse_provably_to_one: bool = False
    contradiction: bool = False


_UNPROVEN_REMEDY = (
    "declare `cardinality` many_to_one/one_to_one, declare a covering unique "
    "key on the target, or run cardinality detection"
)


def audit_relationship_safety(
    *,
    datasets: Sequence[SlayerDataset],
    detection: Optional[RelationshipCardinalityReport] = None,
) -> list[RelationshipSafetyFinding]:
    """One finding per declared edge, recording both orientations' provability.
    The forward-unproven edges carry their consequence and remedies;
    data-contradicted declarations are appended as separate error findings."""
    # Relationships resolve within the parent dataset's datasource — no cross-datasource shadowing.
    datasets_by_key = {(m.data_source, m.name): m for m in datasets}
    findings: list[RelationshipSafetyFinding] = []
    for dataset in datasets:
        for relationship in dataset.relationships:
            target = datasets_by_key.get((dataset.data_source, relationship.to))
            if target is not None:
                findings.extend(_key_findings(dataset=dataset, relationship=relationship, target=target))
                findings.append(_edge_finding(dataset=dataset, relationship=relationship, target=target))
    if detection is not None:
        findings.extend(
            _contradiction_finding(finding)
            for finding in detection.findings
            if finding.verdict is CardinalityVerdict.CONTRADICTS_HARD
        )
    return findings


def _key_findings(
    *, dataset: SlayerDataset, relationship: DatasetRelationship, target: SlayerDataset,
) -> list[RelationshipSafetyFinding]:
    """An error finding per key that is not a declared base field on its side."""
    errors = [
        relationship_key_error(dataset=dataset.name, target=relationship.to, key=key,
                       side=side.name, fields=side.fields)
        for pair in relationship.column_pairs
        for key, side in zip(pair, (dataset, target))
    ]
    return [
        RelationshipSafetyFinding(
            data_source=dataset.data_source, dataset=dataset.name,
            to=relationship.to, message=str(err), severity="error",
        )
        for err in errors if err is not None
    ]


def _edge_finding(
    *, dataset: SlayerDataset, relationship: DatasetRelationship, target: SlayerDataset
) -> RelationshipSafetyFinding:
    """Provability of one declared edge in both orientations. Picks THIS
    declaration by position (never by pairs — parallel edges may share them)."""
    idx = next(i for i, j in enumerate(j for j in dataset.relationships if j.to == relationship.to)
               if j is relationship)
    fwd_edge = edges_between(source=dataset, target=target)[idx]
    back = edges_between(source=target, target=dataset)
    rev_edge = back[len(back) - sum(1 for j in dataset.relationships if j.to == relationship.to) + idx]
    fwd_ok = provably_to_one(edge=fwd_edge, target_dataset=target)
    rev_ok = provably_to_one(edge=rev_edge, target_dataset=dataset)
    if fwd_ok:
        message = (
            f"Relationship {dataset.name} → {relationship.to} is provably "
            f"to-one; the reverse hop "
            f"{relationship.to} → {dataset.name} "
            f"{'is provably to-one' if rev_ok else 'fans out'}."
        )
    else:
        message = (
            f"Relationship {dataset.name} → {relationship.to} is unproven: "
            f"dimensions across it are associated (cells may overlap; "
            f"partition_by=[] repeats the total instead) and "
            f"aggregation inputs across it are refused. Remedies: {_UNPROVEN_REMEDY}."
        )
    return RelationshipSafetyFinding(
        data_source=dataset.data_source,
        dataset=dataset.name,
        to=relationship.to,
        message=message,
        severity="warning" if not fwd_ok else "info",
        forward_provably_to_one=fwd_ok,
        reverse_provably_to_one=rev_ok,
    )


def _contradiction_finding(finding: RelationshipCardinalityFinding) -> RelationshipSafetyFinding:
    return RelationshipSafetyFinding(
        data_source=finding.data_source,
        dataset=finding.dataset,
        to=finding.to,
        message=(
            f"Relationship {finding.dataset} → {finding.to} declares "
            f"{finding.stored}, but cardinality detection contradicts "
            f"it (observed {finding.detected})."
        ),
        severity="error",
        contradiction=True,
    )


# ---------------------------------------------------------------------------
# Attributability / re-rooting analysis shared by binding, elaboration and compilation
# ---------------------------------------------------------------------------



def key_host_path(key: ValueKey) -> KeyPath:
    if isinstance(key, TimeTruncKey):
        return source_anchor_path(key)
    return tuple(getattr(key, "path", ()) or ())


def _common_prefix_len(a: KeyPath, b: KeyPath) -> int:
    """Shared prefix length; token equality is edge identity on canonical paths."""
    n = 0
    for x, y in zip(a, b):
        if x != y:
            break
        n += 1
    return n


def _route_via_common_prefix(
    *, host_name: str, target_path: KeyPath, host_path: KeyPath,
    datasets_by_name: Dict[str, SlayerDataset],
) -> KeyPath:
    """The route from the aggregate's root (at ``target_path``) to a
    host-coordinate ``host_path`` (both canonical): step back only to the two paths'
    longest common prefix — the reversed per-hop tokens of ``target_path`` past
    it — then forward along ``host_path``'s own suffix (an empty ``host_path`` gives
    the reverse path back to the host); an ambiguous reverse hop propagates."""
    host_dataset = datasets_by_name.get(host_name)
    host_token = host_dataset.spelling if host_dataset is not None else host_name
    if host_dataset is None or not target_path:
        return (host_token, *host_path)
    chain = follow(root=host_dataset, path=target_path, datasets_by_name=datasets_by_name)
    if chain is None:
        return (host_token, *host_path)
    cp = _common_prefix_len(target_path, host_path)
    reverse_suffix = tuple(reversed([reverse_token(edge) for edge in chain[cp:]]))
    return (*reverse_suffix, *host_path[cp:])


def spine_routes(
    *, dataset: SlayerDataset, datasets_by_name: dict[str, SlayerDataset], cap: int = 2,
) -> list[list[OrientedRelationship]]:
    """Up to ``cap`` minimal routes ``dataset → time_spine`` over provably to-one addressable hops."""
    return [list(r.edges) for r in routes(
        root=dataset, target=TIME_SPINE_DATASET, datasets_by_name=datasets_by_name,
        hop_filter=HopFilter.TO_ONE, cap=cap, shortest_only=True,
    )]


def fanning_spine_routes(
    *, dataset: SlayerDataset, datasets_by_name: dict[str, SlayerDataset], cap: int = 2,
) -> list[list[OrientedRelationship]]:
    """Up to ``cap`` nearest routes ``dataset → time_spine`` crossing a fanning or unproven hop, never a product hop:
    its fanning axes (Axiom 15)."""
    # An axis is another dataset's: the route reaches it before its final hop into the spine.
    def admit(edge: OrientedRelationship) -> bool:
        return not edge.product and not (edge.source_dataset == dataset.name and edge.to == TIME_SPINE_DATASET)

    return [list(r.edges) for r in routes(root=dataset, target=TIME_SPINE_DATASET, datasets_by_name=datasets_by_name,
                                          hop_filter=HopFilter.ALL, cap=cap, shortest_only=True, admit_edge=admit)]


def fanning_route_error(*, dataset: str, routes: list[list[OrientedRelationship]]) -> UnresolvableDimensionRelationshipError:
    """The ambiguous-spine-route error for tied fanning axes, each spelled as its fact's time column."""
    spelled = [".".join((dataset, *map(display_token, canonical_path(r[:-1])), r[-1].column_pairs[0][0]))
               for r in routes]
    return UnresolvableDimensionRelationshipError(
        reference=f"{dataset}.{TIME_SPINE_FIELD}", root_dataset=TIME_SPINE_DATASET,
        reason="equal-distance fanning axes to the time spine: " + ", ".join(spelled)
        + "; query one of them as a time dimension instead of the spine",
    )


def spine_route_error(*, dataset: str, routes: list[list[OrientedRelationship]], leaf: str) -> UnresolvableDimensionRelationshipError:
    """The ambiguous-spine-route error, naming each tied route from the spine."""
    return UnresolvableDimensionRelationshipError(
        reference=f"{dataset}.{leaf}", root_dataset=TIME_SPINE_DATASET,
        reason=f"equal-length routes join {dataset} to the time spine: " + ", ".join(
            ".".join((TIME_SPINE_DATASET, *(display_token(reverse_token(e)) for e in reversed(r)))) for r in routes
        ) + "; give the dataset a default_time_dimension, or query its facts through one of the routes",
    )


def _factor_free(datasets_by_name: Dict[str, SlayerDataset]) -> Dict[str, SlayerDataset]:
    return {n: m.as_population_factor(False) if m.population_spine else m for n, m in datasets_by_name.items()}


def _is_product_path(host_path: KeyPath, *, host_name: Optional[str], datasets_by_name: Dict[str, SlayerDataset]) -> bool:
    """``host_path`` starts at the population's product hop to the spine."""
    host = datasets_by_name.get(host_name) if host_name is not None else None
    return host is not None and _crosses_product(host_path, host=host, datasets_by_name=datasets_by_name)


def _crosses_product(path: KeyPath, *, host: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset]) -> bool:
    """``path`` starts at spine population ``host``'s product hop."""
    return host.population_spine and reaches_spine(root=host, path=path[:1], datasets_by_name=datasets_by_name)


def reads_population_spine(
    key: ValueKey, *, host: Optional[SlayerDataset], datasets_by_name: Dict[str, SlayerDataset],
) -> bool:
    """``key`` reads a spine population's product hop (the spine as the population sees it)."""
    return host is not None and any(
        isinstance(r, FieldKey) and _crosses_product(r.path, host=host, datasets_by_name=datasets_by_name)
        for r in walk_value_keys(key)
    )


def home_spine_route(
    *, root_dataset: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset], leaf: str = TIME_SPINE_FIELD,
    fanning: bool = False,
) -> Optional[KeyPath]:
    """The home's canonical route to the spine — its nearest to-one one, else (``fanning``) its nearest fanning axis;
    ``None`` without one; equal distances raise."""
    universe = {**_factor_free(datasets_by_name)}
    home = universe.get(root_dataset.name, root_dataset.as_population_factor(False))
    universe[home.name] = home
    routes = spine_routes(dataset=home, datasets_by_name=universe)
    if len(routes) > 1:
        raise spine_route_error(dataset=home.name, routes=routes, leaf=leaf)
    # Only a dataset without an axis of its own reaches the spine across a fanning axis.
    if routes or not fanning or axis_field(home) is not None:
        return canonical_path(routes[0]) if routes else None
    fanned = fanning_spine_routes(dataset=home, datasets_by_name=universe)
    if len(fanned) > 1:
        raise fanning_route_error(dataset=home.name, routes=fanned)
    return canonical_path(fanned[0]) if fanned else None


def attributable_from_root(
    *, host_path: KeyPath, target_path: KeyPath,
    root_dataset: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
    host_name: Optional[str] = None, pins: bool = True,
) -> bool:
    """Is a host-coordinate path attributable from the aggregate's root over provably many-to-one hops only? ``pins``
    off asks it of each hop alone: a pinned alias is determined, yet a row of the relation may hold it without a row
    of the root."""
    tp, hp = tuple(target_path), tuple(host_path)
    if _is_product_path(hp, host_name=host_name, datasets_by_name=datasets_by_name) or (
        not tp and _crosses_product(hp, host=root_dataset, datasets_by_name=datasets_by_name)
    ):
        return home_spine_route(root_dataset=root_dataset, datasets_by_name=datasets_by_name) is not None
    if hp[: len(tp)] == tp:
        return safe_reachable(
            root=root_dataset, path=hp[len(tp):], datasets_by_name=datasets_by_name, pins=pins,
        )
    if host_name is None or (tp and host_name == tp[0]):
        return False
    if hp and not _common_prefix_len(tp, hp) and safe_reachable(
        root=root_dataset, path=hp, datasets_by_name=datasets_by_name, pins=pins,
    ):
        return True
    route = _route_via_common_prefix(
        host_name=host_name, target_path=tp, host_path=hp,
        datasets_by_name=datasets_by_name,
    )
    return safe_reachable(
        root=root_dataset, path=route, datasets_by_name=datasets_by_name, pins=pins,
    )


def _effective_dependency_paths(
    closure: Tuple[KeyPath, ...], own: KeyPath,
) -> List[KeyPath]:
    """The paths a reference actually depends on, for attributability /
    determination: the MAXIMAL closure paths (a full derived crossing, not the
    intermediate relationship prefixes the join builder needs) plus the reference's OWN
    path always (a host-declared derived field's ``()`` host-locality, which a
    maximal filter would swallow as a prefix)."""
    paths = set(closure)
    maximal = [
        p for p in paths
        if not any(q != p and len(q) > len(p) and q[: len(p)] == p for q in paths)
    ]
    if own not in maximal:
        maximal.append(own)
    return maximal


def key_attributable_from_root(
    *, key: ValueKey, target_path: KeyPath, root_dataset: SlayerDataset,
    datasets_by_name: Dict[str, SlayerDataset], bundle: ResolvedSourceBundle,
    host_dataset: SlayerDataset, host_name: Optional[str] = None,
) -> bool:
    """Is every path in ``key``'s dependency closure attributable from the
    aggregate's root? A derived reference is unattributable exactly
    when its definition crosses a fanning hop; an unanalysable closure is
    unattributable (fail closed)."""
    closure = key_closure(
        key=key, anchor_dataset=host_dataset, anchor_relation=host_dataset.name,
        bundle=bundle,
    )
    if closure is None:
        return False
    return all(
        attributable_from_root(
            host_path=p, target_path=target_path, root_dataset=root_dataset,
            datasets_by_name=datasets_by_name, host_name=host_name,
        )
        for p in _effective_dependency_paths(closure, key_host_path(key))
    )


def key_broadcast_reason(
    *, key: ValueKey, target_path: KeyPath, root_dataset: SlayerDataset,
    datasets_by_name: Dict[str, SlayerDataset], bundle: ResolvedSourceBundle,
    host_dataset: SlayerDataset, host_name: Optional[str] = None,
) -> str:
    """Why ``key`` broadcasts: the first path in its dependency closure not
    attributable from the root names the fanning hop — so a derived
    fanning dimension's warning names ``region_events``, not 'unreachable'."""
    closure = key_closure(
        key=key, anchor_dataset=host_dataset, anchor_relation=host_dataset.name,
        bundle=bundle,
    )
    paths = (_effective_dependency_paths(closure, key_host_path(key))
             if closure is not None else [key_host_path(key)])
    for p in paths:
        if not attributable_from_root(
            host_path=p, target_path=target_path, root_dataset=root_dataset,
            datasets_by_name=datasets_by_name, host_name=host_name,
        ):
            return broadcast_reason(
                host_path=p, target_path=target_path, root_dataset=root_dataset,
                datasets_by_name=datasets_by_name, host_name=host_name,
            )
    return UNREACHABLE_NO_PATH


def _reads_host_spine(field: ValueKey, *, product: bool, host: Optional[SlayerDataset], root_dataset: SlayerDataset) -> bool:
    """``field`` reads the host's spine: a product hop, or a spine host's own timestamp from a non-spine root."""
    if not isinstance(field, FieldKey):
        return False
    return product or (host is not None and is_spine(host) and not is_spine(root_dataset) and not field.path
                       and field.leaf == TIME_SPINE_FIELD)


def _onto_home_spine(
    r: ValueKey, field: FieldKey, *, root_dataset: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
) -> Optional[ValueKey]:
    """``r`` re-read through the home's own spine route: its axis, else its fanning axis (Axiom 15)."""
    route = home_spine_route(root_dataset=root_dataset, datasets_by_name=datasets_by_name, fanning=True)
    if route is None:
        return None
    moved = field.model_copy(update={"path": route})
    return moved if isinstance(r, FieldKey) else r.model_copy(update={"source": moved})


def _resolved_by_root_sibling(
    *, hp: KeyPath, via_host: KeyPath, target_path: KeyPath, root_dataset: SlayerDataset,
    datasets_by_name: Dict[str, SlayerDataset],
) -> bool:
    """The host route is unsafe, but the root reaches the sibling through its own relationship."""
    if not hp or _common_prefix_len(target_path, hp):
        return False
    return not safe_reachable(root=root_dataset, path=via_host, datasets_by_name=datasets_by_name) and safe_reachable(
        root=root_dataset, path=hp, datasets_by_name=datasets_by_name,
    )


def _reroot_leaf_via_host(
    r: ValueKey, *, target_path: KeyPath, root_dataset: SlayerDataset,
    datasets_by_name: Dict[str, SlayerDataset], host_name: str,
) -> Optional[ValueKey]:
    if not isinstance(r, (FieldKey, FieldSqlKey, StarKey, TimeTruncKey)):
        return None
    if isinstance(r, TimeTruncKey) and not isinstance(r.source, (FieldKey, FieldSqlKey)):
        return None  # an expression's leaves reroot one by one
    hp = key_host_path(r)
    field = r.source if isinstance(r, TimeTruncKey) else r
    product = isinstance(field, FieldKey) and _is_product_path(hp, host_name=host_name, datasets_by_name=datasets_by_name)
    if _reads_host_spine(field, product=product, host=datasets_by_name.get(host_name), root_dataset=root_dataset):
        moved = _onto_home_spine(r, cast(FieldKey, field), root_dataset=root_dataset,
                                 datasets_by_name=datasets_by_name)
        if moved is not None:
            return moved
        if product:
            return r
    if hp[: len(target_path)] == target_path:
        return None  # reroot_value_key strips the prefix
    if target_path and host_name == target_path[0]:
        return None
    via_host = _route_via_common_prefix(
        host_name=host_name, target_path=target_path, host_path=hp,
        datasets_by_name=datasets_by_name,
    )
    if _resolved_by_root_sibling(hp=hp, via_host=via_host, target_path=target_path, root_dataset=root_dataset,
                                 datasets_by_name=datasets_by_name):
        return None  # resolved through the root's own relationship to the sibling
    if isinstance(r, TimeTruncKey):
        return r.model_copy(update={
            "source": cast(FieldKey | FieldSqlKey, r.source).model_copy(update={"path": via_host}),
        })
    return r.model_copy(update={"path": via_host})


_RerootableT = TypeVar("_RerootableT", bound=ValueKey)
_PATH_LEAVES = (FieldKey, FieldSqlKey, StarKey)


def reroot_from_root(
    key: _RerootableT, *, target_path: KeyPath, root_dataset: SlayerDataset,
    datasets_by_name: Dict[str, SlayerDataset], host_name: str,
) -> _RerootableT:
    """Re-anchor a host-coordinate key into the root's coordinates, per leaf, by the same rules ``attributable_from_root`` proves safety with."""
    tp = tuple(target_path)
    mapping: Dict[ValueKey, ValueKey] = {}
    for r in walk_value_keys(key):
        # A field bucket reroots whole (substitute matches it pre-order, so its
        # inner-field entry is inert); an expression bucket's leaves reroot alone.
        rerooted = _reroot_leaf_via_host(
            r, target_path=tp, root_dataset=root_dataset,
            datasets_by_name=datasets_by_name, host_name=host_name,
        )
        if rerooted is not None:
            mapping[r] = rerooted
        elif isinstance(r, _PATH_LEAVES):
            mapping[r] = reroot_value_key(r, target_path=tp)
    for w in reversed(list(walk_value_keys(key))):  # innermost first
        if is_query_window(w) and w not in mapping:
            # A query window's anchor reroots as a field at its route does.
            probe = FieldKey(path=w.anchor, leaf=w.function)
            moved = _reroot_leaf_via_host(probe, target_path=tp, root_dataset=root_dataset,
                                          datasets_by_name=datasets_by_name, host_name=host_name)
            rerooted_probe = moved or reroot_value_key(probe, target_path=tp)
            assert isinstance(rerooted_probe, FieldKey)
            anchor = rerooted_probe.path
            mapping[w] = substitute_value_keys(w, mapping).model_copy(update={"anchor": anchor})
    # One pass, each host leaf mapped once: a stripped leaf equal to a host key
    # is never re-mapped, a via-host leaf never stripped.
    return lower_axis_hops(
        substitute_value_keys(key, mapping), root_dataset=root_dataset, datasets_by_name=datasets_by_name,
    )


def lower_axis_hops(
    key: _RerootableT, *, root_dataset: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
) -> _RerootableT:
    """The spine field reached over an axis edge is the axis field itself (never a join)."""
    universe = _factor_free(datasets_by_name)
    root = universe.get(root_dataset.name, root_dataset)
    mapping: Dict[ValueKey, ValueKey] = {}
    for r in walk_value_keys(key):
        if not (isinstance(r, FieldKey) and r.path and r.leaf == TIME_SPINE_FIELD):
            continue
        try:
            chain = follow(root=root, path=r.path, datasets_by_name=universe)
        except AmbiguousRelationshipPathError:
            continue
        if not chain or chain[-1].to != TIME_SPINE_DATASET or is_product_edge(chain[-1]):
            continue
        owner = universe.get(chain[-1].source_dataset)
        axis = chain[-1].column_pairs[0][0]
        mapping[r] = (
            field_default_key(path=r.path[:-1], leaf=axis, base=owner)
            if owner is not None else FieldKey(path=r.path[:-1], leaf=axis)
        )
    return substitute_value_keys(key, mapping) if mapping else key


UNREACHABLE_NO_PATH = "unreachable from the aggregate's root (no relationship path from it)"


def _hop_walk_reason(
    *, root_dataset: SlayerDataset, path: KeyPath,
    datasets_by_name: Dict[str, SlayerDataset],
) -> Optional[str]:
    """Walk ``path`` from ``root_dataset`` (bidirectional): the
    fanning/unproven-hop reason if the path resolves but a hop is not provably
    many-to-one, else ``None`` (an unresolvable/ambiguous path is unreachable)."""
    try:
        chain = follow(root=root_dataset, path=path, datasets_by_name=datasets_by_name)
    except AmbiguousRelationshipPathError:
        return None
    if chain is None:
        return None
    for i, (edge, to_one) in enumerate(zip(chain, to_one_hops(chain=chain, datasets_by_name=datasets_by_name))):
        if edge.to not in datasets_by_name:
            return None
        if not to_one:
            token = path[i] if i < len(path) else edge.to
            return f"crosses a fanning or unproven relationship hop to {token}"
    return None


def broadcast_reason(
    *, host_path: KeyPath, target_path: KeyPath,
    root_dataset: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
    host_name: Optional[str] = None,
) -> str:
    """Why a dimension broadcasts: crosses an unproven/fanning relationship hop (forward
    from the root, or back through the reverse hop), or unreachable if no path."""
    tp, hp = tuple(target_path), tuple(host_path)
    if _is_product_path(hp, host_name=host_name, datasets_by_name=datasets_by_name):
        return f"{root_dataset.name} has no route to the time spine"
    if hp[: len(tp)] == tp:
        reason = _hop_walk_reason(
            root_dataset=root_dataset, path=hp[len(tp):], datasets_by_name=datasets_by_name,
        )
        return reason or UNREACHABLE_NO_PATH
    # Off the forward path: reachable only back through the reverse (fanning) hop?
    if host_name is not None and not (tp and host_name == tp[0]):
        route = _route_via_common_prefix(
            host_name=host_name, target_path=tp, host_path=hp,
            datasets_by_name=datasets_by_name,
        )
        reason = _hop_walk_reason(
            root_dataset=root_dataset, path=route, datasets_by_name=datasets_by_name,
        )
        if reason is not None:
            return reason
    return UNREACHABLE_NO_PATH


def assert_partition_key_analysable(
    *, pk: ValueKey, label: QueryPart, scope: DatasetScope, bundle: ResolvedSourceBundle,
) -> None:
    """An aggregate's partition key fails closed in every mode only when a reference's closure is unanalysable from
    that reference's anchor (Principle 1); an unattributable one resolves at the mode gate."""
    host_m = scope.population
    if host_m is None:
        return
    universe = {**bundle.datasets_by_name, host_m.name: host_m}
    for r in _grain_references(pk):
        spelling = r.anchor if r.anchor is not None else (host_m.name, *r.path)
        anchor = universe.get(spelling[0]) if isinstance(spelling[0], str) else None
        if anchor is None:
            continue
        at_anchor = r.model_copy(update={"path": spelling[1:], "anchor": None})
        check_partition_key_analysable(
            label=label, pk=pk,
            analysable=key_closure(
                key=at_anchor, anchor_dataset=anchor, anchor_relation=anchor.name, bundle=bundle.rerooted(anchor),
            ) is not None,
        )


def _grain_references(key: ValueKey) -> Iterator[FieldKey | FieldSqlKey]:
    """A grain key's own references: a nested aggregate contributes its grain keys, never its interior."""
    if isinstance(key, (FieldKey, FieldSqlKey)):
        yield key
    elif isinstance(key, AggregateKey):
        for p in key.partition_keys or ():
            yield from _grain_references(p)
    elif isinstance(key, TransformKey):
        for p in (*key.partition_keys, *((key.time_key,) if key.time_key is not None else ())):
            yield from _grain_references(p)
    else:
        for c in key.children():
            yield from _grain_references(c)


def shared_relationship_key_reroot(
    *, key: ValueKey, target_path: KeyPath, host_dataset: SlayerDataset,
    datasets_by_name: Dict[str, SlayerDataset],
) -> Optional[ValueKey]:
    """A host-local dimension that IS a source-side relationship key of the single hop to the root: return the root's target-side key, else ``None``."""
    leaf = _grain_leaf_name(key)
    if leaf is None or key_host_path(key) or len(target_path) != 1:
        return None
    try:
        edge = resolve_hop(
            current=host_dataset, token=target_path[0],
            datasets_by_name=datasets_by_name,
        )
    except AmbiguousRelationshipPathError:
        return None
    root_dataset = datasets_by_name.get(edge.to) if edge is not None else None
    if edge is None or root_dataset is None:
        return None
    for src, tgt in edge.column_pairs:
        if src == leaf:
            return field_default_key(path=(), leaf=tgt, base=root_dataset)
    return None


def grain_member_attributable(
    *, key: ValueKey, target_path: KeyPath, root_dataset: SlayerDataset,
    datasets_by_name: Dict[str, SlayerDataset], bundle: ResolvedSourceBundle,
    host_dataset: SlayerDataset, host_name: Optional[str] = None,
) -> bool:
    """Is a grain member attributable from the aggregate's root? It is when the root determines it (Axioms 2.3, 5,
    7): each field or star it reads, judged on its dependency closure, is attributable; a bucket defers to its source
    and an aggregate to its grain. A member reading nothing is not."""
    read: List[ValueKey] = []

    def attributable(leaf: ValueKey) -> bool:
        read.append(leaf)
        return key_attributable_from_root(
            key=leaf, target_path=target_path, root_dataset=root_dataset, datasets_by_name=datasets_by_name,
            bundle=bundle, host_dataset=host_dataset, host_name=host_name,
        )

    witness = undetermined_witness(
        key=key, leaf_determined=attributable, anchor_dataset=host_dataset, bundle=bundle,
        is_member=lambda k: isinstance(k, StarKey) and attributable(k),
    )
    return witness is None and bool(read)


def _grain_leaf_name(key: ValueKey) -> Optional[str]:
    """The field name a field-ish grain member / dimension names, else None."""
    if isinstance(key, FieldKey):
        return key.leaf
    if isinstance(key, FieldSqlKey):
        return key.field_name
    return None


def undetermined_witness(
    *, key: ValueKey, leaf_determined: Callable[[ValueKey], bool],
    anchor_dataset: Optional[SlayerDataset], bundle: ResolvedSourceBundle,
    is_member: Callable[[ValueKey], bool] = lambda _k: False,
    _visiting: frozenset = frozenset(),
) -> Optional[ValueKey]:
    """The first sub-key of ``key`` not determined, else ``None`` — determination
    closed under row-level combination (Axiom 2.2); unknown kinds fail closed."""
    if is_member(key) or isinstance(key, LiteralKey):
        return None
    if isinstance(key, (FieldKey, FieldSqlKey)) and leaf_determined(key):
        return None
    visiting = _visiting
    if isinstance(key, FieldSqlKey) and key not in _visiting:
        if anchor_dataset is None:
            return key
        operands = _own_row_operands(
            key, refs=definition_refs(key=key, anchor_dataset=anchor_dataset, bundle=bundle))
        visiting = _visiting | {key}
    else:
        operands = _determination_operands(key)
    if operands is None:
        return key
    for operand in operands:
        witness = undetermined_witness(
            key=operand, leaf_determined=leaf_determined, anchor_dataset=anchor_dataset,
            bundle=bundle, is_member=is_member, _visiting=visiting,
        )
        if witness is not None:
            return witness
    return None


def _own_row_operands(key: FieldSqlKey, *, refs: Optional[List[ValueKey]]) -> Optional[List[ValueKey]]:
    """A derived field's definition operands, plus its own dataset's row (a ``*`` at its path) when off the anchor and
    reading no column of its own dataset: the field's row stays in its closure (engine P10)."""
    if refs is None or not key.path or any(getattr(r, "path", None) == key.path for r in refs):
        return refs
    return [*refs, StarKey(path=key.path)]


def _determination_operands(key: ValueKey) -> Optional[Iterable[ValueKey]]:
    """The operands whose determination decides ``key``'s, else ``None`` (opaque): an aggregate's grain, a
    transform's result grain (Axiom 11), an attached value's members."""
    if isinstance(key, TimeTruncKey):
        return (key.source,)
    if isinstance(key, AggregateKey):
        return key.partition_keys
    if isinstance(key, (TransformKey, AttachedKey, *SLOT_COMPOSITE_KINDS, SqlFragmentKey)):
        return key.children()
    return None


def grain_member(grain: Grain) -> Callable[[ValueKey], bool]:
    """A member of ``grain`` however anchored, or a calendar-coarser bucket of a member bucket over the same source
    (Axiom 5)."""
    members = {unanchored_leaves(g) for g in grain}
    buckets = [g for g in members if isinstance(g, TimeTruncKey)]

    def member(k: ValueKey) -> bool:
        k = unanchored_leaves(k)
        return k in members or isinstance(k, TimeTruncKey) and any(
            b.source == k.source and nests_into(b.granularity, k.granularity) for b in buckets)

    return member


def grain_witness(
    *, key: ValueKey, grain: Grain, host_dataset: Optional[SlayerDataset],
    datasets_by_name: Dict[str, SlayerDataset], bundle: ResolvedSourceBundle,
) -> Optional[ValueKey]:
    """The first sub-key of ``key`` the grain does not determine (Axiom 5), else ``None``; without a host dataset no
    field is pinned."""
    if host_dataset is None:
        return undetermined_witness(
            key=key, is_member=grain_member(grain), anchor_dataset=None, bundle=bundle,
            leaf_determined=lambda _leaf: False,
        )
    return undetermined_witness(
        key=key, is_member=grain_member(grain), anchor_dataset=host_dataset, bundle=bundle,
        leaf_determined=lambda leaf: _field_pinned(
            key=leaf, grain=grain, host_dataset=host_dataset,
            datasets_by_name=datasets_by_name, bundle=bundle,
        ),
    )


def query_grain_witness(*, scope: DatasetScope, bundle: ResolvedSourceBundle) -> GrainWitness:
    """``grain_witness`` over the query's population: the one legality predicate every key check calls."""

    def witness(*, key: ValueKey, grain: Grain) -> Optional[ValueKey]:
        return grain_witness(
            key=key, grain=grain, host_dataset=scope.population,
            datasets_by_name=bundle.datasets_by_name, bundle=bundle,
        )

    return witness


def grain_determines(
    *, key: ValueKey, grain: Grain, host_dataset: SlayerDataset,
    datasets_by_name: Dict[str, SlayerDataset],
    bundle: ResolvedSourceBundle,
) -> bool:
    """Does a dataset grain determine ``key``? (see ``grain_witness``)"""
    return grain_witness(
        key=key, grain=grain, host_dataset=host_dataset,
        datasets_by_name=datasets_by_name, bundle=bundle,
    ) is None


def _field_pinned(
    *, key: ValueKey, grain: Grain, host_dataset: SlayerDataset,
    datasets_by_name: Dict[str, SlayerDataset], bundle: ResolvedSourceBundle,
) -> bool:
    """Every dependency-closure path of a field is pinned by the grain over
    provably to-one hops; an unanalysable closure is not."""
    closure = key_closure(
        key=key, anchor_dataset=host_dataset, anchor_relation=host_dataset.name,
        bundle=bundle,
    )
    if closure is None:
        return False
    # Each dependency is pinned at its OWN depth (reseeded per hop), so check the
    # effective (maximal + own) paths — a relationship prefix is pinned implicitly by the
    # deeper walk that passes through it, never independently.
    return all(
        _path_grain_determined(
            path=p, grain=grain, host_dataset=host_dataset, datasets_by_name=datasets_by_name,
        )
        for p in _effective_dependency_paths(closure, key_host_path(key))
    )


CANNOT_BE_ANALYSED = "cannot be analysed for determination by the operand grain"


def determination_broadcast_reason(
    *, witness: ValueKey, host_dataset: SlayerDataset,
    datasets_by_name: Dict[str, SlayerDataset], bundle: ResolvedSourceBundle,
) -> str:
    """Why a dimension the operand grain does not determine broadcasts, from its witness."""
    if not isinstance(witness, (FieldKey, FieldSqlKey)) or key_closure(
        key=witness, anchor_dataset=host_dataset, anchor_relation=host_dataset.name,
        bundle=bundle,
    ) is None:
        return CANNOT_BE_ANALYSED
    if key_attributable_from_root(
        key=witness, target_path=(), root_dataset=host_dataset, datasets_by_name=datasets_by_name,
        bundle=bundle, host_dataset=host_dataset, host_name=host_dataset.name,
    ):
        return (
            f"not determined by the operand grain — add {key_display(witness)} "
            f"(or its dataset's key) to the inner partition_by="
        )
    return key_broadcast_reason(
        key=witness, target_path=(), root_dataset=host_dataset, datasets_by_name=datasets_by_name,
        bundle=bundle, host_dataset=host_dataset, host_name=host_dataset.name,
    )


def _grain_leaves(*, grain: Grain, at: KeyPath) -> set:
    return {
        leaf for g in grain
        if key_host_path(g) == at and (leaf := _grain_leaf_name(g)) is not None
    }


def _entity_seeded(*, grain: Grain, dataset: SlayerDataset, at: KeyPath) -> bool:
    """The grain pins ``dataset`` at ``at`` iff its leaves there cover a cell key (Axiom 5)."""
    here = _grain_leaves(grain=grain, at=at)
    return any(ks and set(ks) <= here for ks in dataset.cell_keys)


def grain_non_cell_keys(
    *, grain: Grain, host_dataset: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
) -> List[NonCellKey]:
    """The unique keys ``grain`` covers at a dataset it pins by no cell key: each with its members lacking non-null
    evidence."""
    out: List[NonCellKey] = []
    for at in dict.fromkeys(key_host_path(g) for g in grain if _grain_leaf_name(g) is not None):
        dataset = _dataset_at(path=at, host_dataset=host_dataset, datasets_by_name=datasets_by_name)
        if dataset is None or _entity_seeded(grain=grain, dataset=dataset, at=at):
            continue
        here = _grain_leaves(grain=grain, at=at)
        out.extend(
            NonCellKey(dataset=dataset.name, members=list(k),
                       unproven=[n for n in k if not dataset.has_non_null_evidence(n)])
            for k in dataset.unique_keys if k and set(k) <= here)
    return out


def _dataset_at(
    *, path: KeyPath, host_dataset: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
) -> Optional[SlayerDataset]:
    if not path:
        return host_dataset
    try:
        chain = follow(root=host_dataset, path=path, datasets_by_name=datasets_by_name)
    except AmbiguousRelationshipPathError:
        return None
    return datasets_by_name.get(chain[-1].to) if chain else None


def _hop_pins(
    *, edge: OrientedRelationship, tgt: SlayerDataset, grain: Grain,
    path: KeyPath, i: int, pinned_before: bool, to_one: bool,
) -> bool:
    """The target of ``edge`` (``to_one``: its chain judges it to-one) stays pinned iff it is a singleton read across
    its product hop (Axiom 3.1), its own entity key is seeded, its host-side FK fields are grain members, or the
    source was pinned and the hop is to-one."""
    src_leaves = _grain_leaves(grain=grain, at=path[:i])
    fk_seed = to_one and bool(edge.column_pairs) and all(
        src in src_leaves for src, _ in edge.column_pairs)
    return (
        edge.product == "singleton"
        or _entity_seeded(grain=grain, dataset=tgt, at=path[: i + 1])
        or fk_seed
        or (pinned_before and to_one)
    )


def _path_grain_determined(
    *, path: KeyPath, grain: Grain, host_dataset: SlayerDataset,
    datasets_by_name: Dict[str, SlayerDataset],
) -> bool:
    """One closure path of ``grain_determines``: pinned from the host over provably
    to-one hops, each hop reseeded by an entity or FK key in the grain."""
    try:
        chain = follow(root=host_dataset, path=path, datasets_by_name=datasets_by_name)
    except AmbiguousRelationshipPathError:
        return False
    if path and chain is None:
        return False
    pinned = host_dataset.singleton or _entity_seeded(grain=grain, dataset=host_dataset, at=())
    for i, (e, to_one) in enumerate(zip(chain or [], to_one_hops(chain=chain or [], datasets_by_name=datasets_by_name))):
        tgt = datasets_by_name.get(e.to)
        if tgt is None:
            return False
        pinned = _hop_pins(
            edge=e, tgt=tgt, grain=grain,
            path=path, i=i, pinned_before=pinned, to_one=to_one,
        )
    return pinned


def grain_pin_trusted(*, key: ValueKey, grain: Grain, host_dataset: SlayerDataset, bundle: ResolvedSourceBundle) -> bool:
    """Does ``grain`` pin row leaf ``key`` only through keys and hops the planner may trust (Axiom 4)?"""
    if grain_member(grain)(key):
        return True
    if not isinstance(key, (FieldKey, FieldSqlKey)):
        return False
    closure = key_closure(key=key, anchor_dataset=host_dataset, anchor_relation=host_dataset.name, bundle=bundle)
    return closure is not None and all(
        _path_pin_trusted(path=p, grain=grain, host_dataset=host_dataset, datasets_by_name=bundle.datasets_by_name)
        for p in _effective_dependency_paths(closure, key_host_path(key))
    )


def _trusted_seed(*, grain: Grain, dataset: SlayerDataset, at: KeyPath) -> bool:
    """The grain's leaves at ``at`` cover a key ``dataset`` enforces or constructs."""
    here = _grain_leaves(grain=grain, at=at)
    return is_key_set_unique(key_fields=list(here), unique_key_sets=[*dataset.enforced_keys, *dataset.constructed_keys])


def _path_pin_trusted(
    *, path: KeyPath, grain: Grain, host_dataset: SlayerDataset, datasets_by_name: Dict[str, SlayerDataset],
) -> bool:
    """``_path_grain_determined`` over trusted seeds and trusted hops only; a singleton reached by a keyed hop is
    pinned only where the hop's source is."""
    try:
        chain = follow(root=host_dataset, path=path, datasets_by_name=datasets_by_name)
    except AmbiguousRelationshipPathError:
        return False
    if path and chain is None:
        return False
    pinned = host_dataset.singleton or _trusted_seed(grain=grain, dataset=host_dataset, at=())
    for i, e in enumerate(chain or []):
        tgt = datasets_by_name.get(e.to)
        if tgt is None:
            return False
        src_leaves = _grain_leaves(grain=grain, at=path[:i])
        fk_seed = bool(e.column_pairs) and all(src in src_leaves for src, _ in e.column_pairs)
        pinned = (
            e.product == "singleton"
            or _trusted_seed(grain=grain, dataset=tgt, at=path[: i + 1])
            or ((fk_seed or pinned) and (tgt.singleton or trusted_to_one(edge=e, target_dataset=tgt)))
        )
    return pinned


def crossing_local_root_predicate(
    *, scope: DatasetScope, bundle: ResolvedSourceBundle, homes: AggregateHomes,
) -> Callable[[ValueKey], bool]:
    """Predicate for a LOCAL plain aggregate whose inputs cross a relationship (desugars onto a HOST-rooted producer); windowed / ranked roots excluded."""
    host_dataset = scope.population

    def _pred(k: ValueKey) -> bool:
        return (
            isinstance(k, AggregateKey)
            and k.written_grain is None
            and not homes.target_rooted(k)
            # A host-locus wrap already compiles inline at the producer grain; its
            # attached parameter's crossing closure must not re-route it onto a
            # host-rooted producer (as ``_local_broadcasts`` excludes).
            and k.locus != "host"
            and window_kwarg_of(k) is None
            and not is_ranked(k)
            and host_dataset is not None
            and _crosses(k, host=host_dataset)
        )

    def _crosses(k: AggregateKey, *, host: SlayerDataset) -> bool:
        crossed = aggregate_input_closure(
            key=k, anchor_dataset=host, anchor_relation=host.name, bundle=bundle,
        )
        if crossed is None:
            return True  # unanalysable input → own producer (fail closed downstream)
        return bool(crossed) and not may_inline_crossing_inputs(crossed)

    return _pred
