"""Relationship-graph search over the walker's edges: reachability, shortest routes, route enumeration.

Every emitting search walks *addressable* hops only — an edge whose canonical token
resolves back to exactly that edge — and spells each hop canonically. No search
crosses the time spine or a composite member's private reading: a route may begin or end there, never pass through
it. Ties
among equal-length routes break by fewer fanning hops, then the smallest token sequence.

Route enumeration counts paths up to path identity (semantics Axiom 3.4): routes whose key equalities, substituted
hop by hop, select the same target rows are one path, taken by its shortest member; equally short members stay
apart. A keyless, lateral or product hop is identified by the row term it leaves from and its own relationship.
"""

from __future__ import annotations

import heapq
import itertools
from collections import deque
from collections.abc import Callable, Hashable, Iterator
from enum import Enum

from pydantic import BaseModel, ConfigDict

from slayer.core.relationship_walker import (
    OrientedRelationship, addresses_alone, canonical_token, graph_memoised, neighbors, observe_enumerated, ossie_step,
    provably_to_one,
)
from slayer.core.composite import is_copy
from slayer.core.keys import PathToken, path_order, token_order
from slayer.core.models import SlayerDataset
from slayer.core.time_spine import TIME_SPINE_DATASET, is_spine

__all__ = [
    "HopFilter",
    "Route",
    "UnaddressablePair",
    "addressable_hops",
    "blocking_pairs",
    "count_routes",
    "distances",
    "one_path",
    "paths_from",
    "reachable",
    "routes",
    "shortest_route",
    "shortest_routes",
    "unaddressable_pairs",
    "unreachable_target",
]


class HopFilter(str, Enum):
    """Which hops a search may take: every edge, only provably to-one ones, or only Ossie steps."""

    ALL = "all"
    TO_ONE = "to_one"
    OSSIE = "ossie"


class Route(BaseModel):
    """An oriented chain from a root, its canonical tokens, and how many hops fan out."""

    model_config = ConfigDict(frozen=True)

    edges: tuple[OrientedRelationship, ...] = ()
    tokens: tuple[PathToken, ...] = ()
    fanning: int = 0

    def rank(self) -> tuple[int, int, tuple[tuple[int, str, str], ...]]:
        return len(self.edges), self.fanning, path_order(self.tokens)


class UnaddressablePair(BaseModel):
    """A dataset pair with edges no token addresses (an unnamed edge in a parallel set)."""

    model_config = ConfigDict(frozen=True)

    source_dataset: str
    to: str
    edges: tuple[OrientedRelationship, ...]

    def describe(self) -> str:
        pairs = "; ".join(", ".join(f"{a}={b}" for a, b in e.column_pairs) for e in self.edges)
        return (f"{self.source_dataset}↔{self.to} is joined by edges no path token addresses ({pairs}); "
                f"name the edges to make them addressable")


class _Hop(BaseModel):
    model_config = ConfigDict(frozen=True)

    edge: OrientedRelationship
    token: PathToken
    to_one: bool
    addressable: bool
    ossie: bool


class _Graph:
    """Per-search adjacency memo: one ``neighbors`` call per dataset."""

    def __init__(self, datasets_by_name: dict[str, SlayerDataset]) -> None:
        self.datasets = datasets_by_name
        self._memo: dict[str, list[_Hop]] = {}

    def incident(self, name: str) -> list[_Hop]:
        hops: list[_Hop] | None = self._memo.get(name)
        if hops is None:
            dataset = self.datasets[name]
            built, enumerated = graph_memoised("hops", dataset=dataset, datasets_by_name=self.datasets,
                                               build=lambda: self._build(dataset))
            observe_enumerated(enumerated)
            hops = self._memo[name] = list(built)
        return hops

    def _build(self, dataset: SlayerDataset) -> tuple[tuple[_Hop, ...], tuple[str, ...]]:
        """``dataset``'s hops, sorted, and every target its edges enumerate."""
        edges = neighbors(dataset=dataset, datasets_by_name=self.datasets)
        hops = []
        for e in edges:
            target = self.datasets.get(e.to)
            if target is None:
                continue
            hops.append(_Hop(edge=e, token=canonical_token(e), to_one=provably_to_one(edge=e, target_dataset=target),
                             addressable=addresses_alone(edge=e, incident=edges),
                             ossie=ossie_step(edge=e, datasets_by_name=self.datasets)))
        hops.sort(key=lambda h: (token_order(h.token), h.edge.to))
        return tuple(hops), tuple(e.to for e in edges)

    def hops(self, name: str, hop_filter: HopFilter) -> list[_Hop]:
        return [h for h in self.incident(name) if h.addressable and _admits(hop_filter, h)]

    def passes(self, name: str, *, root: str) -> bool:
        """A route may continue through ``name``: the root, or anything that is no end-only node."""
        return name == root or not self._end_only(name)

    def _end_only(self, name: str) -> bool:
        """A route may begin or end at ``name``, never pass through it: the spine, or a member's private reading."""
        return is_spine(self.datasets[name]) or is_copy(self.datasets[name])

    def relevant(self, *, root: str | None, target: str) -> set[str]:
        """Datasets a simple route ``root → target`` can visit (reverse BFS, never through the root or an end-only
        node); with no ``root``, every dataset with a route to ``target``."""
        seen = {target}
        frontier = deque([target])
        while frontier:
            node = frontier.popleft()
            if node == root or (node != target and self._end_only(node)):
                continue
            for h in self.incident(node):
                if h.edge.to not in seen:
                    seen.add(h.edge.to)
                    frontier.append(h.edge.to)
        return seen


_ROOT: tuple[str] = ("root",)

#: A row term: which rows of a route's last dataset its key equalities select, relative to the root row.
_Term = Hashable


def _edge_id(edge: OrientedRelationship) -> tuple[object, ...]:
    return edge.source_dataset, edge.to, edge.name, edge.product, edge.lateral, tuple(edge.column_pairs)


def _value(term: _Term, key_field: str) -> _Term:
    """``key_field`` of the row ``term`` selects: its pinned value, else that field of the row."""
    if isinstance(term, tuple) and term[0] == "keyed":
        for name, val in sorted(term[2], key=repr):
            if name == key_field:
                return val
    return "f", term, key_field


def _step(term: _Term, edge: OrientedRelationship) -> _Term:
    """The row term after ``edge``: a function of ``term`` and ``edge`` alone, so pruning by term is sound."""
    if (edge.product is not None or edge.lateral is not None or not edge.column_pairs
            or TIME_SPINE_DATASET in (edge.source_dataset, edge.to)):
        return "opaque", term, _edge_id(edge)
    return "keyed", edge.to, frozenset((target, _value(term, source)) for source, target in edge.column_pairs)


def _term(edges: tuple[OrientedRelationship, ...]) -> _Term:
    term: _Term = _ROOT
    for edge in edges:
        term = _step(term, edge)
    return term


def one_path(first: Route, second: Route) -> bool:
    """Whether two routes from one root select the same rows of the same dataset (path identity)."""
    end = (first.edges[-1].to if first.edges else None), (second.edges[-1].to if second.edges else None)
    return end[0] == end[1] and _term(first.edges) == _term(second.edges)


def _admits(hop_filter: HopFilter, hop: _Hop) -> bool:
    return hop_filter is HopFilter.ALL or (hop.ossie if hop_filter is HopFilter.OSSIE else hop.to_one)


def _extend(route: Route, hop: _Hop) -> Route:
    return Route(edges=(*route.edges, hop.edge), tokens=(*route.tokens, hop.token),
                 fanning=route.fanning + (0 if hop.to_one else 1))


def addressable_hops(
    *, dataset: SlayerDataset, datasets_by_name: dict[str, SlayerDataset], hop_filter: HopFilter = HopFilter.ALL,
) -> list[OrientedRelationship]:
    """The addressable hops off ``dataset``, ordered by canonical token."""
    graph = _Graph({**datasets_by_name, dataset.name: dataset})
    return [h.edge for h in graph.hops(dataset.name, hop_filter)]


def unaddressable_pairs(*, datasets_by_name: dict[str, SlayerDataset]) -> list[UnaddressablePair]:
    """Every dataset pair with an unaddressable edge, one entry per unordered pair."""
    graph = _Graph(datasets_by_name)
    out: dict[frozenset[str], UnaddressablePair] = {}
    for name in sorted(datasets_by_name):
        by_target: dict[str, list[OrientedRelationship]] = {}
        for h in graph.incident(name):
            if not h.addressable:
                by_target.setdefault(h.edge.to, []).append(h.edge)
        for target, edges in sorted(by_target.items()):
            out.setdefault(frozenset((name, target)), UnaddressablePair(
                source_dataset=name, to=target, edges=tuple(edges)))
    return list(out.values())


def blocking_pairs(
    *, root: SlayerDataset, target: str, datasets_by_name: dict[str, SlayerDataset],
) -> list[UnaddressablePair]:
    """The unaddressable pairs between what ``root`` routes to and ``target``."""
    datasets = {**datasets_by_name, root.name: root}
    reached = set(shortest_routes(root=root, datasets_by_name=datasets))
    if target in reached or target not in datasets:
        return []
    reaching = _Graph(datasets).relevant(root=None, target=target)
    return [
        p for p in unaddressable_pairs(datasets_by_name=datasets)
        if any(a in reached and b in reaching
               for a, b in ((p.source_dataset, p.to), (p.to, p.source_dataset)))
    ]


def distances(
    *, root: SlayerDataset, datasets_by_name: dict[str, SlayerDataset], hop_filter: HopFilter = HopFilter.ALL,
) -> dict[str, int]:
    """BFS hop distance from ``root`` to every dataset it reaches over any edge (addressable or not)."""
    graph = _Graph({**datasets_by_name, root.name: root})
    dist = {root.name: 0}
    frontier = deque([root.name])
    while frontier:
        node = frontier.popleft()
        if not graph.passes(node, root=root.name):
            continue
        for hop in graph.incident(node):
            nxt = hop.edge.to
            if nxt not in dist and _admits(hop_filter, hop):
                dist[nxt] = dist[node] + 1
                frontier.append(nxt)
    return dist


def reachable(
    *, root: SlayerDataset, datasets_by_name: dict[str, SlayerDataset], hop_filter: HopFilter = HopFilter.ALL,
) -> set[str]:
    """Every dataset ``root`` reaches over any edge, ``root`` included."""
    return set(distances(root=root, datasets_by_name=datasets_by_name, hop_filter=hop_filter))


def shortest_routes(
    *, root: SlayerDataset, datasets_by_name: dict[str, SlayerDataset], hop_filter: HopFilter = HopFilter.ALL,
) -> dict[str, Route]:
    """The tie-break-best shortest addressable route from ``root`` to every dataset it routes to."""
    graph = _Graph({**datasets_by_name, root.name: root})
    best: dict[str, Route] = {root.name: Route()}
    layer = [root.name]
    while layer:
        found: dict[str, Route] = {}
        for node in layer:
            for nxt, cand in _successors(graph, node=node, route=best[node], root=root.name,
                                         hop_filter=hop_filter, admit=lambda n: n not in best):
                if nxt not in found or cand.rank() < found[nxt].rank():
                    found[nxt] = cand
        best.update(found)
        layer = sorted(found)
    return best


def _successors(
    graph: _Graph, *, node: str, route: Route, root: str, hop_filter: HopFilter, admit: Callable[[str], bool],
    admit_edge: Callable[[OrientedRelationship], bool] | None = None,
) -> Iterator[tuple[str, Route]]:
    """``route`` extended by each filtered addressable hop off ``node`` (that ``admit_edge`` admits) into a dataset
    ``admit`` accepts."""
    if not graph.passes(node, root=root):
        return
    for hop in graph.hops(node, hop_filter):
        if admit(hop.edge.to) and (admit_edge is None or admit_edge(hop.edge)):
            yield hop.edge.to, _extend(route, hop)


def shortest_route(
    *, root: SlayerDataset, target: str, datasets_by_name: dict[str, SlayerDataset],
    hop_filter: HopFilter = HopFilter.ALL,
) -> Route | None:
    """The tie-break-best shortest route ``root → target``; ``None`` when unreachable."""
    return shortest_routes(root=root, datasets_by_name=datasets_by_name, hop_filter=hop_filter).get(target)


def routes(
    *, root: SlayerDataset, target: str, datasets_by_name: dict[str, SlayerDataset],
    hop_filter: HopFilter = HopFilter.ALL, cap: int = 2, shortest_only: bool = False,
    admit_edge: Callable[[OrientedRelationship], bool] | None = None,
) -> list[Route]:
    """Up to ``cap`` simple routes ``root → target`` in tie-break order (best-first), over edges ``admit_edge`` admits:
    one per path, by its shortest member, each equally short member of a path listed."""
    graph = _Graph({**datasets_by_name, root.name: root})
    if target not in graph.datasets:
        return []
    if root.name == target:
        return [Route()]
    return _class_search(graph, root=root.name, target=target, cap=cap, shortest_only=shortest_only,
                         hops=lambda node: [h for h in graph.hops(node, hop_filter)
                                            if admit_edge is None or admit_edge(h.edge)])


def count_routes(
    *, root: SlayerDataset, target: str, datasets_by_name: dict[str, SlayerDataset], cap: int = 2,
) -> int:
    """Paths ``root → target`` over every edge (``routes``' counting; parallel edges are distinct), capped at ``cap``."""
    graph = _Graph({**datasets_by_name, root.name: root})
    if target not in graph.datasets:
        return 0
    if root.name == target:
        return 1
    return len(_class_search(graph, root=root.name, target=target, cap=cap, shortest_only=False,
                             hops=graph.incident))


class _Seen(BaseModel):
    visited: frozenset[str]
    length: int


class _State(BaseModel):
    """A search state: the route so far, its last dataset and row term, the datasets it visited."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    route: Route
    node: str
    term: Hashable
    visited: frozenset[str]


def _dominated(earlier: list[_Seen], state: _State, *, cap: int) -> bool:
    """Expanded states with the same dataset and term and a visited subset make ``state`` redundant: one shorter, or
    ``cap`` equally long."""
    length = len(state.route.edges)
    covering = [e.length for e in earlier if e.visited <= state.visited]
    return any(n < length for n in covering) or covering.count(length) >= cap


def _successors_of(state: _State, *, hops: list[_Hop], relevant: set[str]) -> Iterator[_State]:
    for hop in hops:
        nxt = hop.edge.to
        if nxt in state.visited or nxt not in relevant:
            continue
        yield _State.model_construct(route=_extend(state.route, hop), node=nxt, term=_step(state.term, hop.edge),
                                     visited=state.visited | {nxt})


class _Found(BaseModel):
    """Routes reaching the target, one shortest member per row term (equally short members each)."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    routes: list[Route] = []
    classes: dict[Hashable, int] = {}

    def take(self, state: _State, *, shortest_only: bool) -> bool:
        """Record ``state``'s route; ``False`` once ``shortest_only`` passes the shortest length."""
        length = len(state.route.edges)
        if shortest_only and self.routes and length > len(self.routes[0].edges):
            return False
        if self.classes.setdefault(state.term, length) == length:
            self.routes.append(state.route)
        return True


def _class_search(
    graph: _Graph, *, root: str, target: str, cap: int, shortest_only: bool, hops: Callable[[str], list[_Hop]],
) -> list[Route]:
    """Best-first route search keeping one shortest member per row term at ``target`` (equal-length members too),
    pruning dominated states."""
    relevant = graph.relevant(root=root, target=target)
    if root not in relevant:
        return []
    found = _Found()
    seen: dict[tuple[str, _Term], list[_Seen]] = {}
    heap: list[tuple[tuple[int, int, tuple[tuple[int, str, str], ...]], int, _State]] = [
        ((0, 0, ()), 0, _State.model_construct(route=Route(), node=root, term=_ROOT, visited=frozenset((root,))))]
    tie = itertools.count(1)
    while heap and len(found.routes) < cap:
        state = heapq.heappop(heap)[2]
        length = len(state.route.edges)
        earlier = seen.setdefault((state.node, state.term), [])
        if _dominated(earlier, state, cap=cap):
            continue
        earlier.append(_Seen.model_construct(visited=state.visited, length=length))
        if state.node == target:
            if not found.take(state, shortest_only=shortest_only):
                break
        elif graph.passes(state.node, root=root):
            for ext in _successors_of(state, hops=hops(state.node), relevant=relevant):
                heapq.heappush(heap, (ext.route.rank(), next(tie), ext))
    return found.routes


def paths_from(
    *, root: SlayerDataset, datasets_by_name: dict[str, SlayerDataset], depth: int,
    hop_filter: HopFilter = HopFilter.ALL, passable: Callable[[SlayerDataset], bool] | None = None,
) -> list[Route]:
    """Every simple route of 1..``depth`` hops from ``root`` into datasets ``passable`` admits, by token order."""
    graph = _Graph({**datasets_by_name, root.name: root})
    out: list[Route] = []

    def dfs(node: str, route: Route, visited: set[str]) -> None:
        if len(route.edges) >= depth or not graph.passes(node, root=root.name):
            return
        for hop in graph.hops(node, hop_filter):
            nxt = hop.edge.to
            if nxt in visited or (passable is not None and not passable(graph.datasets[nxt])):
                continue
            ext = _extend(route, hop)
            out.append(ext)
            dfs(nxt, ext, visited | {nxt})

    dfs(root.name, Route(), {root.name})
    return out


def unreachable_target(*, root: SlayerDataset, token: str, datasets_by_name: dict[str, SlayerDataset]) -> str | None:
    """The dataset ``token`` names when neither an incident edge nor a route reaches it from ``root``."""
    target = datasets_by_name.get(token)
    if target is None or token == root.name or is_spine(target):
        return None
    universe = {**datasets_by_name, root.name: root.with_unrelated(frozenset())}
    if any(e.name == token or e.to == token for e in neighbors(dataset=root, datasets_by_name=universe)):
        return None
    return token if count_routes(root=root, target=token, datasets_by_name=universe) == 0 else None
