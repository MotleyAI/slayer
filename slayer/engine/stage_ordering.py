"""Kahn topo-sort and name localization for stored / runtime stage lists.

The last stage stays root / sink. Cycles, self-references, duplicate names, and
a root referenced by another stage raise ``ValueError`` naming the offending
stage; forward references are reordered, not rejected. A stage reads the siblings
it names: its ``population``, its extensions' datasets and relationship targets,
any dataset a reference in its expressions names, and a sibling a hop of such a reference reaches.
"""
from __future__ import annotations

from typing import AbstractSet, Any, Callable, Dict, Iterable, Iterator, List, Mapping, Optional, Sequence, Set, Tuple

from slayer.core.minting import mint
from slayer.core.names import match_name
from slayer.core.models import DatasetRelationship, SlayerDataset
from slayer.core.query import (
    DatasetExtension, JoinedRelation, SetQuery, SlayerQuery, SourceSpec, extension_dataset_names, population_operands,
)
from slayer.core.relationship_walker import resolve_hop
from slayer.core.scope import StageDisplay
from slayer.engine.extensions import extend_datasets, query_reference_parts, query_references

#: A stage identity's prefix where no dataset takes it.
USER_STAGE_PREFIX = mint("stage_", taken=())


def stage_sibling_reads(
    *, query: "SlayerQuery | SetQuery", siblings: AbstractSet[str], displays: Optional[Mapping[str, StageDisplay]] = None,
    expressions: bool = True, datasets: Optional[Mapping[str, SlayerDataset]] = None,
    stages: Optional[Mapping[str, SlayerDataset]] = None,
) -> Set[str]:
    """The siblings ``query`` names: its population, its extensions' datasets, and a dataset the first segment of any
    reference in its expressions names (by identity, or by the display name of a sibling in its own list); a set
    query's inputs. With ``datasets`` (the stored ones; ``stages`` holds each planned sibling's), also the siblings its
    hops reach (``hop_reads``). Never raises. ``expressions=False`` reads only the population and extensions."""
    if isinstance(query, SetQuery):
        return {f for n in query.inputs if (f := match_name(name=n, declared=siblings, quoted=False)) is not None}
    names = population_operands(query.population)
    found = {match_name(name=n, declared=siblings, quoted=False) for n in (*names, *extension_dataset_names(query))}
    written = _written_names(query=query, siblings=siblings, displays=displays or {})
    for parts in query_reference_parts(query) if expressions else ():
        hit = match_name(name=parts[0], declared=written, quoted=False) if len(parts) >= 2 else None
        if hit is not None:
            found.add(written[hit])
    reads = {f for f in found if f is not None}
    while expressions and datasets is not None:
        more = hop_reads(references=query_references(query), written=written,
                         graph=_read_graph(query=query, datasets=datasets, stages=stages or {}, reads=reads)) - reads
        if not more:
            break
        reads |= more
    return reads


def _read_graph(
    *, query: SlayerQuery, datasets: Mapping[str, SlayerDataset], stages: Mapping[str, SlayerDataset],
    reads: AbstractSet[str],
) -> Dict[str, SlayerDataset]:
    """``query``'s graph: ``datasets`` and the ``stages`` it reads or reaches by an inherited edge, as its extensions
    extend them."""
    frontier = [stages[n] for n in sorted(reads) if n in stages]
    graph = {**datasets, **{d.name: d for d in frontier}}
    while frontier:
        for edge in frontier.pop().relationships:
            if edge.inherited_from is not None and edge.to in stages and graph.get(edge.to) is not stages[edge.to]:
                graph[edge.to] = stages[edge.to]
                frontier.append(stages[edge.to])
    if not query.extensions:
        return graph
    try:
        return extend_datasets(query, graph, lookup=lambda name, universe: universe.get(name),
                               on_conflict=lambda _exc: None)[0]
    except ValueError:  # refused where the stage binds
        return graph


def hop_reads(
    *, references: Iterable[Tuple[Sequence[str], Sequence[bool]]], written: Mapping[str, str],
    graph: Mapping[str, SlayerDataset],
) -> Set[str]:
    """The siblings (``written`` spelling → identity) ``references`` (each a path and its segments' quoted flags)
    reach by a hop: one that names a sibling and that no relationship of ``graph`` incident to the dataset it leaves
    spells. Never raises."""
    universe = dict(graph)
    hops = (_sibling_hop(parts, quoted=quoted, written=written, graph=universe)
            for parts, quoted in references if len(parts) > 2)
    return {sibling for sibling in hops if sibling is not None}


def _sibling_hop(
    parts: Sequence[str], *, quoted: Sequence[bool], written: Mapping[str, str], graph: Dict[str, SlayerDataset],
) -> Optional[str]:
    """The sibling the first hop of ``parts`` that no relationship spells names, if any."""
    current = _anchor_dataset(parts[0], quoted=quoted[0], written=written, graph=graph)
    for token, exact in zip(parts[1:-1], quoted[1:-1]):
        if current is None:
            return None
        try:
            edge = resolve_hop(current=current, token=token, datasets_by_name=graph, quoted=exact)
        except ValueError:  # refused where the reference binds
            return None
        if edge is None:
            hit = match_name(name=token, declared=written, quoted=exact)
            return None if hit is None else written[hit]
        current = graph.get(edge.to)
    return None


def _anchor_dataset(
    head: str, *, quoted: bool, written: Mapping[str, str], graph: Mapping[str, SlayerDataset],
) -> Optional[SlayerDataset]:
    """The dataset a first segment anchors at: a sibling's (``None`` before it is planned), else a dataset's."""
    hit = match_name(name=head, declared=written, quoted=quoted)
    if hit is not None:
        return graph.get(written[hit])
    hit = match_name(name=head, declared=list(graph), quoted=quoted)
    return graph[hit] if hit is not None else None


def _written_names(
    *, query: SlayerQuery, siblings: AbstractSet[str], displays: Mapping[str, StageDisplay],
) -> Dict[str, str]:
    """How ``query``'s expressions may write each sibling → its identity."""
    own = displays.get(query.name) if query.name else None
    group = own.dataset if own is not None else None
    # A stage's spelling shadows a same-named dataset identity.
    out = {s: s for s in siblings}
    out.update({d.name: ident for ident, d in displays.items() if ident in siblings and d.dataset == group})
    return out


def stage_identities(names: Iterable[str], *, dataset: Optional[str] = None,
                     taken: AbstractSet[str] = frozenset()) -> Dict[str, str]:
    """The minted identity of each stage of ``names`` (of stored query-backed ``dataset``, if spliced): distinct from
    ``taken`` (the dataset names the statement can meet) and from each other."""
    out: Dict[str, str] = {}
    used = set(taken)
    for name in names:
        out[name] = mint(f"stage_{name}" if dataset is None else f"qb__{dataset}__{name}", taken=used)
        used.add(out[name])
    return out


def _respelled(name: str, rename: Dict[str, str]) -> str:
    found = match_name(name=name, declared=rename, quoted=False)
    return name if found is None else rename[found]


def _respell_relationships(relationships: List[DatasetRelationship], rename: Dict[str, str]) -> List[DatasetRelationship]:
    return [j.model_copy(update={"to": _respelled(j.to, rename)}) for j in relationships]


def _respell_spec(
    spec: SourceSpec | JoinedRelation | None, rename: Dict[str, str],
) -> SourceSpec | JoinedRelation | None:
    """``spec`` respelled through ``rename``, a joined relation's operands each."""
    if isinstance(spec, JoinedRelation):
        return spec.respelled(lambda name: _respelled(name, rename))
    return _respelled(spec, rename) if spec is not None else None


def _respell_extension(extension: DatasetExtension, rename: Dict[str, str]) -> DatasetExtension:
    update: Dict[str, Any] = {}
    if _respelled(extension.dataset, rename) != extension.dataset:
        update["dataset"] = _respelled(extension.dataset, rename)
    if any(_respelled(j.to, rename) != j.to for j in extension.relationships or []):
        update["relationships"] = _respell_relationships(list(extension.relationships or []), rename)
    return extension.model_copy(update=update) if update else extension


def set_stand_ins(
    queries: "List[SlayerQuery | SetQuery]",
) -> "Tuple[List[SlayerQuery], Dict[Optional[str], SetQuery]]":
    """``queries`` with each set query replaced by a stand-in reading its first input, which resolves the set's
    population and datasource until it is planned; and the set queries by name (the final entry's by ``None``)."""
    sets: "Dict[Optional[str], SetQuery]" = {}
    out: List[SlayerQuery] = []
    for q in queries:
        if isinstance(q, SetQuery):
            sets[q.name] = q
            # A minted identity bypasses the name validator, as ``localize_stages`` sets it.
            out.append(SlayerQuery(population=q.inputs[0]).model_copy(update={"name": q.name}))
        else:
            out.append(q)
    return out, sets


def with_sets(queries: List[SlayerQuery], sets: "Mapping[Optional[str], SetQuery]") -> "List[SlayerQuery | SetQuery]":
    """``queries`` with each set query's stand-in replaced by the set query (``set_stand_ins``)."""
    return [sets.get(q.name, q) if q.name in sets else q for q in queries]


def _stage_rename(names: List[str], *, kept: Optional[str], dataset: Optional[str], taken: AbstractSet[str],
                  identities: Optional[Mapping[str, str]]) -> Dict[str, str]:
    """Each stage of ``names`` → its identity: ``identities``' when it holds them all, else minted, none of them
    ``kept`` (the name the root keeps or takes)."""
    if identities is not None and all(n in identities for n in names):
        return {n: identities[n] for n in names}
    return stage_identities(names, dataset=dataset, taken={*taken, kept} if kept else taken)


def localize_stages(
    queries: "List[SlayerQuery | SetQuery]", *, dataset: Optional[str] = None, taken: AbstractSet[str] = frozenset(),
    identities: Optional[Mapping[str, str]] = None,
) -> "Tuple[List[SlayerQuery | SetQuery], Dict[str, StageDisplay]]":
    """Give every named non-root stage a minted identity (``identities``' when given, else distinct from ``taken``)
    and respell the references the
    list itself writes (sources, extended datasets, extension relationship targets); stored
    definitions are untouched. Under ``dataset`` (a spliced stored query-backed dataset)
    the final stage takes the dataset's name. Returns the stages and ``{identity: display}``."""
    if not queries:
        return [], {}
    rest, root = queries[:-1], queries[-1]
    names = [q.name for q in rest if q.name]
    rename = _stage_rename(names, kept=root.name if dataset is None else dataset, dataset=dataset, taken=taken,
                           identities=identities)
    displays = {ident: StageDisplay(name=name, dataset=dataset) for name, ident in rename.items()}
    out: "List[SlayerQuery | SetQuery]" = []
    for q in queries:
        if isinstance(q, SetQuery):
            update: Dict[str, Any] = {"inputs": [_respelled(n, rename) for n in q.inputs]}
        else:
            update = {"population": _respell_spec(q.population, rename)}
        if isinstance(q, SlayerQuery) and q.extensions:
            update["extensions"] = [_respell_extension(e, rename) for e in q.extensions]
        if q is not root and q.name:
            update["name"] = rename[q.name]
        elif dataset is not None:
            update["name"] = dataset
            displays[dataset] = StageDisplay(name=dataset, dataset=dataset)
        out.append(q.model_copy(update=update))
    return out, displays


def _index_query_list_by_name(rest: List[Any], root: Any) -> Dict[str, Any]:
    """Build ``{name: query}`` for the non-final entries. Validates that
    every non-final stage has a unique non-empty name and that the
    root's name (if any) doesn't collide with a sibling.
    """
    rest_by_name: Dict[str, Any] = {}
    for q in rest:
        if not q.name:
            raise ValueError(
                "Every non-final entry in a query list must have a "
                "'name' (siblings reference each other by name)."
            )
        if match_name(name=q.name, declared=rest_by_name, quoted=False) is not None:
            raise ValueError(f"Duplicate stage name '{q.name}' in query list (stage names match in any case).")
        rest_by_name[q.name] = q
    if root.name and match_name(name=root.name, declared=rest_by_name, quoted=False) is not None:
        raise ValueError(
            f"Stage name '{root.name}' is duplicated: the final entry "
            f"shares a name with an earlier entry."
        )
    return rest_by_name


def _validate_query_list_invariants(
    queries: List[Any],
    rest: List[Any],
    root: Any,
    sibling_names: Set[str],
    displays: Mapping[str, StageDisplay],
    expressions: bool,
) -> None:
    """Reject self-references and any sibling that depends on the root.

    Self-references are caught for every entry (including the root).
    Root-as-sink: no non-final stage may reference the root by name.
    """
    for q in queries:
        if q.name and q.name in stage_sibling_reads(query=q, siblings={q.name} | sibling_names, displays=displays,
                                                    expressions=expressions):
            raise _self_reference(q.name, displays)
    if root.name:
        referrers = [
            q.name for q in rest if root.name in stage_sibling_reads(
                query=q, siblings={root.name}, displays=displays, expressions=expressions)
        ]
        if referrers:
            raise _root_referenced(root.name, referrers, displays)


def _build_dependency_graph(
    rest_by_name: Dict[str, Any],
    sibling_names: Set[str],
    displays: Mapping[str, StageDisplay],
    expressions: bool,
) -> "tuple[Dict[str, int], Dict[str, List[str]]]":
    """Build the (in_degree, dependents) adjacency for Kahn's algorithm."""
    in_degree: Dict[str, int] = dict.fromkeys(rest_by_name, 0)
    dependents: Dict[str, List[str]] = {name: [] for name in rest_by_name}
    for name, q in rest_by_name.items():
        for prereq in stage_sibling_reads(query=q, siblings=sibling_names, displays=displays,
                                          expressions=expressions):
            dependents[prereq].append(name)
            in_degree[name] += 1
    return in_degree, dependents


def _spelled(name: str, displays: Mapping[str, StageDisplay]) -> str:
    """A stage's name as its query list writes it, never its minted identity."""
    return displays[name].name if name in displays else name


def _self_reference(name: str, displays: Mapping[str, StageDisplay]) -> ValueError:
    return ValueError(f"Stage '{_spelled(name, displays)}' references itself — self-references are not allowed.")


def _root_referenced(root: str, referrers: Sequence[str], displays: Mapping[str, StageDisplay]) -> ValueError:
    return ValueError(
        f"The final entry '{_spelled(root, displays)}' is the DAG root and must "
        f"not be referenced by other stages. Referenced by: "
        f"{sorted(_spelled(n, displays) for n in referrers)}."
    )


def _cycle(names: AbstractSet[str], displays: Mapping[str, StageDisplay]) -> ValueError:
    return ValueError(
        f"Cycle in query list: stages {sorted(_spelled(n, displays) for n in names)} form a cyclic "
        f"dependency. The reference graph must be acyclic."
    )


def stages_in_read_order(
    *, names: Sequence[str], root: Optional[str], reads: Callable[[str], AbstractSet[str]],
    displays: Optional[Mapping[str, StageDisplay]] = None,
) -> Iterator[str]:
    """Yield the non-root stage ``names``, each once every sibling it reads is yielded; the caller plans a stage before
    resuming, and ``reads`` is asked again after each (a hop is judged against the schemas planned so far). Among
    ready stages the order is ``topologically_order_stages``', and so are the refusals."""
    displays = displays or {}
    pending = list(names)
    queue: List[str] = []
    while pending:
        current = {n: reads(n) for n in pending}
        for n in pending:
            if n in current[n]:
                raise _self_reference(n, displays)
        referrers = [n for n in pending if root is not None and root in current[n]]
        if root is not None and referrers:
            raise _root_referenced(root, referrers, displays)
        ready = [n for n in pending if not current[n] & set(pending)]
        queue = [n for n in queue if n in ready] + sorted(n for n in ready if n not in queue)
        if not queue:
            raise _cycle(set(pending), displays)
        name = queue.pop(0)
        pending.remove(name)
        yield name
    if names and root is not None and root in reads(root):
        raise _self_reference(root, displays)


def _kahn_sort(
    in_degree: Dict[str, int],
    dependents: Dict[str, List[str]],
    displays: Mapping[str, StageDisplay],
) -> List[str]:
    """Topologically sort by Kahn's algorithm. Cycle → ``ValueError``.

    The frontier is kept sorted for deterministic output order across runs.
    """
    frontier: List[str] = sorted(n for n, d in in_degree.items() if d == 0)
    sorted_names: List[str] = []
    while frontier:
        n = frontier.pop(0)
        sorted_names.append(n)
        unlocked: List[str] = []
        for dep in dependents[n]:
            in_degree[dep] -= 1
            if in_degree[dep] == 0:
                unlocked.append(dep)
        frontier.extend(sorted(unlocked))
    if len(sorted_names) < len(in_degree):
        raise _cycle(set(in_degree) - set(sorted_names), displays)
    return sorted_names


def topologically_order_stages(
    queries: List[Any], *, displays: Optional[Mapping[str, StageDisplay]] = None,
    expressions: bool = True,
) -> List[Any]:
    """Re-order a query list so every stage appears after the siblings it
    reads (``stage_sibling_reads``; ``displays`` maps localized identities to their spellings; ``expressions=False``
    orders by populations and extensions only, for a pre-check without datasets).

    The final entry is the entry point / DAG root: it stays last. Only
    the non-final entries are reordered. Stages that aren't reachable
    from the root are accepted as utility sub-queries — they flow
    through the sort like any other node.

    Raises ``ValueError`` on: missing ``name`` on a non-final entry;
    duplicate stage names; self-references; the root being depended on
    by any other stage; or a cycle among non-final stages.
    """
    if len(queries) <= 1:
        return list(queries)
    rest = list(queries[:-1])
    root = queries[-1]
    rest_by_name = _index_query_list_by_name(rest, root)
    sibling_names: Set[str] = set(rest_by_name)
    _validate_query_list_invariants(queries, rest, root, sibling_names, displays or {}, expressions)
    in_degree, dependents = _build_dependency_graph(rest_by_name, sibling_names, displays or {}, expressions)
    sorted_names = _kahn_sort(in_degree, dependents, displays or {})
    return [rest_by_name[n] for n in sorted_names] + [root]


def stages_by_name(queries: List[Any]) -> Dict[str, Any]:
    """A query list's non-final entries by name; raises ``ValueError`` on a missing or duplicate name."""
    return _index_query_list_by_name(list(queries[:-1]), queries[-1]) if queries else {}


__all__ = [
    "USER_STAGE_PREFIX",
    "hop_reads",
    "localize_stages",
    "set_stand_ins",
    "with_sets",
    "stage_identities",
    "stage_sibling_reads",
    "stages_by_name",
    "stages_in_read_order",
    "topologically_order_stages",
]
