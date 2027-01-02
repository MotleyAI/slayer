"""The dimension anchor (semantics Axiom 12.2).

The anchor of a root-less query is the anchor Ossie qualifies uniquely, else the closest dataset
determining every queried dimension — the one every other dataset determining them reaches them
through — read from the dimensions only, never filters or metrics; several closest are refused.
An unproven hop counts by association (raw rows excepted); a connected group no dataset determines
takes its linkage; dimension groups no join path connects take the product of their anchors. The
same determination core backs ``recommend_population``.
"""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import Callable, Iterable, Iterator, Mapping
from typing import Any, Optional, Sequence

from pydantic import BaseModel, InstanceOf, ConfigDict

from slayer.core.keys import PathToken, display_token, KeyPath
from slayer.core.composite import is_copy
from slayer.core.enums import JoinType
from slayer.core.errors import (
    AmbiguousReferenceError,
    AmbiguousRelationshipPathError,
    MissingInstantError,
    PopulationErrorReason,
    PopulationInferenceError,
    SlayerError,
    UnresolvableDimensionRelationshipError,
)
from slayer.core.names import match_name, qualified_reference, spelled_name
from slayer.core.relationship_search import (
    HopFilter, UnaddressablePair, blocking_pairs, reachable, routes, shortest_route, unaddressable_pairs,
)
from slayer.core.relationship_walker import (
    OrientedRelationship, canonical_path, neighbors, provably_to_one, resolved_terminal, reverse_token, walk,
    walk_terminal, list_universe,
)
from slayer.core.models import DatasetMetric, SlayerDataset
from slayer.core.query import (
    JoinedRelation, SlayerQuery, extension_dataset_names, population_operands,
)
from slayer.core.scope import peek_dataset_member
from slayer.core.time_spine import TIME_SPINE_DATASET, reads_spine, names_spine
from slayer.engine.population.anchors import (
    anchor_route,
    closest_classes,
    edge_first_refusal,
    explicit_spellings,
    find_anchor,
    unknown_dataset,
    unknown_metric,
    unqualified_count,
)
from slayer.engine.cardinality.relationship_safety import provably_fans
from slayer.engine.extensions import declared_names, respelled, stage_view
from slayer.engine.population.dimension_routing import safe_route_reachable
from slayer.engine.population.stage_reading import SiblingStage, StageZones, sibling_stand_in, with_query_backed
from slayer.core.syntax import (
    name_segments,
    AggCall,
    DottedRef,
    Ref,
    StarSource,
    call_keywords,
    drop_root_qualifier,
    parse_template,
    respell_path_heads,
    root_relative,
    walk_parsed_refs,
    walk_references,
)
from slayer.ir.source_bundle import LinkageAnchor, anchor_display
from slayer.storage.document_loading import all_or_raise
from slayer.sql.dialects import dialect_for_ds_type
from slayer.storage.base import StorageBackend

# Probe verdicts per (candidate, determination item).
_OK = "ok"
_UNREACHABLE = "unreachable"
_AMBIGUOUS = "ambiguous"
# Internal to probe_item: the anchor hop has no literal edge (short-form fallback).
_NO_EDGE = "no_edge"


def _siblings(
    sibling_stages: Mapping[str, SiblingStage] | None, names: Iterable[str] | None,
) -> dict[str, SiblingStage]:
    """Sibling stages by display name; a bare name is its own identity, with no known columns."""
    if sibling_stages is not None:
        return dict(sibling_stages)
    return {n: SiblingStage(identity=n) for n in names or ()}


class PopulationChoice(BaseModel):
    """The inferred population: the anchor's datasets (several for a product, a linkage by its reader) and their
    datasource."""

    datasets: tuple[str, ...]
    linkages: tuple[LinkageAnchor, ...] = ()
    data_source: str

    @property
    def dataset_name(self) -> str:
        """The dataset planned as the population: the anchor's first group."""
        return self.datasets[0]

    @property
    def single(self) -> bool:
        return len(self.datasets) == 1 and not self.linkages

    @property
    def display(self) -> str:
        """The anchor as a factor beside the spine."""
        return anchor_display(self.datasets, self.linkages, factor=True)


class DimensionAnchor(BaseModel):
    """A query's dimension anchor: one dataset, a product of group anchors (a linkage listed by its reader), the unit
    (no dimensions), or undefined (``error``, raised only where the anchor is needed)."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    datasets: tuple[str, ...] = ()
    linkages: tuple[LinkageAnchor, ...] = ()
    error: Optional[PopulationInferenceError] = None

    @property
    def unit(self) -> bool:
        return not self.datasets and self.error is None

    @property
    def single(self) -> Optional[str]:
        """The anchor when it is one dataset."""
        return self.datasets[0] if len(self.datasets) == 1 and not self.linkages else None

    @property
    def display(self) -> Optional[str]:
        """How the anchor is reported: ``a``, ``a × b``, a linkage's path; ``None`` for the unit or undefined."""
        return anchor_display(self.datasets, self.linkages) or None

    def required(self) -> tuple[str, ...]:
        """The anchor's datasets, raising its error when it is undefined."""
        if self.error is not None:
            raise self.error
        return self.datasets


class InferredRows(BaseModel):
    """A root-less query's dimension anchor, resolved datasource and that datasource's datasets, and the query with
    each first segment spelled as the dataset it anchors at."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    anchor: DimensionAnchor
    data_source: str
    datasets_by_name: dict[str, InstanceOf[SlayerDataset]]
    query: InstanceOf[SlayerQuery]


# --------------------------------------------------------------------------- #
# Determination-item extraction (design §3).
# --------------------------------------------------------------------------- #
def _ref_str(node: Ref | DottedRef) -> str:
    return qualified_reference(*node.parts) if isinstance(node, DottedRef) else spelled_name(node.name)


def _parse(text: str, *, root: str | None) -> Any:
    """``text`` as binding parses it, each reference relative to ``root``."""
    return root_relative(parse_template(text), root)


def _partition_refs(agg: AggCall) -> list[Ref | DottedRef]:
    """``partition_by=`` references of an aggregation node (row-valued regroup keys)."""
    out: list[Ref | DottedRef] = []
    for name, value in call_keywords(agg):
        if name != "partition_by":
            continue
        values = value if isinstance(value, (list, tuple)) else (value,)
        for v in values:
            if isinstance(v, (Ref, DottedRef)):
                out.append(v)
    return out


def _computed_dimension_refs(expression: str, *, root: str | None) -> list[str]:
    """Row-valued + partition_by refs of a computed dimension; refs inside an aggregation or a FILTER condition are
    excluded."""
    try:
        parsed = _parse(expression, root=root)
    except Exception:
        return []
    refs: list[str] = []
    for node in walk_parsed_refs(parsed, conditions=False):
        if isinstance(node, (Ref, DottedRef)):
            refs.append(_ref_str(node))
        elif isinstance(node, AggCall):
            refs.extend(_ref_str(r) for r in _partition_refs(node))
    return refs


def _walk_terminal_dataset(
    path: list[str], *, datasets_by_name: dict[str, SlayerDataset]
) -> SlayerDataset | None:
    """Dataset at the end of a dotted ``path`` (a dataset name then relationship tokens, taken as written), or None."""
    root = datasets_by_name.get(path[0]) if path else None
    if root is None:
        return None
    try:
        found = walk_terminal(root=root, path=path[1:], datasets_by_name=datasets_by_name, judge_revisits=False)
    except AmbiguousRelationshipPathError:
        return None
    return None if found is None else found[0]


def _is_saved_metric_ref(ref: str, *, datasets_by_name: dict[str, SlayerDataset]) -> bool:
    """Whether ``ref`` resolves to a saved metric / custom aggregation (dropped from determination).

    The owner is the dataset the relationship path lands on — walked, not guessed from a
    segment name — so a metric reached through a named relationship is recognised too.
    Fields and saved metrics resolve as binding does; a field wins over a same-named aggregation.
    """
    parts = list(name_segments(ref))
    owner = _walk_terminal_dataset(parts[:-1], datasets_by_name=datasets_by_name)
    if owner is None:
        return False
    member = peek_dataset_member(dataset=owner, name=parts[-1])
    if member is not None:
        return isinstance(member, DatasetMetric)
    return owner.get_aggregation(parts[-1]) is not None


def _parsed_filter_refs(filter_str: str, *, root: str | None) -> tuple[list[str], bool]:
    """``(row-valued refs, ok)`` of one masked filter; spine refs are never determination items."""
    refs, ok = _all_filter_refs(filter_str, root=root)
    return [r for r in refs if not names_spine(r)], ok


def _all_filter_refs(filter_str: str, *, root: str | None) -> tuple[list[str], bool]:
    """``(row-valued refs, ok)`` of one masked filter via the execution filter parser.

    Uses ``parse_template`` (the shape execution binds), so SQL operator
    spellings and aggregations in either spelling (``sum(x)``) are all
    handled uniformly and string literals never surface as references. ``ok`` is False
    when the filter is aggregate-bearing or unparseable — either way it contributes
    nothing to determination.
    """
    try:
        parsed = _parse(filter_str, root=root)
    except Exception:
        return [], False
    nodes = list(walk_parsed_refs(parsed))
    if any(isinstance(n, AggCall) for n in nodes):
        return [], False
    return [_ref_str(n) for n in nodes if isinstance(n, (Ref, DottedRef))], True


def _filter_refs(
    filter_str: str, *, root: str | None, dataset_scopes: list[dict[str, SlayerDataset]]
) -> list[str]:
    """Field references of one query filter; drops aggregate-bearing filters and saved-metric refs.

    All ``{var}`` are masked to a neutral literal first, so a reference introduced
    only by a variable value never participates.
    """
    refs, _ = _parsed_filter_refs(filter_str, root=root)
    return [
        r for r in refs
        if not _saved_metric_in_every_scope(r, dataset_scopes=dataset_scopes)
    ]


def _dimension_refs(query: SlayerQuery) -> list[list[str]]:
    """Row-valued refs of each of the query's dimensions, then time dimensions.

    Computed and time dimensions contribute their row-valued and partition_by refs
    (never refs inside an aggregation); plain dimensions contribute their name.
    """
    root = query.population_name
    refs: list[list[str]] = []
    for dim in query.dimensions or []:
        ref, star = dim.ref, dim.dataset_star
        if star is not None:
            *path, _star = drop_root_qualifier(star.parts, root, quoted=star.quoted_parts)
            refs.append([f"{qualified_reference(*path)}.*"])
        elif dim.is_computed or ref is None:
            refs.append(_computed_dimension_refs(dim.field, root=root))
        else:
            refs.append([qualified_reference(*drop_root_qualifier(ref.parts, root, quoted=ref.quoted_parts))])
    for td in query.time_dimensions or []:
        refs.append(_computed_dimension_refs(td.field, root=root))
    return refs


def _query_dimension_refs(query: SlayerQuery) -> list[str]:
    """Row-valued refs of the query's dimensions + time dimensions."""
    return [ref for refs in _dimension_refs(query) for ref in refs]


def _restriction_refs(query: SlayerQuery) -> list[str]:
    """Each query-declared INNER join, read as a field filter on its declaring dataset's key (its token, with none)."""
    return [
        f"{e.dataset}.{j.column_pairs[0][0] if j.column_pairs else j.name or j.to}"
        for e in query.extensions or [] for j in e.relationships or [] if j.join_type is JoinType.INNER
    ]


def determination_items(
    query: SlayerQuery,
    *,
    datasets_by_name: dict[str, SlayerDataset],
    dataset_scopes: list[dict[str, SlayerDataset]] | None = None,
) -> list[str]:
    """The dimension + time dimension refs the anchor must determine; filters, metrics and order entries never
    participate. Deduped, preserving first occurrence."""
    del dataset_scopes
    items: list[str] = []
    seen: set[str] = set()

    def _add(ref: str) -> None:
        if ref and len(name_segments(ref)) == 1 and query.population_name is None:
            return  # an alias, or refused before inference
        if ref and ref not in seen:
            seen.add(ref)
            items.append(ref)

    for ref in _query_dimension_refs(query):
        for item in _row_identity_items(ref, datasets_by_name=datasets_by_name):
            if not names_spine(item):
                _add(item)
    return items


def _row_identity_items(ref: str, *, datasets_by_name: Mapping[str, SlayerDataset]) -> list[str]:
    """``ref``, a dataset star ``D.*`` as ``D``'s row-identity fields (any one of its fields when it has none)."""
    if not ref.endswith(".*"):
        return [ref]
    path = ref[:-2]
    parts = name_segments(path)
    head = find_anchor(parts[0], quoted=False, reader=None, datasets_by_name=dict(datasets_by_name))
    found = None if head is None else resolved_terminal(root=head, path=tuple(parts[1:]),
                                                        datasets_by_name=dict(datasets_by_name))
    if found is None:
        return [path]
    keys = found.row_identity_key or [f.name for f in found.fields[:1]]
    return [f"{path}.{spelled_name(k)}" for k in keys] or [path]


# --------------------------------------------------------------------------- #
# Per-candidate determination probe (design §2).
# --------------------------------------------------------------------------- #
def _associates(*, edge: Any, datasets_by_name: dict[str, SlayerDataset]) -> bool:
    """An unproven hop in its declared direction: it counts by association (semantics 12.2)."""
    return (
        edge.cardinality is None and edge.declaring_dataset == edge.source_dataset
        and edge.product is None and edge.lateral is None
        and not provably_fans(edge=edge, target_dataset=datasets_by_name[edge.to])
    )


def _walk_to_one(
    *, start: SlayerDataset, tokens: list[str], datasets_by_name: dict[str, SlayerDataset], associate: bool = False,
    via: KeyPath = (),
) -> tuple[SlayerDataset | None, str, KeyPath]:
    """Walk ``tokens`` from ``start`` after its canonical route ``via``; ``(terminal dataset, verdict, canonical path)``.

    Every oriented hop must be provably to-one, or with ``associate`` an unproven hop in its declared direction;
    ``_NO_EDGE`` distinguishes a path that does not resolve from a resolved-but-unsafe (``_UNREACHABLE``) one.
    """
    try:
        chain = walk(root=start, path=tokens, via=via, datasets_by_name=datasets_by_name, judge_revisits=False)
    except AmbiguousRelationshipPathError:
        return (None, _AMBIGUOUS, ())
    except MissingInstantError:
        return (None, _UNREACHABLE, ())
    if chain is None:
        return (None, _NO_EDGE, ())
    universe = list_universe(datasets_by_name)
    if not all(provably_to_one(edge=e, target_dataset=universe[e.to])
               or (associate and _associates(edge=e, datasets_by_name=universe)) for e in chain):
        return (None, _UNREACHABLE, ())
    return (universe[chain[-1].to] if chain else start, _OK, canonical_path(chain))


def _anchored_tokens(
    *, start: SlayerDataset, parts: list[str], datasets_by_name: dict[str, SlayerDataset],
) -> tuple[tuple[KeyPath, list[str]] | None, str]:
    """``item``'s path from ``start``: the canonical route binding takes to its anchor, and its explicit route."""
    anchor = find_anchor(parts[0], quoted=False, reader=start, datasets_by_name=datasets_by_name)
    if anchor is None:
        return None, _UNREACHABLE
    try:
        reached = anchor_route(reader=start, anchor=anchor, datasets_by_name=datasets_by_name, rest=parts[1:])
    except UnresolvableDimensionRelationshipError:
        safe = safe_route_reachable(root=start, target_dataset=anchor.name, datasets_by_name=datasets_by_name)
        return None, _AMBIGUOUS if safe else _UNREACHABLE
    if reached.unrelated:
        return None, _UNREACHABLE
    return (tuple(reached.route), parts[1:-1]), _OK


def probe_item(
    *, root: str, item: str, datasets_by_name: dict[str, SlayerDataset], associate: bool = False,
) -> tuple[str, KeyPath]:
    """Route ``item`` (``anchor[.route].leaf``) from ``root`` as binding does; ``(verdict, canonical path)`` — hops are
    its length.

    The anchor is reached by its only to-one path, else its only route (the shared anchor resolver); the item is
    determined when every hop of that path and its explicit route is provably to-one and the leaf is a field on the
    terminal dataset. Verdict is ``_OK`` then, ``_AMBIGUOUS`` when two to-one paths reach the anchor or a hop spans
    parallel edges, else ``_UNREACHABLE``.
    """
    parts = list(name_segments(item))
    leaf = parts[-1]
    start = datasets_by_name.get(root)
    if start is None or len(parts) < 2:
        return (_UNREACHABLE, ())
    anchored, verdict = _anchored_tokens(start=start, parts=parts, datasets_by_name=datasets_by_name)
    if anchored is None:
        return (verdict, ())
    route, tokens = anchored
    terminal, verdict, hops = _walk_to_one(start=start, tokens=tokens, via=route, datasets_by_name=datasets_by_name,
                                           associate=associate)
    if terminal is None:
        return (_UNREACHABLE if verdict == _NO_EDGE else verdict, ())
    # A saved metric read in a dimension is the terminal's own (binding refuses an aggregate there).
    if terminal.get_field(leaf) is None and terminal.get_metric(leaf) is None:
        return (_UNREACHABLE, ())
    return (_OK, hops)


def determined_path(*, root: str, item: str, datasets_by_name: dict[str, SlayerDataset]) -> KeyPath | None:
    """``item``'s canonical path from ``root`` when ``root`` determines it, an unproven hop by association as the
    dimension anchor counts it (semantics 12.2), else ``None``."""
    verdict, path = probe_item(root=root, item=item, datasets_by_name=datasets_by_name, associate=True)
    return path if verdict == _OK else None


def ambiguity_resolved_path(*, root: str, item: str, datasets_by_name: dict[str, SlayerDataset]) -> KeyPath | None:
    """For a ``dataset.leaf`` item whose probe fails only on ambiguity, its tie-break-best fan-out-free canonical path."""
    if probe_item(root=root, item=item, datasets_by_name=datasets_by_name)[0] != _AMBIGUOUS:
        return None
    *path, leaf = list(name_segments(item))
    target = datasets_by_name.get(path[0]) if len(path) == 1 else None
    if target is None or target.get_field(leaf) is None:
        return None
    route = shortest_route(root=datasets_by_name[root], target=target.name, datasets_by_name=datasets_by_name,
                           hop_filter=HopFilter.TO_ONE)
    return route.tokens if route is not None else None


def item_blockers(*, root: str, item: str, datasets_by_name: dict[str, SlayerDataset]) -> list[UnaddressablePair]:
    """The unaddressable pairs that keep ``item``'s path from resolving from ``root``."""
    start = datasets_by_name.get(root)
    parts = list(name_segments(item))
    if start is None:
        return []
    anchored, _verdict = _anchored_tokens(start=start, parts=parts, datasets_by_name=datasets_by_name)
    if anchored is None:
        anchor = find_anchor(parts[0], quoted=False, reader=start, datasets_by_name=datasets_by_name)
        if anchor is None or anchor.name == start.name:
            return []
        return blocking_pairs(root=start, target=anchor.name, datasets_by_name=datasets_by_name)
    route, rest = anchored
    path = (*route, *rest)
    if not path:
        return []
    first = path[0]
    if not isinstance(first, str):
        return []
    try:
        if walk(root=start, path=rest, via=route, datasets_by_name=datasets_by_name,
                judge_revisits=False) is not None or len(path) > 1:
            return []
    except AmbiguousRelationshipPathError as e:
        return [p for p in unaddressable_pairs(datasets_by_name=datasets_by_name)
                if {p.source_dataset, p.to} == {e.source_dataset, e.target_dataset}]
    except MissingInstantError:
        return []
    return blocking_pairs(root=start, target=first, datasets_by_name=datasets_by_name)


class CandidateVerdict(BaseModel):
    """A candidate population's determination outcome over the item set."""

    dataset_name: str
    viable: bool
    ambiguous_blocked: bool
    ambiguous_item: str | None = None
    reachable_items: list[str]
    unreachable_items: list[str]


def evaluate_candidates(
    *, items: list[str], candidates: list[str], datasets_by_name: dict[str, SlayerDataset], associate: bool = False,
) -> list[CandidateVerdict]:
    """Probe every candidate over every determination item."""
    verdicts: list[CandidateVerdict] = []
    for name in candidates:
        probes = {it: probe_item(root=name, item=it, datasets_by_name=datasets_by_name, associate=associate)
                  for it in items}
        statuses = [v for v, _ in probes.values()]
        reachable = [it for it in items if probes[it][0] == _OK]
        unreachable = [it for it in items if probes[it][0] != _OK]
        viable = all(s == _OK for s in statuses)
        ambiguous_blocked = _UNREACHABLE not in statuses and _AMBIGUOUS in statuses
        ambiguous_item = next(
            (it for it in items if probes[it][0] == _AMBIGUOUS), None
        )
        verdicts.append(CandidateVerdict(
            dataset_name=name,
            viable=viable,
            ambiguous_blocked=ambiguous_blocked,
            ambiguous_item=ambiguous_item,
            reachable_items=reachable,
            unreachable_items=unreachable,
        ))
    return verdicts


def possible_determiners(
    *, items: list[str], candidates: list[str], datasets_by_name: dict[str, SlayerDataset], associate: bool,
) -> list[str]:
    """``candidates`` that may determine every item: reaching its anchor along hops ``_walk_to_one`` admits, or reading
    its first segment as their own; every viable or ambiguity-blocked candidate is among them."""
    universe = list_universe(datasets_by_name)
    incident: dict[str, list[OrientedRelationship]] = {}

    def hops(name: str) -> list[OrientedRelationship]:
        if name not in incident:
            incident[name] = neighbors(dataset=universe[name], datasets_by_name=universe)
        return incident[name]

    reach: dict[str, set[str]] = {}
    allowed: list[Optional[set[str]]] = []
    for item in items:
        parts = list(name_segments(item))
        anchor = find_anchor(parts[0], quoted=False, reader=None, datasets_by_name=datasets_by_name)
        if anchor is not None and _route_ambiguous(anchor=anchor, parts=parts, datasets_by_name=datasets_by_name):
            allowed.append(None)
            continue
        if anchor is not None and anchor.name not in reach:
            reach[anchor.name] = _reaching_to_one(target=anchor.name, universe=universe, hops=hops, associate=associate)
        allowed.append(set() if anchor is None else reach[anchor.name])

    def kept(name: str) -> bool:
        reader = datasets_by_name.get(name)
        return all(
            found is None or name in found or (reader is not None and _reads_head(reader=reader, head=name_segments(item)[0]))
            for item, found in zip(items, allowed))

    return [c for c in candidates if kept(c)]


def _route_ambiguous(*, anchor: SlayerDataset, parts: list[str], datasets_by_name: dict[str, SlayerDataset]) -> bool:
    """The item's explicit route after its anchor is ambiguous from it."""
    try:
        walk(root=anchor, path=parts[1:-1], datasets_by_name=datasets_by_name, judge_revisits=False)
    except AmbiguousRelationshipPathError:
        return True
    except MissingInstantError:
        return False
    return False


def _reaching_to_one(
    *, target: str, universe: dict[str, SlayerDataset], hops: Callable[[str], list[OrientedRelationship]],
    associate: bool,
) -> set[str]:
    """Every dataset reaching ``target`` along hops (``hops``: a dataset's incident edges) each provably to-one, or with
    ``associate`` associating."""
    def admits(edge: OrientedRelationship) -> bool:
        return edge.to in universe and (provably_to_one(edge=edge, target_dataset=universe[edge.to])
                                        or (associate and _associates(edge=edge, datasets_by_name=universe)))

    seen = {target}
    frontier = deque([target])
    while frontier:
        node = frontier.popleft()
        for back in hops(node):
            source = back.to
            if source in seen or source not in universe:
                continue
            if any(e.to == node and admits(e) for e in hops(source)):
                seen.add(source)
                frontier.append(source)
    return seen


def _reads_head(*, reader: SlayerDataset, head: str) -> bool:
    """``reader`` may read ``head`` as its own: a joined alias, its spelling or its name."""
    return any(match_name(name=head, declared=[n], quoted=False) is not None
               for n in (*reader.joined_aliases, reader.spelling, reader.name))


def _reaches_determining(
    *, root: str, target: str, datasets_by_name: dict[str, SlayerDataset], associate: bool,
) -> bool:
    """``root`` determines ``target``: binding's route to it satisfies the viability hop rule."""
    if root == target:
        return True
    start = datasets_by_name[root]
    try:
        reached = anchor_route(reader=start, anchor=datasets_by_name[target], datasets_by_name=datasets_by_name)
    except UnresolvableDimensionRelationshipError:
        return False
    if reached.unrelated:
        return False
    _terminal, verdict, _path = _walk_to_one(start=start, tokens=[], via=reached.route,
                                             datasets_by_name=datasets_by_name, associate=associate)
    return verdict == _OK


def select_anchor(
    *, items: list[str], viable: Sequence[str], datasets_by_name: dict[str, SlayerDataset], associate: bool,
) -> str:
    """Among ``viable`` candidates: the one Ossie qualifies, else the only closest when every other reads the items
    through it; several closest, or one read around, raise the tie."""
    ossie = _ossie_anchor(items, datasets_by_name=datasets_by_name)
    if ossie is not None and ossie in viable:
        return ossie

    def determines(c: str, d: str) -> bool:
        return _reaches_determining(root=c, target=d, datasets_by_name=datasets_by_name, associate=associate)

    classes = closest_classes(list(viable), determines=determines)
    tied = [n for c in classes for n in c]
    if len(tied) == 1:
        around = [c for c in viable if c != tied[0] and not _reads_through(
            reader=c, anchor=tied[0], items=items, datasets_by_name=datasets_by_name, associate=associate)]
        if not around:
            return tied[0]
        tied += [n for c in closest_classes(around, determines=determines) for n in c]
    raise PopulationInferenceError(PopulationErrorReason.TIE, candidates=sorted(tied))


def _reads_through(
    *, reader: str, anchor: str, items: list[str], datasets_by_name: dict[str, SlayerDataset], associate: bool,
) -> bool:
    """``reader`` reads every item along its route to ``anchor`` followed by ``anchor``'s own path to the item."""
    if not _reaches_determining(root=reader, target=anchor, datasets_by_name=datasets_by_name, associate=associate):
        return False
    route = anchor_route(reader=datasets_by_name[reader], anchor=datasets_by_name[anchor],
                         datasets_by_name=datasets_by_name).route

    def path(root: str, item: str) -> KeyPath:
        return tuple(probe_item(root=root, item=item, datasets_by_name=datasets_by_name, associate=associate)[1])

    return all(path(reader, it) == (*route, *path(anchor, it)) for it in items)


# --------------------------------------------------------------------------- #
# Datasource scoping (spec: Datasource scoping for root-less queries).
# --------------------------------------------------------------------------- #
def _saved_metric_in_every_scope(
    ref: str, *, dataset_scopes: list[dict[str, SlayerDataset]]
) -> bool:
    """Whether ``ref`` resolves to a saved metric in every scope holding its anchor dataset.

    A scope where the anchor dataset is absent abstains; a field in any scope keeps the reference.
    """
    scopes = [s for s in dataset_scopes if name_segments(ref)[0] in s]
    return bool(scopes) and all(
        _is_saved_metric_ref(ref, datasets_by_name=s) for s in scopes
    )


def _anchor_names(
    query: SlayerQuery, *, dataset_scopes: list[dict[str, SlayerDataset]] | None = None
) -> set[str]:
    """First segments of the dotted references of the dimensions, time dimensions and field-typed filters, read
    from the parser so string literals never surface. With ``dataset_scopes`` a filter reference resolving to a
    saved metric is excluded."""
    refs = _query_dimension_refs(query)
    for f in query.filter_conditions:
        filter_refs, _ = _parsed_filter_refs(f, root=query.population_name)
        refs.extend(
            r for r in filter_refs
            if not dataset_scopes
            or not _saved_metric_in_every_scope(r, dataset_scopes=dataset_scopes)
        )
    refs.extend(_restriction_refs(query))
    root = query.population_name
    # A bare name in a root-less query is an alias (or refused): it anchors nothing.
    heads = {name_segments(ref)[0] for ref in refs if len(name_segments(ref)) > 1}
    return heads | ({root} if root is not None and any(r and len(name_segments(r)) == 1 for r in refs) else set())


async def _classification_scopes(
    *, storage: StorageBackend, data_source: str | None, anchors: set[str]
) -> tuple[dict[str, dict[str, SlayerDataset]], dict[str, set[str]]]:
    """``(datasets-by-name per candidate datasource, each query-backed one as its final stage defines it,
    datasources per dataset name)``.

    Candidates are the datasources holding at least one syntactic anchor dataset —
    or just the explicit ``data_source``, which pins scoping before anchor voting.
    """
    ds_by_dataset: dict[str, set[str]] = {}
    if data_source is not None:
        candidates = {data_source}
    else:
        for ds, name in await storage._list_all_dataset_identities():
            ds_by_dataset.setdefault(name, set()).add(ds)
        candidates = set().union(
            *(ds_by_dataset[a] for a in anchors if a in ds_by_dataset)
        )
    scopes: dict[str, dict[str, SlayerDataset]] = {}
    for ds in sorted(candidates):
        stored = {m.name: m for m in all_or_raise(await storage.load_datasets(data_source=ds))}
        scopes[ds] = with_query_backed(stored, zones=StageZones()) if any(
            d.source_queries for d in stored.values()) else stored
    return scopes, ds_by_dataset


async def query_datasource(
    *, storage: StorageBackend, anchors: Iterable[tuple[str, bool]], metrics: Iterable[tuple[str, bool]] = (),
) -> str | None:
    """The single datasource holding every one of ``anchors`` (dataset names) and ``metrics`` (bare model-scoped metric
    names), each with whether it is quoted, that exists anywhere (``None`` when none does); raises as inference does
    when several hold them together, or none does."""
    names_by_ds: dict[str, list[str]] = {}
    for ds, name in await storage._list_all_dataset_identities():
        names_by_ds.setdefault(ds, []).append(name)
    # Each anchor resolves within each datasource, so names differing only in case across datasources never clash.
    ds_by_anchor = _holders(kind="dataset", refs=anchors, names_by_ds=names_by_ds)
    metrics = list(metrics)
    if metrics:
        datasources = await storage.list_datasources()
        listed = await asyncio.gather(*(storage.list_model_scoped_metrics(ds) for ds in datasources))
        metric_names = {ds: [m.name for m in found] for ds, found in zip(datasources, listed)}
        ds_by_anchor |= _holders(kind="metric", refs=metrics, names_by_ds=metric_names)
    if not ds_by_anchor:
        return None
    return _resolve_datasource(ds_by_dataset=ds_by_anchor, data_source=None, anchors=set(ds_by_anchor))


def _holders(
    *, kind: str, refs: Iterable[tuple[str, bool]], names_by_ds: dict[str, list[str]],
) -> dict[str, set[str]]:
    """Each found ref's anchor key → the datasources declaring it."""
    found: dict[str, set[str]] = {}
    for name, quoted in refs:
        for ds, names in names_by_ds.items():
            if match_name(name=name, declared=names, quoted=quoted) is not None:
                found.setdefault(_anchor_key(kind, name, quoted), set()).add(ds)
    return found


def _anchor_key(kind: str, name: str, quoted: bool) -> str:
    """One anchor of ``query_datasource``: its kind, name and quoting tell it apart from every other."""
    return f"{kind}\x1f{name}\x1f{quoted}"


def _resolve_datasource(
    *, ds_by_dataset: dict[str, set[str]], data_source: str | None, anchors: set[str]
) -> str:
    """The single datasource holding every referenced anchor dataset, or fail closed."""
    if data_source is not None:
        return data_source
    relevant = [a for a in anchors if a in ds_by_dataset]
    if not relevant:
        raise PopulationInferenceError(PopulationErrorReason.NO_DATASOURCE)
    candidate = set.intersection(*(ds_by_dataset[a] for a in relevant))
    if not candidate:
        involved = sorted(set().union(*(ds_by_dataset[a] for a in relevant)))
        raise PopulationInferenceError(
            PopulationErrorReason.NO_DATASOURCE, datasources=involved
        )
    if len(candidate) > 1:
        raise PopulationInferenceError(
            PopulationErrorReason.AMBIGUOUS_DATASOURCE, datasources=sorted(candidate)
        )
    return candidate.pop()


# --------------------------------------------------------------------------- #
# The spine factor (queries/time-spine).
# --------------------------------------------------------------------------- #
def spine_factor_out(query: SlayerQuery) -> SlayerQuery:
    """``query``'s P factor: its spine time dimensions and spine filters removed (metrics too)."""
    return query.model_copy(update={
        "dimensions": [d for d in query.dimensions or [] if not reads_spine(d.field)] or None,
        "time_dimensions": [td for td in query.time_dimensions or [] if not reads_spine(td.field)] or None,
        "filters": [f for f in query.filter_conditions if not _spine_only_filter(f)] or None,
        "metrics": None,
    })


def _spine_only_filter(filter_str: str) -> bool:
    refs, ok = _all_filter_refs(filter_str, root=None)
    return ok and bool(refs) and all(names_spine(r) for r in refs)


def _qualified_refs(parsed) -> list[str]:
    """Every dotted reference in ``parsed``, aggregation sources included."""
    out: list[str] = []
    for node in walk_parsed_refs(parsed):
        if isinstance(node, AggCall):
            out.extend(_qualified_refs(node.source))
        elif isinstance(node, DottedRef):
            out.append(_ref_str(node))
    return out


def metric_anchor_names(query: SlayerQuery) -> set[str]:
    """First segments of every dotted reference in ``query``'s metrics, aggregation sources included."""
    names: set[str] = set()
    for m in query.metrics or []:
        try:
            parsed = _parse(m.metric, root=query.population_name)
        except Exception:
            continue
        names.update(name_segments(ref)[0] for ref in _qualified_refs(parsed))
    return names - {TIME_SPINE_DATASET}


async def infer_spine_population(
    *,
    query: SlayerQuery,
    storage: StorageBackend,
    data_source: str | None = None,
    sibling_stage_names: set[str] | None = None,
    sibling_stages: Mapping[str, SiblingStage] | None = None,
    sibling_datasets: Mapping[str, set[str]] | None = None,
) -> PopulationChoice:
    """P for a spine query: the anchor of its other dimensions, else the unit (``time_spine``)."""
    factor = spine_factor_out(query)
    siblings = _siblings(sibling_stages, sibling_stage_names)
    if factor.dimensions or factor.time_dimensions:
        return await infer_population(query=factor, storage=storage, data_source=data_source, sibling_stages=siblings,
                                      sibling_datasets=sibling_datasets)
    return PopulationChoice(
        datasets=(TIME_SPINE_DATASET,),
        data_source=await spine_datasource(
            queries=[query], storage=storage, data_source=data_source, sibling_stage_names=set(siblings),
            sibling_datasets=sibling_datasets,
        ),
    )


async def spine_datasource(
    *,
    queries: list[SlayerQuery],
    storage: StorageBackend,
    data_source: str | None,
    sibling_stage_names: set[str] | None = None,
    sibling_datasets: Mapping[str, set[str]] | None = None,
) -> str:
    """The datasource of spine-rooted queries: pinned, else the one holding every dataset they name, a sibling stage
    by the datasets it reads (``sibling_datasets``)."""
    if data_source is not None:
        return data_source
    anchors: set[str] = set()
    for q in queries:
        anchors |= _anchor_names(q) | metric_anchor_names(q) | {q.population_name or TIME_SPINE_DATASET}
    reads = await _as_stored(sibling_datasets or {}, storage=storage, data_source=None)
    anchors = _stored_anchors(anchors, siblings=set(sibling_stage_names or ()), reads=reads) - {TIME_SPINE_DATASET}
    if not anchors:
        datasources = await storage.list_datasources()
        if len(datasources) == 1:
            return datasources[0]
    _scopes, ds_by_dataset = await _classification_scopes(
        storage=storage, data_source=None, anchors=anchors,
    )
    return _resolve_datasource(ds_by_dataset=ds_by_dataset, data_source=None, anchors=anchors)


def _spelled_paths(verdict: CandidateVerdict, *, datasets_by_name: dict[str, SlayerDataset]) -> str:
    """The explicit spellings of ``verdict``'s ambiguous item from its candidate, as a clause."""
    item = verdict.ambiguous_item
    reader = datasets_by_name.get(verdict.dataset_name)
    if item is None or reader is None:
        return ""
    parts = list(name_segments(item))
    anchor = find_anchor(parts[0], quoted=False, reader=reader, datasets_by_name=datasets_by_name)
    if anchor is None:
        return ""
    spellings = explicit_spellings(reader=reader, anchor=anchor, datasets_by_name=datasets_by_name, rest=parts[1:])
    return f"; spell the path: {', '.join(repr(p) for p in spellings)}" if spellings else ""


# --------------------------------------------------------------------------- #
# Anchors and refusals (queries/references).
# --------------------------------------------------------------------------- #
def _entry_trees(query: SlayerQuery, *, metrics: bool) -> list[Any]:
    """The parse trees of the query's dimensions, time dimensions and filters (and metrics), unparseable ones skipped."""
    out: list[Any] = [star for d in query.dimensions or [] if (star := d.dataset_star) is not None]
    texts = [d.field for d in query.dimensions or [] if d.dataset_star is None]
    texts += [td.field for td in query.time_dimensions or []]
    texts += list(query.filter_conditions)
    if metrics:
        texts += [m.metric for m in query.metrics or []]
    for text in texts:
        try:
            out.append(parse_template(text))
        except Exception:  # noqa: BLE001 — an unparseable text is reported where it binds
            continue
    return out


async def _visible_datasets(*, storage: StorageBackend, data_source: str | None) -> dict[str, SlayerDataset]:
    """Every dataset the caller sees (in ``data_source`` when pinned), for a refusal's suggestions."""
    names = [ds for ds in await storage.list_datasources() if data_source in (None, ds)]
    out: dict[str, SlayerDataset] = {}
    for ds in names:
        loaded, _unloaded = await storage.load_datasets(data_source=ds)
        out.update({m.name: m for m in loaded if m.name not in out})
    return out


async def _anchor_spellings(
    query: SlayerQuery, *, storage: StorageBackend, data_source: str | None, siblings: Mapping[str, SiblingStage],
) -> SlayerQuery:
    """``query`` with each first segment spelled as the dataset or sibling stage it anchors at; a bare name, ``count(*)``
    or a first segment naming no dataset is refused as binding refuses it."""
    aliases = [*declared_names(query), *_bare_dataset_dimensions(query)]
    anchors = await _anchor_table(storage=storage, data_source=data_source, siblings=siblings)
    respell: dict[str, str] = {}
    respell_quoted: dict[str, str] = {}
    for tree in _entry_trees(query, metrics=True):
        for node, _agg in walk_references(tree):
            if isinstance(node, StarSource):
                raise unqualified_count(await _would_infer(query, storage=storage, data_source=data_source,
                                                           siblings=siblings))
            name = await _anchor_name(node, aliases=aliases, anchors=anchors, storage=storage,
                                      data_source=data_source)
            if name is not None and name != node.parts[0]:
                (respell_quoted if node.quoted_at(0) else respell)[node.parts[0]] = name
    return _respelled_heads(query, respell=respell, respell_quoted=respell_quoted)


def _bare_dataset_dimensions(query: SlayerQuery) -> list[str]:
    """The bare one-segment dimensions binding may read as a dataset's star form: binding judges them."""
    return [ref.name for d in query.dimensions or []
            if (ref := d.ref) is not None and len(ref.parts) == 1 and d.alias is None and d.label is None]


async def _anchor_table(
    *, storage: StorageBackend, data_source: str | None, siblings: Mapping[str, SiblingStage],
) -> dict[str, SlayerDataset]:
    """Every name a first segment may anchor at: the visible datasets and the spine, and the sibling stages, spelled as
    stages so they precede a same-named dataset."""
    identities = await storage._list_all_dataset_identities()
    names = sorted({n for ds, n in identities if data_source in (None, ds)} | {TIME_SPINE_DATASET})
    table = {n: SlayerDataset.model_construct(name=n) for n in names}
    table.update({f"<stage {s}>": SlayerDataset.model_construct(name=s).with_spelling(s) for s in sorted(siblings)})
    return table


async def _anchor_name(
    node: Ref | DottedRef, *, aliases: list[str], anchors: dict[str, SlayerDataset], storage: StorageBackend,
    data_source: str | None,
) -> str | None:
    """The dataset a dotted ``node`` anchors at (``None`` for an alias); a bare non-alias or unknown anchor refused."""
    if isinstance(node, Ref):
        if match_name(name=node.name, declared=aliases, quoted=node.quoted) is None:
            raise unknown_metric(node.name, datasets=(
                await _visible_datasets(storage=storage, data_source=data_source)).values())
        return None
    hit = find_anchor(node.parts[0], quoted=node.quoted_at(0), reader=None, datasets_by_name=anchors)
    if hit is None:
        visible = await _visible_datasets(storage=storage, data_source=data_source)
        raise edge_first_refusal(node.parts, datasets_by_name=visible) or unknown_dataset(node.parts)
    return hit.name


def _respelled_heads(query: SlayerQuery, *, respell: dict[str, str], respell_quoted: dict[str, str]) -> SlayerQuery:
    """``query`` with each first segment written as its dataset's name (a quoted one quoted), every other byte kept."""
    if not (respell or respell_quoted):
        return query

    def quoted(head: str) -> str | None:
        name = respell_quoted.get(head)
        return None if name is None else '"' + name.replace('"', '""') + '"'

    def heads(text: str) -> str:
        return respell_path_heads(text, respell=respell.get, respell_quoted=quoted)
    return query.model_copy(update={
        "dimensions": [d.model_copy(update={"field": heads(d.field)}) for d in query.dimensions or []] or None,
        "time_dimensions": [td.model_copy(update={"field": heads(td.field)})
                            for td in query.time_dimensions or []] or None,
        "filters": [heads(f) for f in query.filter_conditions] or None,
        "metrics": [m.model_copy(update={"metric": heads(m.metric)}) for m in query.metrics or []] or None,
    })


async def _would_infer(
    query: SlayerQuery, *, storage: StorageBackend, data_source: str | None, siblings: Mapping[str, SiblingStage],
) -> str | None:
    """The population inference picks for ``query``'s dimensions and filters, if it picks one."""
    def starless(text: str) -> bool:
        try:
            return not any(isinstance(n, StarSource) for n, _ in walk_references(parse_template(text)))
        except Exception:  # noqa: BLE001
            return False
    rest = query.model_copy(update={"metrics": None, "filters": [f for f in query.filter_conditions if starless(f)] or None})
    if not (rest.dimensions or rest.time_dimensions or rest.filters):
        return None
    try:
        choice = await infer_population(query=rest, storage=storage, data_source=data_source, sibling_stages=siblings)
    except SlayerError:
        return None
    return choice.dataset_name if choice.single else None


# --------------------------------------------------------------------------- #
# Entry point.
# --------------------------------------------------------------------------- #
def _components(datasets_by_name: dict[str, SlayerDataset]) -> dict[str, str]:
    """Each dataset's connected component (declared relationships, either direction), named by a representative."""
    parent = {n: n for n in datasets_by_name}

    def find(x: str) -> str:
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    for dataset in datasets_by_name.values():
        for rel in dataset.relationships:
            if rel.to in parent:
                parent[find(dataset.name)] = find(rel.to)
    return {n: find(n) for n in parent}


def _ossie_anchor(items: list[str], *, datasets_by_name: dict[str, SlayerDataset]) -> str | None:
    """The one dataset of a ``dataset.field`` item reaching every other item's dataset along Ossie steps, if unique."""
    heads: list[str] = []
    for item in items:
        try:
            ref = parse_template(item)
        except ValueError:
            return None
        if not isinstance(ref, DottedRef) or len(ref.parts) != 2:
            return None
        anchor = find_anchor(ref.parts[0], quoted=ref.quoted_at(0), reader=None, datasets_by_name=datasets_by_name)
        if anchor is None:
            return None
        heads.append(anchor.name)
    heads = list(dict.fromkeys(heads))
    # Reachability first (one bounded search per head), so a missing Ossie route never enumerates every simple path.
    reach = {h: reachable(root=datasets_by_name[h], datasets_by_name=datasets_by_name, hop_filter=HopFilter.OSSIE)
             for h in heads}
    qualified = [h for h in heads if all(
        o == h or (o in reach[h] and routes(root=datasets_by_name[h], target=o, datasets_by_name=datasets_by_name,
                                            hop_filter=HopFilter.OSSIE, cap=1)) for o in heads)]
    return qualified[0] if len(qualified) == 1 else None


def _choose_anchor(
    *, items: list[str], candidates: list[str], datasets_by_name: dict[str, SlayerDataset], associate: bool,
) -> Optional[str]:
    """The viable anchor Ossie qualifies uniquely, else the only closest viable candidate; ``None`` when no candidate
    determines the items and none is blocked by ambiguity, which is refused."""
    possible = possible_determiners(items=items, candidates=candidates, datasets_by_name=datasets_by_name,
                                    associate=associate)
    verdicts = evaluate_candidates(items=items, candidates=possible, datasets_by_name=datasets_by_name,
                                   associate=associate)
    viable = [v.dataset_name for v in verdicts if v.viable]
    if viable:
        return select_anchor(items=items, viable=viable, datasets_by_name=datasets_by_name, associate=associate)
    if any(v.ambiguous_blocked for v in verdicts):
        raise _refusal(items=items, candidates=candidates, datasets_by_name=datasets_by_name, associate=associate)
    return None


def _refusal(
    *, items: list[str], candidates: list[str], datasets_by_name: dict[str, SlayerDataset], associate: bool,
) -> PopulationInferenceError:
    """Why no candidate determines ``items``, judged over every candidate."""
    verdicts = evaluate_candidates(items=items, candidates=candidates, datasets_by_name=datasets_by_name,
                                   associate=associate)
    pairs = {
        p.describe(): None
        for v in verdicts for it in v.unreachable_items
        for p in item_blockers(root=v.dataset_name, item=it, datasets_by_name=datasets_by_name)
    }
    blocked = [v for v in verdicts if v.ambiguous_blocked]
    if blocked:
        first = blocked[0]
        return PopulationInferenceError(
            PopulationErrorReason.AMBIGUOUS_PATH,
            candidates=[v.dataset_name for v in blocked],
            detail="; ".join([
                f"from candidate {first.dataset_name!r}, the relationship path to "
                f"{first.ambiguous_item!r} is ambiguous{_spelled_paths(first, datasets_by_name=datasets_by_name)}",
                *pairs,
            ]),
        )
    return PopulationInferenceError(
        PopulationErrorReason.NO_VIABLE_CANDIDATE, candidates=sorted(candidates),
        detail="; ".join(pairs) or None,
    )


def dimension_anchor(
    query: SlayerQuery, *, datasets_by_name: dict[str, SlayerDataset], raw_rows: bool = False,
    stages: frozenset[str] = frozenset(),
) -> DimensionAnchor:
    """``query``'s dimension anchor (semantics 12.2); raw rows probe provable determination only, with no product."""
    return items_anchor(determination_items(query, datasets_by_name=datasets_by_name),
                        datasets_by_name=datasets_by_name, raw_rows=raw_rows, stages=stages)


def items_anchor(
    items: list[str], *, datasets_by_name: dict[str, SlayerDataset], raw_rows: bool = False,
    stages: frozenset[str] = frozenset(),
) -> DimensionAnchor:
    """The dimension anchor of determination ``items`` (``anchor[.route].leaf``); ``stages`` and members' private
    readings are never candidates."""
    if not items:
        return DimensionAnchor()
    component = {n: c for n, c in _components(datasets_by_name).items()
                 if n not in stages and not is_copy(datasets_by_name[n])}
    groups: dict[str, list[str]] = {}
    for item in items:
        head = name_segments(item)[0]
        found = find_anchor(head, quoted=False, reader=None, datasets_by_name=datasets_by_name)
        name = found.name if found is not None else head
        groups.setdefault(component.get(name, name), []).append(item)
    if len(groups) > 1 and raw_rows:
        return DimensionAnchor(error=PopulationInferenceError(
            PopulationErrorReason.NO_VIABLE_CANDIDATE,
            detail=f"no join path connects the dimensions {items}; raw rows need one dataset determining every "
                   f"dimension",
        ))
    try:
        factors = [_group_anchor(group, datasets_by_name=datasets_by_name, raw_rows=raw_rows, candidates=(
            sorted(n for n, c in component.items() if c == key) if len(groups) > 1 else sorted(component)))
            for key, group in groups.items()]
    except PopulationInferenceError as e:
        return DimensionAnchor(error=e)
    return DimensionAnchor(
        datasets=tuple(f if isinstance(f, str) else f.reader for f in factors),
        linkages=tuple(f for f in factors if isinstance(f, LinkageAnchor)),
    )


def _group_anchor(
    group: list[str], *, datasets_by_name: dict[str, SlayerDataset], raw_rows: bool, candidates: list[str],
) -> str | LinkageAnchor:
    """A connected group's anchor: its determining dataset, else (outside raw rows) its linkage."""
    associate = not raw_rows
    anchor = _choose_anchor(items=group, datasets_by_name=datasets_by_name, associate=associate,
                            candidates=candidates)
    if anchor is not None:
        return anchor
    linkage = None if raw_rows else _linkage(group, datasets_by_name=datasets_by_name)
    if linkage is not None:
        return linkage
    raise _refusal(items=group, candidates=candidates, datasets_by_name=datasets_by_name, associate=associate)


# --------------------------------------------------------------------------- #
# The linkage of a connected group no dataset determines (semantics 12.2).
# --------------------------------------------------------------------------- #
def _occurrence(edge: OrientedRelationship) -> tuple:
    """A hop's relationship occurrence, whichever way it is walked."""
    forward = edge.source_dataset == edge.declaring_dataset
    pairs = tuple(tuple(p) if forward else (p[1], p[0]) for p in edge.column_pairs)
    return (edge.declaring_dataset, edge.name, edge.to if forward else edge.source_dataset, pairs)


def _linking_chain(
    *, reader: str, anchor: str, datasets_by_name: dict[str, SlayerDataset], ambiguous: dict[str, None],
) -> Optional[list[OrientedRelationship]]:
    """The hops by which ``reader`` reaches ``anchor`` (Principle 1); ``None`` with its alternatives recorded in
    ``ambiguous`` when several routes do."""
    source, target = datasets_by_name[reader], datasets_by_name[anchor]
    try:
        reached = anchor_route(reader=source, anchor=target, datasets_by_name=datasets_by_name)
        chain = walk(root=source, path=list(reached.route), datasets_by_name=datasets_by_name, judge_revisits=False)
    except (UnresolvableDimensionRelationshipError, AmbiguousRelationshipPathError):
        ambiguous.update(dict.fromkeys(explicit_spellings(reader=source, anchor=target,
                                                          datasets_by_name=datasets_by_name)))
        return None
    return None if reached.unrelated or chain is None else list(chain)


def _linkage(items: list[str], *, datasets_by_name: dict[str, SlayerDataset]) -> Optional[LinkageAnchor]:
    """The linkage of ``items``: their values linked along the one join path between their anchors, read from the
    first anchor; ``None`` when the items cannot be linked. Members linked by several paths raise the ambiguous
    linkage."""
    members: list[tuple[str, list[str]]] = []
    for item in items:
        parts = list(name_segments(item))
        anchor = find_anchor(parts[0], quoted=False, reader=None, datasets_by_name=datasets_by_name)
        if anchor is None or len(parts) < 2:
            return None
        members.append((anchor.name, parts[1:-1]))
    anchors = sorted({a for a, _ in members})
    reader = anchors[0]
    ambiguous: dict[str, None] = {}
    found = {(a, b): _linking_chain(reader=a, anchor=b, datasets_by_name=datasets_by_name, ambiguous=ambiguous)
             for a in anchors for b in anchors if a != b}
    if ambiguous:
        raise _ambiguous_linkage(items, paths=list(ambiguous))
    chains: dict[tuple[str, str], list[OrientedRelationship]] = {}
    for pair, walked in found.items():
        if walked is None:
            return None
        chains[pair] = walked
    branch = {a: [] if a == reader else chains[(reader, a)] for a in anchors}
    occ = {a: [_occurrence(e) for e in branch[a]] for a in anchors}
    for (a, b), chain in chains.items():
        shared = 0
        while shared < min(len(occ[a]), len(occ[b])) and occ[a][shared] == occ[b][shared]:
            shared += 1
        if [_occurrence(e) for e in chain] != [*reversed(occ[a][shared:]), *occ[b][shared:]]:
            through_reader = [*(reverse_token(e) for e in reversed(branch[a][shared:])),
                              *canonical_path(branch[b][shared:])]
            raise _ambiguous_linkage(items, paths=[qualified_reference(a, *map(display_token, canonical_path(chain))),
                                                   qualified_reference(a, *map(display_token, through_reader))])
    return _linkage_of(reader=reader, members=members, branch=branch, datasets_by_name=datasets_by_name)


def _linkage_of(
    *, reader: str, members: list[tuple[str, list[str]]], branch: dict[str, list[OrientedRelationship]],
    datasets_by_name: dict[str, SlayerDataset],
) -> Optional[LinkageAnchor]:
    """The linkage read from ``reader`` along each member's branch (its anchor's, then its explicit route); ``None``
    when a branch does not walk. Each hop is its own occurrence under its alias path, so the branches form a tree."""
    root = datasets_by_name[reader]
    branches: dict[tuple[KeyPath, str], None] = {}
    datasets = {reader}
    for anchor, route in members:
        tokens = [*canonical_path(branch[anchor]), *route]
        try:
            chain = walk(root=root, path=tokens, datasets_by_name=datasets_by_name, judge_revisits=False)
        except AmbiguousRelationshipPathError:
            return None
        if chain is None:
            return None
        if chain:
            if not chain[-1].column_pairs:
                return None
            branches.setdefault((canonical_path(chain), chain[-1].column_pairs[0][1]))
        datasets.update(e.to for e in chain)
    return LinkageAnchor(reader=reader, datasets=tuple(sorted(datasets)), branches=tuple(branches))


def _steps(
    root: SlayerDataset, path: Sequence[PathToken], *, datasets_by_name: dict[str, SlayerDataset],
) -> Optional[list[tuple[tuple, bool, str]]]:
    """``path``'s hops from ``root`` as (occurrence, walked forward, dataset reached); ``None`` when it does not walk."""
    try:
        chain = walk(root=root, path=list(path), datasets_by_name=datasets_by_name, judge_revisits=False)
    except (AmbiguousRelationshipPathError, UnresolvableDimensionRelationshipError):
        return None
    return None if chain is None else [
        (_occurrence(e), e.source_dataset == e.declaring_dataset, e.to) for e in chain]


def on_linkage(
    linkage: LinkageAnchor, *, host: SlayerDataset, paths: Sequence[Sequence[PathToken]],
    datasets_by_name: dict[str, SlayerDataset],
) -> bool:
    """Every path from ``host``, itself one dataset occurrence of ``linkage``, ends on the linkage's tree."""
    nodes: dict[tuple, str] = {(): linkage.reader}
    for route, _ in linkage.branches:
        steps = _steps(datasets_by_name[linkage.reader], route, datasets_by_name=datasets_by_name)
        if steps is None:
            return False
        nodes.update((tuple(s[:2] for s in steps[:i + 1]), to) for i, (_, _, to) in enumerate(steps))
    at_host = [node for node, dataset in nodes.items() if dataset == host.name]
    return len(at_host) == 1 and all(
        _walked(at_host[0], _steps(host, path, datasets_by_name=datasets_by_name)) in nodes for path in paths)


def _walked(start: tuple, steps: Optional[list[tuple[tuple, bool, str]]]) -> Optional[tuple]:
    """The tree node ``steps`` reach from ``start``, stepping back along a hop's own occurrence to its parent."""
    if steps is None:
        return None
    node = list(start)
    for occurrence, forward, _ in steps:
        if node and node[-1] == (occurrence, not forward):
            node.pop()
        else:
            node.append((occurrence, forward))
    return tuple(node)


def _ambiguous_linkage(items: list[str], *, paths: list[str]) -> PopulationInferenceError:
    return PopulationInferenceError(
        PopulationErrorReason.AMBIGUOUS_LINKAGE,
        detail=f"the dimensions {items} are linked by more than one join path: {', '.join(repr(p) for p in paths)}",
    )


def inferred_host(
    query: SlayerQuery, *, anchor: DimensionAnchor, siblings: Mapping[str, str] | None = None,
) -> Optional[str]:
    """The dataset an inferred stage is bound under, read from its dimensions and named datasets: its dimension
    anchor's first dataset, else the first stored dataset a metric, then a filter, names, else the first sibling stage they name,
    as its identity (``siblings``: name → identity)."""
    if anchor.datasets:
        return anchor.datasets[0]
    identities = siblings or {}
    stage: Optional[str] = None
    for head, quoted in _named_heads(query):
        sibling = match_name(name=head, declared=identities, quoted=quoted)
        if sibling is None:
            return head
        stage = stage or identities[sibling]
    return stage


def _named_heads(query: SlayerQuery) -> Iterator[tuple[str, bool]]:
    """The first segment (and whether it is quoted) of each dotted reference in the metrics, then the filters."""
    for text in [*(m.metric for m in query.metrics or []), *query.filter_conditions]:
        try:
            tree = parse_template(text)
        except Exception:  # noqa: BLE001 — an unparseable entry is refused where it binds
            continue
        stack = list(walk_parsed_refs(tree))
        while stack:
            node = stack.pop(0)
            if isinstance(node, AggCall):
                inputs = [node.source, *([node.filter] if node.filter is not None else [])]
                stack[:0] = [n for value in inputs for n in walk_parsed_refs(value) if n is not node]
            elif isinstance(node, DottedRef):
                yield node.parts[0], node.quoted_at(0)


def spine_pin_anchor(query: SlayerQuery, *, datasets_by_name: dict[str, SlayerDataset]) -> DimensionAnchor:
    """An inferred pin of the spine anchors nothing: the anchor of the stage's other dimensions."""
    return dimension_anchor(spine_factor_out(query), datasets_by_name=datasets_by_name)


def _filter_anchor_names(query: SlayerQuery) -> set[str]:
    """First segments of every dotted reference in ``query``'s filters, aggregation sources included."""
    names: set[str] = set()
    for f in query.filter_conditions:
        try:
            parsed = _parse(f, root=None)
        except Exception:  # noqa: BLE001 — an unparseable filter is refused where it binds
            continue
        names.update(name_segments(ref)[0] for ref in _qualified_refs(parsed))
    return names


def _filter_source_anchors(query: SlayerQuery, *, dataset_scopes: list[dict[str, SlayerDataset]]) -> set[str]:
    """First segments of the references inside filters' aggregations, a saved metric excepted."""
    names: set[str] = set()
    for f in query.filter_conditions:
        try:
            parsed = _parse(f, root=None)
        except Exception:  # noqa: BLE001 — an unparseable filter is refused where it binds
            continue
        names.update(name_segments(r)[0] for r in _qualified_refs(parsed)
                     if len(name_segments(r)) > 1 and not _saved_metric_in_every_scope(r, dataset_scopes=dataset_scopes))
    return names


def _scoping_anchors(query: SlayerQuery) -> set[str]:
    """The datasets that scope a root-less query's datasource: its dimensions', filters' and metrics' anchors."""
    return _anchor_names(query) | metric_anchor_names(query)


def stage_datasets(
    stages: Mapping[str, SlayerQuery], *, names: Mapping[str, str], inputs: Mapping[str, Sequence[str]] | None = None,
) -> dict[str, set[str]]:
    """Per stage identity, the datasets it reads, as written: its population's operands and its references' first
    segments (a set query's ``inputs``), through the siblings they name (``names``: a stage's name → its identity)."""
    reads: dict[str, set[str]] = {}
    edges: dict[str, set[str]] = {}
    for identity, stage in stages.items():
        others = {n: i for n, i in names.items() if i != identity and i in stages}
        heads = set(inputs[identity]) if inputs and identity in inputs else _stage_heads(stage)
        found = {head: _sibling_identity(head, stages=stages, others=others) for head in heads}
        reads[identity] = {head for head, sibling in found.items() if sibling is None}
        edges[identity] = {sibling for sibling in found.values() if sibling is not None}
    grew = True
    while grew:
        grew = False
        for identity, siblings in edges.items():
            through = reads[identity].union(*(reads[s] for s in siblings))
            grew = grew or through != reads[identity]
            reads[identity] = through
    return reads


def _stage_heads(stage: SlayerQuery) -> set[str]:
    """The names a stage reads: its population's operands, its extensions' datasets and its references' first
    segments, its aliases excepted."""
    population = stage.population
    aliases = population.aliases() if isinstance(population, JoinedRelation) else []
    heads = {h for h in _scoping_anchors(stage) if match_name(name=h, declared=aliases, quoted=False) is None}
    return heads | {*population_operands(population), *extension_dataset_names(stage)}


async def _as_stored(
    reads: Mapping[str, set[str]], *, storage: StorageBackend, data_source: str | None,
) -> dict[str, set[str]]:
    """``reads`` with each dataset spelled as it is stored; a name no one dataset answers to is kept."""
    if not reads:
        return {}
    stored = sorted({n for ds, n in await storage._list_all_dataset_identities() if data_source in (None, ds)})

    def spelled(name: str) -> str:
        try:
            return match_name(name=name, declared=stored, quoted=False) or name
        except AmbiguousReferenceError:
            return name

    return {sibling: {spelled(name) for name in datasets} for sibling, datasets in reads.items()}


def _sibling_identity(head: str, *, stages: Mapping[str, SlayerQuery], others: Mapping[str, str]) -> Optional[str]:
    """The identity of the sibling stage ``head`` names (by identity, else by name), if any."""
    if head in stages:
        return head
    name = match_name(name=head, declared=others, quoted=False)
    return None if name is None else others[name]


def _stored_anchors(names: set[str], *, siblings: set[str], reads: Mapping[str, set[str]]) -> set[str]:
    """``names`` as the stored datasets that scope the datasource: a sibling stage by the datasets it reads."""
    return (names - siblings) | {d for s in names & siblings for d in reads.get(s, ())}


async def infer_rows(
    *,
    query: SlayerQuery,
    storage: StorageBackend,
    data_source: str | None = None,
    sibling_stage_names: set[str] | None = None,
    sibling_stages: Mapping[str, SiblingStage] | None = None,
    sibling_datasets: Mapping[str, set[str]] | None = None,
    raw_rows: bool = False,
) -> InferredRows:
    """A root-less query's dimension anchor (undefined anchors carry their error) and datasource. ``sibling_stages``
    (by display name; default: each of ``sibling_stage_names`` as its own identity) stand in as datasets holding their
    output columns, one no reference anchors at never a candidate; each scopes the datasource by the stored datasets it
    reads (``sibling_datasets``, by display name)."""
    siblings = _siblings(sibling_stages, sibling_stage_names)
    stages = set(siblings)
    reads = await _as_stored(sibling_datasets or {}, storage=storage, data_source=data_source)

    def stored(names: set[str]) -> set[str]:
        return _stored_anchors(names, siblings=stages, reads=reads) - {TIME_SPINE_DATASET}

    query = await _anchor_spellings(query, storage=storage, data_source=data_source, siblings=siblings)
    syntactic = stored(_scoping_anchors(query))
    scopes, ds_by_dataset = await _classification_scopes(storage=storage, data_source=data_source, anchors=syntactic)
    # A saved-measure filter reference anchors nothing, so it never steers scoping.
    read = (_anchor_names(query, dataset_scopes=list(scopes.values())) | metric_anchor_names(query)
            | _filter_source_anchors(query, dataset_scopes=list(scopes.values())))
    # Measure filters alone scope a query with nothing else.
    anchors = stored(read) or stored(_filter_anchor_names(query))
    if anchors - syntactic:
        scopes, ds_by_dataset = await _classification_scopes(storage=storage, data_source=data_source,
                                                             anchors=anchors)
    if not anchors and data_source is None:
        datasources = await storage.list_datasources()
        if len(datasources) == 1:
            data_source = datasources[0]
            scopes, ds_by_dataset = await _classification_scopes(storage=storage, data_source=data_source,
                                                                 anchors=set())
    ds = _resolve_datasource(ds_by_dataset=ds_by_dataset, data_source=data_source, anchors=anchors)
    datasets_by_name = scopes[ds]
    zones = await _stage_zones(query, storage=storage, data_source=ds, siblings=siblings, stored=datasets_by_name)
    view = _extended_view(query, stored=datasets_by_name, siblings=siblings, data_source=ds, zones=zones)
    named = stages & (read | _filter_anchor_names(query))
    unread = frozenset(siblings[n].identity for n in stages - named) | _shadowed(named, stored=datasets_by_name)
    return InferredRows(
        anchor=dimension_anchor(query, datasets_by_name=view, raw_rows=raw_rows, stages=unread),
        data_source=ds, datasets_by_name=datasets_by_name, query=query,
    )


def _shadowed(siblings: set[str], *, stored: Mapping[str, SlayerDataset]) -> frozenset[str]:
    """The stored datasets the names of ``siblings`` a query writes shadow: a population answers to its name, which
    reads the stage, so they are never candidates."""
    found: set[str] = set()
    for name in siblings:
        try:
            hit = match_name(name=name, declared=list(stored), quoted=False)
        except AmbiguousReferenceError:
            continue  # the binder refuses it
        if hit is not None:
            found.add(hit)
    return frozenset(found)


async def _stage_zones(query: SlayerQuery, *, storage: StorageBackend, data_source: str,
                       siblings: Mapping[str, SiblingStage], stored: Mapping[str, SlayerDataset]) -> StageZones:
    """What the stages ``query`` reads convert timestamps by, as its plan reads them."""
    datasource = await storage.get_datasource(data_source) if data_source else None
    stages = {*siblings, *(s.identity for s in siblings.values()), *(n for s in siblings.values() for n in s.named),
              *(d.name for d in stored.values() if d.source_queries)}
    return StageZones(zone=query.time_zone, datasource_zone=datasource.time_zone if datasource is not None else None,
                      dialect=dialect_for_ds_type(datasource.type if datasource is not None else None),
                      stages=frozenset(stages))


def _extended_view(
    query: SlayerQuery, *, stored: dict[str, SlayerDataset], siblings: Mapping[str, SiblingStage], data_source: str,
    zones: StageZones,
) -> dict[str, SlayerDataset]:
    """``stored`` as the binder reads it for ``query``: each stage-backed dataset — a stored query-backed one, a sibling
    stage under its identity, spelled by its name — as its schema defines it, then the query's extensions."""
    if not (query.extensions or siblings or any(d.source_queries for d in stored.values())):
        return stored
    backed = with_query_backed(stored, zones=zones)
    try:
        query = respelled(query, tiers=[sorted(s.identity for s in siblings.values()), list(stored)])
    except AmbiguousReferenceError:
        pass  # the binder refuses it
    hosts = {s.identity: sibling_stand_in(s, name=n, query=query, datasets=backed, data_source=data_source,
                                          zones=zones)
             for n, s in siblings.items()}
    return stage_view(query, stored=backed, hosts=hosts)[0]


async def infer_population(
    *,
    query: SlayerQuery,
    storage: StorageBackend,
    data_source: str | None = None,
    sibling_stage_names: set[str] | None = None,
    sibling_stages: Mapping[str, SiblingStage] | None = None,
    sibling_datasets: Mapping[str, set[str]] | None = None,
) -> PopulationChoice:
    """A root-less query's dimension anchor, or raise :class:`PopulationInferenceError`."""
    rows = await infer_rows(query=query, storage=storage, data_source=data_source,
                            sibling_stage_names=sibling_stage_names, sibling_stages=sibling_stages,
                            sibling_datasets=sibling_datasets)
    datasets = rows.anchor.required()
    if not datasets:
        raise PopulationInferenceError(PopulationErrorReason.EMPTY_DETERMINATION)
    return PopulationChoice(datasets=tuple(datasets), linkages=rows.anchor.linkages, data_source=rows.data_source)
