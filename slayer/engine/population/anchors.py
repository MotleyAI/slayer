"""The one anchor resolver: a query reference's first segment names its anchor, which the reading dataset reaches by
its only to-one path, else its only route (``queries/references``). Pure over a datasets-by-name map."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Any, List, Optional, Tuple, TypeVar

from pydantic import BaseModel, ConfigDict, InstanceOf

from slayer.core.errors import (
    AmbiguousReferenceError,
    SlayerError,
    UnknownMetricError,
    UnknownReferenceError,
    UnqualifiedRowCountError,
    UnresolvableDimensionRelationshipError,
)
from slayer.core.keys import PathToken, display_token, KeyPath, anchor_token
from slayer.core.models import SlayerDataset
from slayer.core.names import match_name, spelled_name
from slayer.core.relationship_search import HopFilter, blocking_pairs, routes
from slayer.core.scope import peek_dataset_member
from slayer.core.relationship_walker import canonical_token, neighbors, product_token, spine_token, walk_terminal
from slayer.core.syntax import (
    DottedRef, Placeholder, Ref, dotted_quoting, map_partition_keys, map_refs, parse_template, rebased_ref, wildcard_ref,
    variable_names, walk_parsed, walk_references,
)
from slayer.sql.naming import dataset_agg_params, derived_key, name_of_parsed, name_of_text, with_partition_aliases
from slayer.core.time_spine import TIME_SPINE_DATASET, is_spine
from slayer.engine.population.dimension_routing import resolve_route

__all__ = [
    "Anchor",
    "AnchoredSpelling",
    "anchored_relative",
    "common_prefix",
    "derived_entry_key",
    "derived_entry_parts",
    "derived_template_parts",
    "anchored_spelling",
    "reference_spellings",
    "relative_to",
    "anchor_route",
    "closest_classes",
    "edge_first_refusal",
    "explicit_spellings",
    "find_anchor",
    "source_frame",
    "to_one_route",
    "unknown_dataset",
    "unknown_metric",
    "unqualified_count",
]

#: How many explicit spellings an ambiguity names.
_SPELLINGS_CAP = 4

T = TypeVar("T")


class Anchor(BaseModel):
    """A reference's anchor and the canonical hop tokens from the reading dataset to it (empty when it is the reader).
    An ``unrelated`` anchor is reached by its own name, the product hop."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    # Held as given: a stage's or a query-local frame's dataset is built without validation.
    dataset: InstanceOf[SlayerDataset]
    route: KeyPath = ()
    unrelated: bool = False


def find_anchor(
    name: str, *, quoted: bool, reader: Optional[SlayerDataset], datasets_by_name: Mapping[str, SlayerDataset],
) -> Optional[SlayerDataset]:
    """The dataset ``name`` anchors at: the reader by its spelling, a query stage by its spelling (which precedes a
    same-named dataset), a dataset by name, or the time spine; identifier-case rule throughout. An alias of a joined
    population precedes them all: it anchors at its rows, the joined relation's hop of its name (Principle 1)."""
    alias = _match(name, reader.joined_aliases, quoted=quoted) if reader is not None else None
    if alias is not None and reader is not None:
        edge = next(j for j in reader.relationships if j.name == alias)
        return datasets_by_name.get(edge.to)
    if reader is not None and _matches(name, [reader.spelling], quoted=quoted):
        return reader
    stages = {d.explicit_spelling: d for d in datasets_by_name.values() if d.explicit_spelling is not None}
    hit = _match(name, stages, quoted=quoted)
    if hit is not None:
        return stages[hit]
    plain = {n: d for n, d in datasets_by_name.items() if d.explicit_spelling is None}
    hit = _match(name, plain, quoted=quoted)
    if hit is not None:
        return plain[hit]
    if reader is not None and _matches(name, [reader.name], quoted=quoted):
        return reader
    return None


def _match(name: str, declared: Iterable[str], *, quoted: bool) -> Optional[str]:
    return match_name(name=name, declared=declared, quoted=quoted)


def _matches(name: str, declared: Sequence[str], *, quoted: bool) -> bool:
    return _match(name, declared, quoted=quoted) is not None


def anchor_route(
    *, reader: SlayerDataset, anchor: SlayerDataset, datasets_by_name: Mapping[str, SlayerDataset],
    rest: Sequence[PathToken] = (),
) -> Anchor:
    """How ``reader`` reaches ``anchor``: over declared relationships, its only to-one path, else its only route; with
    none, over inherited ones too, a single relationship joining it to ``anchor`` first; with no route it is unrelated.
    Two or more to-one paths, or none and several routes, raise the ambiguity naming each explicit spelling (``rest``
    is the reference after its anchor)."""
    if anchor.name == reader.name:
        return Anchor(dataset=anchor)
    universe = {**datasets_by_name, reader.name: reader}
    if is_spine(anchor) or anchor.name == TIME_SPINE_DATASET:
        return Anchor(dataset=anchor, route=(spine_token(dataset=reader, datasets_by_name=universe),))
    declared = _declared_graph(universe)
    reached = _reach(reader=declared[reader.name], anchor=anchor, universe=declared, rest=rest)
    if reached is not None:
        return reached
    direct = [e for e in neighbors(dataset=reader, datasets_by_name=universe) if e.to == anchor.name]
    if len(direct) == 1:
        return Anchor(dataset=anchor, route=(canonical_token(direct[0]),))
    reached = _reach(reader=reader, anchor=anchor, universe=universe, rest=rest)
    return reached or _unrelated(reader=reader, anchor=anchor, universe=universe)


def _unrelated(*, reader: SlayerDataset, anchor: SlayerDataset, universe: Mapping[str, SlayerDataset]) -> Anchor:
    """``anchor`` met as a product, by the hop token that names it alone from ``reader``."""
    return Anchor(dataset=anchor, route=(product_token(source=reader, target=anchor, datasets_by_name=dict(universe)),),
                  unrelated=True)


def _declared_graph(universe: Mapping[str, SlayerDataset]) -> dict[str, SlayerDataset]:
    """``universe`` keeping declared relationships and the inherited ones beside a declared one between the same two
    datasets."""
    pairs = {frozenset((name, j.to)) for name, d in universe.items() for j in d.relationships
             if j.inherited_from is None}
    out: dict[str, SlayerDataset] = {}
    for name, dataset in universe.items():
        kept = [j for j in dataset.relationships if j.inherited_from is None or frozenset((name, j.to)) in pairs]
        out[name] = dataset if len(kept) == len(dataset.relationships) else dataset.model_copy(
            update={"relationships": kept})
    return out


def _reach(
    *, reader: SlayerDataset, anchor: SlayerDataset, universe: Mapping[str, SlayerDataset], rest: Sequence[PathToken],
) -> Optional[Anchor]:
    """``reader``'s only to-one path to ``anchor`` over ``universe``, else its only route; ``None`` when unreachable."""
    route, status = resolve_route(root=reader, target_dataset=anchor.name, datasets_by_name=dict(universe))
    if status == "ok":
        assert route is not None
        return Anchor(dataset=anchor, route=tuple(route))
    if status == "unreachable":
        return None
    spellings = explicit_spellings(reader=reader, anchor=anchor, datasets_by_name=universe, rest=rest)
    remedy = (f"spell the path: {', '.join(repr(s) for s in spellings)}." if spellings else "; ".join(
        p.describe() for p in blocking_pairs(root=reader, target=anchor.name, datasets_by_name=dict(universe))) + ".")
    # A joined relation is named by its aliases, as its query writes them.
    aliases = reader.joined_aliases
    where = f"aliases {', '.join(repr(a) for a in aliases)}" if aliases else repr(reader.spelling)
    raise UnresolvableDimensionRelationshipError(
        reference=".".join((anchor.spelling, *map(display_token, rest))),
        root_dataset=", ".join(aliases) or reader.spelling,
        reason=f"{anchor.spelling!r} is reached by more than one path from {where}; {remedy}",
        suggested_path=spellings[0] if spellings else None,
        blocked=not spellings,
    )


def explicit_spellings(
    *, reader: SlayerDataset, anchor: SlayerDataset, datasets_by_name: Mapping[str, SlayerDataset],
    rest: Sequence[PathToken] = (),
) -> list[str]:
    """Each executable explicit spelling of a path ``reader → anchor``: its to-one paths when it has several, else
    its routes; best first. A joined relation's start at its alias."""
    universe = dict(datasets_by_name)
    found = routes(root=reader, target=anchor.name, datasets_by_name=universe, hop_filter=HopFilter.TO_ONE,
                   cap=_SPELLINGS_CAP)
    if len(found) < 2:
        found = routes(root=reader, target=anchor.name, datasets_by_name=universe, cap=_SPELLINGS_CAP)
    head = () if reader.joined_aliases else (spelled_name(reader.spelling),)
    return [".".join((*head, *map(display_token, (*r.tokens, *rest)))) for r in found]


def edge_first_refusal(
    parts: Sequence[str], *, datasets_by_name: Mapping[str, SlayerDataset],
) -> Optional[UnknownReferenceError]:
    """The refusal of a reference whose first segment is an edge name, suggesting ``<dataset>.<edge>.<rest>``."""
    token = parts[0]
    owners: list[str] = []
    for name in sorted(datasets_by_name):
        dataset = datasets_by_name[name]
        if any(e.name == token for e in neighbors(dataset=dataset, datasets_by_name=dict(datasets_by_name))):
            owners.append(dataset.spelling)
    if not owners:
        return None
    spellings = [".".join((spelled_name(o), *parts)) for o in owners]
    return UnknownReferenceError(
        name=".".join(parts), scope_kind="DatasetScope",
        scope_summary=f"{token!r} is a relationship name, not a dataset; a reference starts at a dataset",
        suggestion=f"Write {' or '.join(repr(s) for s in spellings)}.",
    )


def unknown_dataset(parts: Sequence[str]) -> UnknownReferenceError:
    """A first segment that names no dataset the caller sees."""
    return UnknownReferenceError(
        name=".".join(parts), scope_kind="DatasetScope",
        scope_summary=f"no dataset {parts[0]!r}", suggestion=None,
    )


def unknown_metric(name: str, *, datasets: Iterable[SlayerDataset]) -> UnknownMetricError:
    """A bare name that is no alias and no metric, suggesting each qualified field and metric of that name."""
    folded = name.casefold()
    hits: list[str] = []
    for dataset in sorted(datasets, key=lambda d: d.spelling):
        # A joined relation's field is offered as its query writes it, never by the relation's generated name.
        owned = [(f.name, (f.written[0] if f.written is not None and f.written[0] is not None else dataset.spelling,
                           f.written_name)) for f in dataset.fields]
        owned += [(m.name, (dataset.spelling, m.name)) for m in dataset.metrics if m.name]
        hits.extend(f"{spelled_name(q)}.{spelled_name(n)}" for name, (q, n) in owned if name.casefold() == folded)
    hits = list(dict.fromkeys(hits))
    return UnknownMetricError(
        name=name, scope_kind="query",
        scope_summary="a bare name is a metric: a name another entry of the query declares, else a model-scoped metric",
        suggestion=(f"Qualify it by its dataset: {', '.join(repr(h) for h in hits)}." if hits
                    else "Qualify a field or metric by its dataset, as '<dataset>.<name>'."),
    )


def unqualified_count(dataset: Optional[str] = None) -> UnqualifiedRowCountError:
    """``count(*)`` with no population, suggesting ``count(<dataset>.*)`` for ``dataset`` when known."""
    return UnqualifiedRowCountError(suggestion=(
        f"Write count({spelled_name(dataset)}.*), or name the query's population." if dataset else None
    ))


def _determines(dataset: SlayerDataset, anchor: SlayerDataset, *, universe: dict[str, SlayerDataset]) -> bool:
    """``dataset`` reaches ``anchor`` by exactly one path of provably to-one hops (Axiom 1)."""
    return dataset.name == anchor.name or len(routes(
        root=dataset, target=anchor.name, datasets_by_name=universe, hop_filter=HopFilter.TO_ONE, cap=2,
    )) == 1


def to_one_route(
    dataset: SlayerDataset, anchor: SlayerDataset, *, datasets_by_name: Mapping[str, SlayerDataset],
) -> KeyPath:
    """The canonical tokens of ``dataset``'s only to-one path to ``anchor`` (``()`` when they are one)."""
    if dataset.name == anchor.name:
        return ()
    found = routes(root=dataset, target=anchor.name, datasets_by_name=dict(datasets_by_name),
                   hop_filter=HopFilter.TO_ONE, cap=2)
    return tuple(found[0].tokens) if len(found) == 1 else ()


def source_frame(
    anchors: Sequence[SlayerDataset], *, datasets_by_name: Mapping[str, SlayerDataset],
    spell: Callable[[SlayerDataset], str],
) -> Optional[SlayerDataset]:
    """The dataset an aggregation source anchored at ``anchors`` is read from (semantics Axiom 2.6): their one
    anchor, else the closest dataset determining each over provably to-one hops. Several closest candidates, one-to-one
    twins included, raise the ambiguity naming each one's spelling of the source (``spell``), sorted by canonical name;
    ``None`` when none determines them all (input safety then refuses the source)."""
    distinct = list({a.name: a for a in anchors}.values())
    if len(distinct) == 1:
        return distinct[0]
    universe = {n: d for n, d in datasets_by_name.items() if not is_spine(d) and d.list_of is None}
    candidates = [d for d in universe.values() if all(_determines(d, a, universe=universe) for a in distinct)]
    if not candidates:
        return None
    classes = closest_classes(candidates, determines=lambda c, d: _determines(c, d, universe=universe))
    if len(classes) == 1 and len(classes[0]) == 1:
        return classes[0][0]
    spellings = [spell(d) for d in sorted((d for c in classes for d in c), key=lambda d: d.name.casefold())]
    raise UnresolvableDimensionRelationshipError(
        reference=spellings[0], root_dataset=", ".join(a.spelling for a in distinct),
        reason=f"its references are anchored at {', '.join(repr(a.spelling) for a in distinct)}, and more than one "
        f"closest dataset determines them all; read it from one: {', '.join(repr(s) for s in spellings)}.",
        suggested_path=spellings[0],
    )


def closest_classes(candidates: Sequence[T], *, determines: Callable[[T, T], bool]) -> list[list[T]]:
    """The closest of ``candidates`` — each determined back by every candidate it determines — grouped into one-to-one
    twin classes (mutual determination)."""
    memo: dict[tuple[int, int], bool] = {}

    def det(i: int, j: int) -> bool:
        if (i, j) not in memo:
            memo[(i, j)] = i == j or determines(candidates[i], candidates[j])
        return memo[(i, j)]

    indices = range(len(candidates))
    closest = [i for i in indices if all(det(j, i) for j in indices if det(i, j))]
    classes: list[list[int]] = []
    for i in closest:
        twin = next((c for c in classes if det(i, c[0]) and det(c[0], i)), None)
        if twin is None:
            classes.append([i])
        else:
            twin.append(i)
    return [[candidates[i] for i in c] for c in classes]


class AnchoredSpelling(BaseModel):
    """A reference's identity up to its leaf: its anchor and canonical route (``parts``), and its path as an
    aggregation read from its anchor holds it (``reach``)."""

    model_config = ConfigDict(frozen=True)

    parts: KeyPath
    reach: KeyPath
    #: The leaf as its dataset declares it (``None``: not a declared field or metric).
    leaf: Optional[str] = None


def anchored_spelling(
    parts: Sequence[str], *, quoted: Sequence[bool], reader: SlayerDataset,
    datasets_by_name: Mapping[str, SlayerDataset],
) -> Optional[AnchoredSpelling]:
    """The identity of the reference ``parts`` (leaf excluded) read from ``reader``, never through its route to the
    anchor; ``None`` when it does not resolve."""
    try:
        anchor = find_anchor(parts[0], quoted=bool(quoted) and quoted[0], reader=reader,
                             datasets_by_name=datasets_by_name)
        if anchor is None:
            return None
        route: KeyPath = ()
        if is_spine(anchor):
            route = anchor_route(reader=reader, anchor=anchor, datasets_by_name=datasets_by_name, rest=parts[1:]).route
        elif anchor.name != reader.name:
            route = (anchor_token(anchor.name),)
        walked = walk_terminal(root=anchor, path=list(parts[1:-1]),
                               datasets_by_name={**datasets_by_name, reader.name: reader},
                               quoted=list(quoted[1:-1]), judge_revisits=False)
    except SlayerError:
        return None
    if walked is None:
        return None
    return AnchoredSpelling(parts=(anchor.spelling, *walked[1]), reach=(*route, *walked[1]),
                            leaf=_declared_leaf(walked[0], name=parts[-1], quoted=bool(quoted) and quoted[-1]))


def _declared_leaf(dataset: SlayerDataset, *, name: str, quoted: bool) -> Optional[str]:
    """``name`` as ``dataset`` declares the field or saved metric it reaches (a stage column's respelling included)."""
    member = peek_dataset_member(dataset=dataset, name=name, quoted=quoted)
    return None if member is None else member.name


def reference_spellings(
    parsed: Any, *, reader: SlayerDataset, datasets_by_name: Mapping[str, SlayerDataset],
) -> Optional[List[Tuple[DottedRef, AnchoredSpelling]]]:
    """Each dotted reference of ``parsed`` with its anchored identity (bare names skipped); ``None`` when one does not
    resolve."""
    out: List[Tuple[DottedRef, AnchoredSpelling]] = []
    for node, _agg in walk_references(parsed):
        if isinstance(node, Ref):
            continue
        if not isinstance(node, DottedRef):
            return None
        spelling = anchored_spelling(node.parts, quoted=dotted_quoting(node), reader=reader,
                                     datasets_by_name=datasets_by_name)
        if spelling is None:
            return None
        out.append((node, spelling))
    return out


def common_prefix(spellings: Sequence[Tuple[DottedRef, AnchoredSpelling]]) -> KeyPath:
    """The longest anchored prefix every spelling shares."""
    prefix: KeyPath = spellings[0][1].parts if spellings else ()
    for _node, spelling in spellings[1:]:
        n = 0
        while n < min(len(prefix), len(spelling.parts)) and prefix[n] == spelling.parts[n]:
            n += 1
        prefix = prefix[:n]
    return prefix


def relative_to(parsed: Any, *, spellings: Sequence[Tuple[DottedRef, AnchoredSpelling]],
                prefix: KeyPath) -> Any:
    """``parsed`` with each reference spelled from ``prefix`` (its canonical route after it, then its leaf)."""
    by_id = {id(node): spelling for node, spelling in spellings}

    def rebased(ref: Ref | DottedRef) -> Any:
        spelling = by_id.get(id(ref))
        if spelling is None or not isinstance(ref, DottedRef):
            return ref
        return rebased_ref(ref, (*map(display_token, spelling.parts[len(prefix):]), spelling.leaf or ref.parts[-1]))

    return map_refs(parsed, rebased)


def anchored_relative(
    parsed: Any, *, reader: SlayerDataset, datasets_by_name: Mapping[str, SlayerDataset],
) -> Optional[Tuple[Tuple[str, ...], Any]]:
    """``parsed``'s common anchored prefix and ``parsed`` spelled from it; ``None`` when a reference does not
    resolve."""
    found = reference_spellings(parsed, reader=reader, datasets_by_name=datasets_by_name)
    if found is None:
        return None
    prefix = common_prefix(found)
    return tuple(map(display_token, prefix)), relative_to(parsed, spellings=found, prefix=prefix)


def _written_relative(parsed: Any) -> Tuple[Tuple[str, ...], Any]:
    """``parsed``'s written common head and ``parsed`` spelled from it, bare names skipped."""
    refs = [n for n, _agg in walk_references(parsed) if isinstance(n, DottedRef)]
    head: Tuple[str, ...] = refs[0].parts[:-1] if refs else ()
    for ref in refs[1:]:
        n = 0
        while n < min(len(head), len(ref.parts) - 1) and head[n] == ref.parts[n]:
            n += 1
        head = head[:n]

    def rebased(ref: Ref | DottedRef) -> Any:
        return rebased_ref(ref, ref.parts[len(head):]) if isinstance(ref, DottedRef) else ref

    return head, map_refs(parsed, rebased) if head else parsed


def dataset_partition_stars(
    parsed: Any, *, reader: Optional[SlayerDataset], datasets_by_name: Mapping[str, SlayerDataset],
) -> Any:
    """``parsed`` with each ``partition_by=`` key that names a dataset, or a path reaching one, and no member of its
    reader spelled as that dataset's star form, as it binds (queries/partitioned-aggregates)."""
    if not datasets_by_name:
        return parsed
    return map_partition_keys(parsed, spell=lambda key: _dataset_key_star(key, reader=reader,
                                                                         datasets_by_name=datasets_by_name))


def _dataset_key_star(key: Any, *, reader: Optional[SlayerDataset], datasets_by_name: Mapping[str, SlayerDataset]) -> Any:
    if isinstance(key, tuple):
        return tuple(_dataset_key_star(k, reader=reader, datasets_by_name=datasets_by_name) for k in key)
    if isinstance(key, Ref):
        member = None if reader is None else peek_dataset_member(dataset=reader, name=key.name, quoted=key.quoted)
        named = member is None and _named_dataset(key.name, quoted=key.quoted, datasets_by_name=datasets_by_name)
        return DottedRef(parts=(key.name, "*"), quoted_parts=(key.quoted, False), quoted=key.quoted) if named else key
    if isinstance(key, DottedRef) and not wildcard_ref(key) and _reaches_dataset(key, datasets_by_name=datasets_by_name):
        quoted = dotted_quoting(key)
        return DottedRef(parts=(*key.parts, "*"), quoted_parts=(*quoted, False), quoted=any(quoted))
    return key


def _named_dataset(name: str, *, quoted: bool, datasets_by_name: Mapping[str, SlayerDataset]) -> Optional[SlayerDataset]:
    try:
        found = match_name(name=name, declared=list(datasets_by_name), quoted=quoted)
    except AmbiguousReferenceError:
        return None
    return datasets_by_name.get(found) if found is not None else None


def _reaches_dataset(key: DottedRef, *, datasets_by_name: Mapping[str, SlayerDataset]) -> bool:
    """Whether the path ``key`` is a dataset followed by relationship hops (no field at its end)."""
    quoted = dotted_quoting(key)
    head = _named_dataset(key.parts[0], quoted=quoted[0], datasets_by_name=datasets_by_name)
    if head is None:
        return False
    try:
        return walk_terminal(root=head, path=list(key.parts[1:]), datasets_by_name=dict(datasets_by_name),
                             quoted=quoted[1:], judge_revisits=False) is not None
    except SlayerError:
        return False


def derived_entry_parts(
    parsed: Any, *, reader: Optional[SlayerDataset], datasets_by_name: Mapping[str, SlayerDataset],
    aliases: Optional[Mapping[str, Any]] = None,
) -> Tuple[Tuple[str, ...], str]:
    """An unnamed entry's key prefix and composed (unfolded) name: the one namer over ``parsed`` read from its
    references' common anchored prefix (``partition_by=`` aliases spelled by what they name); with no ``reader`` or an
    unresolved reference, from their written common head."""
    aliased = dataset_partition_stars(with_partition_aliases(parsed, aliases or {}), reader=reader,
                                      datasets_by_name=datasets_by_name)
    anchored = None if reader is None else anchored_relative(aliased, reader=reader, datasets_by_name=datasets_by_name)
    prefix, relative = anchored if anchored is not None else _written_relative(aliased)
    owners = [*([reader] if reader is not None else []), *datasets_by_name.values()]
    return prefix, name_of_parsed(relative, agg_params=dataset_agg_params(owners, prefix=prefix))


def derived_entry_key(
    parsed: Any, *, reader: Optional[SlayerDataset], datasets_by_name: Mapping[str, SlayerDataset],
    aliases: Optional[Mapping[str, Any]] = None,
) -> str:
    """An unnamed entry's result key (``derived_entry_parts``, its name folded)."""
    prefix, name = derived_entry_parts(parsed, reader=reader, datasets_by_name=datasets_by_name, aliases=aliases)
    return derived_key(prefix=prefix, name=name)


def derived_template_parts(
    text: str, *, reader: Optional[SlayerDataset], datasets_by_name: Mapping[str, SlayerDataset],
    aliases: Optional[Mapping[str, Any]] = None,
) -> Tuple[Tuple[str, ...], str]:
    """``derived_entry_parts`` of the formula ``text`` as written; a template whose variables do not all survive
    parsing (inside an interval's quantity) is named from its text."""
    parsed = parse_template(text)
    kept = {n.name for n in walk_parsed(parsed) if isinstance(n, Placeholder)}
    if set(variable_names(text)) <= kept:
        return derived_entry_parts(parsed, reader=reader, datasets_by_name=datasets_by_name, aliases=aliases)
    prefix, _relative = _written_relative(parsed)
    head = ".".join(prefix) + "." if prefix else ""
    return prefix, name_of_text(text.replace(head, "") if head else text)
