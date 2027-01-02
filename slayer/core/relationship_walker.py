"""The shared bidirectional relationship walker.

Every declared relationship is a symmetric edge between its two datasets. Traversing it
against the declared direction *orients* it — join pairs swap and the
cardinality label inverts — so which side stores the declaration is storage
trivia. This module is the one traversal substrate: binding, reroot, safety,
spine building, route enumeration, and BFS closures all read edges through it.

Two faces:

* total enumeration (:func:`edges_between`, :func:`neighbors`) — never errors;
  used by route counting, closures, and rendering;
* strict resolution (:func:`resolve_hop`, :func:`walk`) — a path token matches
  an incident edge's name, else the opposite-endpoint dataset name (a hop into a stage over an edge it inherits:
  the stage first, the edge's name last); ``None`` only on
  an unknown/unloaded hop so callers keep their own errors, raises
  :class:`AmbiguousRelationshipPathError` when two or more edges span the hop; a judged walk (a definition's frame)
  raises :class:`CircularRelationshipPathError` when a hop revisits a dataset already on the path, a walk as written
  (a query path) follows it as a separate occurrence; :func:`follow` walks an already-resolved composed key path,
  where a revisit is a separate occurrence (revisits are frame-local).
"""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from functools import cached_property
from typing import Any, Callable, Dict, Generator, Iterable, Literal, Mapping, Optional, Self, Sequence, TypeVar

from pydantic import BaseModel, ConfigDict, InstanceOf

from slayer.core.minting import mint
from slayer.core.enums import DataType, RelationshipCardinality, JoinType, invert_cardinality
from slayer.core.errors import AmbiguousHopError, AmbiguousRelationshipPathError, CircularRelationshipPathError, SelfRelationshipTraversalError
from slayer.core.keys import (
    SPINE_TOKEN, FieldElementFn, FieldKey, FieldSqlKey, FieldTypeFn, Hop, PathToken, ValueKey, anchor_token,
    display_token, source_anchor_path, token_anchor,
)
from slayer.core.errors import MissingInstantError, index_beyond_instant
from slayer.core.field_expression import Expression
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset, is_key_set_unique, relationship_key_error
from slayer.core.relationship_condition import IntervalHop, condition_reading, in_condition_binding, interval_hop
from slayer.core.names import match_name
from slayer.core.ossie_steps import ossie_step_directions
from slayer.core.statement_memo import memoised, statement_memo
from slayer.core.time_spine import (
    PRODUCT_JOIN_TYPE, TIME_SPINE_DATASET, axis_field, axis_relationship, is_spine, spine_relationships,
)

__all__ = [
    "declared_token",
    "OrientedRelationship",
    "OrientedLike",
    "addressable_token",
    "addresses_alone",
    "aggregation_owner",
    "canonical_path",
    "canonical_token",
    "edges_between",
    "follow",
    "graph_memoised",
    "incident_dataset_names",
    "relationship_graph_memo",
    "is_anchor_edge",
    "is_product_edge",
    "is_lateral_edge",
    "is_unrelated_edge",
    "product_token",
    "list_child",
    "list_child_name",
    "list_universe",
    "with_list_children",
    "dataset_field_element",
    "edge_interval",
    "instant_sources",
    "is_conditioned",
    "reversed_edge",
    "relationship_key_fields",
    "matching_edges",
    "neighbors",
    "orient_relationship",
    "observe_enumerated",
    "observe_traversals",
    "provably_to_one",
    "resolve_hop",
    "resolved_terminal",
    "returns_over",
    "reaches_spine",
    "SPINE_TOKEN",
    "spine_token",
    "reverse_token",
    "terminal_dataset",
    "trusted_to_one",
    "cancelling_revisit",
    "WalkMiss",
    "walk",
    "walk_cancelling",
    "walk_miss",
    "walk_terminal",
]


T = TypeVar("T")

#: A product hop's kind: the population to its spine, the spine to a dataset with no axis route,
#: the population to a dataset no relationship path reaches (minted only by strict resolution), or an
#: anchor hop to an aggregation's frame (never joined).
ProductKind = Literal["spine", "detached", "unrelated", "anchor", "singleton"]


class OrientedRelationship(BaseModel):
    """A declared relationship viewed from a chosen traversal source.

    ``source_dataset``/``to`` are the traversal direction; ``column_pairs``
    and ``cardinality`` are oriented to match it. ``declaring_dataset`` is the dataset
    that stores the underlying :class:`DatasetRelationship` (storage trivia, kept for
    diagnostics). Frozen so a resolved hop cannot be mutated in place.
    """

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    source_dataset: str
    to: str
    column_pairs: list[tuple[str, str]]
    join_type: JoinType
    cardinality: RelationshipCardinality | None
    name: str | None
    declaring_dataset: str
    # A query stage's user spelling of an endpoint (``None`` for an ordinary dataset).
    source_spelling: str | None = None
    target_spelling: str | None = None
    # A keyless hop pairing every source row with every target row; ``None`` for a declared relationship.
    product: ProductKind | None = None
    # A list field's hop between its dataset and its element child (the list field's name); ``None`` otherwise.
    lateral: str | None = None
    # A query object's local aliases of the edge.
    aliases: tuple[str, ...] = ()
    # The relationship is marked trusted (its declared cardinality may be assumed).
    trusted: bool = False
    # A generated hop's spelling (an anchor, product or shadowed spine hop); ``None`` otherwise.
    spelling: Hop | None = None
    # A query stage's edge inherited from its population, under the name its population's own edge has.
    inherited: bool = False
    # The source name an inherited edge gave up to another edge of its stage.
    lost_name: str | None = None
    # The relationship's condition, read in its declared orientation; ``forward`` when traversed that way.
    condition: Expression | None = None
    forward: bool = True
    # The condition and an interval hop's instant as the datasource's SQL once resolved, or why it cannot run there.
    native_condition: str | None = None
    native_instant: tuple[str, ...] | None = None
    condition_error: InstanceOf[Exception] | None = None

    @cached_property
    def spelling_tiers(self) -> tuple[tuple[str, ...], ...]:
        """``_spellings`` of this edge."""
        return _spellings(self)

    def model_copy(self, *, update: Mapping[str, Any] | None = None, deep: bool = False) -> Self:
        copied = super().model_copy(update=update, deep=deep)
        vars(copied).pop("spelling_tiers", None)  # derived from the fields an update may change
        return copied


_traversals: ContextVar[Optional[Dict[str, bool]]] = ContextVar(
    "slayer_join_traversals", default=None,
)


@contextmanager
def observe_traversals() -> Generator[Dict[str, bool], None, None]:
    """Record every dataset a traversal in the block yields: name → strictly resolved
    (a hop walked) rather than only enumerated. Output-only; never feeds resolution."""
    sink: Dict[str, bool] = {}
    token = _traversals.set(sink)
    try:
        yield sink
    finally:
        _traversals.reset(token)


@contextmanager
def unobserved() -> Generator[None, None, None]:
    """Traversals in the block go unrecorded: a validation walk, not a read the planner must serve."""
    token = _traversals.set(None)
    try:
        yield
    finally:
        _traversals.reset(token)


def _observe(targets: Iterable[str], *, strict: bool) -> None:
    sink = _traversals.get()
    if sink is None:
        return
    for name in targets:
        sink[name] = sink.get(name, False) or strict


def observe_read(name: str) -> None:
    """Record ``name`` as read by a reference anchored at it (no hop walked to reach it)."""
    _observe([name], strict=True)


def observe_enumerated(names: Iterable[str]) -> None:
    """Record ``names`` as enumerated (a memoised enumeration replaying its record)."""
    _observe(names, strict=False)


#: The statement memo (``slayer.core.statement_memo``): join-graph structure and other derived facts.
relationship_graph_memo = statement_memo


def graph_memoised(
    kind: str, *, dataset: SlayerDataset | None, datasets_by_name: Mapping[str, SlayerDataset], build: Callable[[], T],
) -> T:
    """``build()``, memoised inside a ``relationship_graph_memo`` block by ``kind``, ``dataset`` and the ordered universe."""
    key = ("graph", kind, id(dataset), tuple((n, id(m)) for n, m in datasets_by_name.items()))
    return memoised(key, holds=(dataset, *datasets_by_name.values()), build=build)


def canonical_token(edge: OrientedRelationship) -> PathToken:
    """A hop's canonical spelling: its generated hop, else the edge name, else the target's spelling; a hop into
    a stage over an edge it inherits, the stage's spelling (its name is its population's edge's too)."""
    if edge.inherited and edge.declaring_dataset == edge.to:
        return edge.target_spelling or edge.to
    return edge.spelling or edge.name or edge.target_spelling or edge.to


def declared_token(edge: OrientedRelationship) -> str:
    """The canonical token of an edge over a declared relationship: always a name."""
    token = canonical_token(edge)
    assert isinstance(token, str), token
    return token


def reverse_token(edge: OrientedRelationship) -> PathToken:
    """The spelling of ``edge`` walked backwards: the edge name, else the source's spelling; for an edge a stage
    inherits, the generated hop into the stage's rows."""
    if edge.product == "anchor":
        return anchor_token(edge.source_dataset)
    if edge.inherited and edge.declaring_dataset == edge.source_dataset:
        return Hop(kind="rows", target=edge.source_dataset, shown=edge.source_spelling)
    return edge.name or edge.source_spelling or edge.source_dataset


def _spellings(edge: OrientedRelationship) -> tuple[tuple[str, ...], ...]:
    """An edge's names by precedence: edge name, a query stage's spelling (it shadows a same-named dataset), dataset name
    (never a stage's minted identity), its query-local aliases; a hop into a stage over an edge the stage inherits is
    spelled last, by the stage's spelling or that edge's name (its population's edge's too)."""
    dataset = edge.to if edge.target_spelling is None else None
    stage = () if edge.target_spelling is None else (edge.target_spelling,)
    own = edge.inherited and edge.declaring_dataset == edge.to
    name = tuple(n for n in (edge.name,) if n is not None and edge.spelling is None)
    return (
        () if own else name,
        () if own else stage,
        tuple(n for n in (dataset,) if n is not None), tuple(edge.aliases),
        (*stage, *name) if own else (),
    )


def matching_edges(edges: list[OrientedRelationship], token: PathToken, *, quoted: bool = False,
                   ) -> list[OrientedRelationship]:
    """The edges ``token`` names: a generated hop by its own spelling (a ``rows`` hop: the edges its stage inherits);
    a name by precedence (``_spellings``), an exact spelling at any precedence, else one ``match_name`` reaches."""
    if isinstance(token, Hop):
        if token.kind == "rows":
            return [e for e in edges if e.inherited and e.declaring_dataset == e.to == token.target]
        return [e for e in edges if e.spelling == token]
    tiers = [e.spelling_tiers for e in edges]
    for exact in (True, False):
        for tier in range(5):
            names = [n for t in tiers for n in t[tier]]
            found = match_name(name=token, declared=names, quoted=quoted, exact=exact)
            if found is not None:
                return [e for e, t in zip(edges, tiers) if found in t[tier]]
    return []


def canonical_path(chain: Sequence[OrientedRelationship]) -> tuple[PathToken, ...]:
    """The canonical spelling of a resolved chain."""
    return tuple(canonical_token(e) for e in chain)


def _orient(
    *, relationship: DatasetRelationship, declaring: str, from_dataset: str,
    spellings: Dict[str, Optional[str]],
) -> OrientedRelationship:
    """Orient ``relationship`` (declared on ``declaring``) so its source is ``from_dataset``."""
    if from_dataset == declaring:
        to_dataset = relationship.to
        pairs = list(relationship.column_pairs)
        cardinality = relationship.cardinality
    else:
        to_dataset = declaring
        pairs = [(p[1], p[0]) for p in relationship.column_pairs]
        cardinality = invert_cardinality(relationship.cardinality)
    return OrientedRelationship(
        source_dataset=from_dataset,
        to=to_dataset,
        column_pairs=pairs,
        join_type=relationship.join_type,
        cardinality=cardinality,
        name=relationship.name,
        declaring_dataset=declaring,
        source_spelling=spellings.get(from_dataset),
        target_spelling=spellings.get(to_dataset),
        aliases=relationship.aliases,
        trusted=relationship.trusted,
        inherited=relationship.inherited_from is not None,
        lost_name=relationship.lost_name,
        condition=relationship.condition,
        forward=from_dataset == declaring,
        native_condition=relationship.native_condition,
        native_instant=relationship.native_instant,
        condition_error=relationship.condition_error,
    )


def orient_relationship(*, relationship: DatasetRelationship, declaring: SlayerDataset, other: SlayerDataset | None, from_dataset: str) -> OrientedRelationship:
    """``relationship`` (declared on ``declaring``, reaching ``other``) oriented so its source is ``from_dataset``."""
    spellings = {declaring.name: declaring.explicit_spelling}
    if other is not None:
        spellings[other.name] = other.explicit_spelling
    return _orient(relationship=relationship, declaring=declaring.name, from_dataset=from_dataset, spellings=spellings)


def _product_edge(dataset: SlayerDataset) -> OrientedRelationship:
    """A population factor's hop to the spine: the product, each factor row fanning to every instant."""
    return OrientedRelationship(
        source_dataset=dataset.name, to=TIME_SPINE_DATASET, column_pairs=[],
        join_type=PRODUCT_JOIN_TYPE, cardinality=RelationshipCardinality.ONE_TO_MANY,
        name=TIME_SPINE_DATASET, declaring_dataset=dataset.name,
        source_spelling=dataset.explicit_spelling, product="spine",
    )


#: An oriented hop, or a declared relationship read in its declared orientation — both
#: expose ``cardinality`` and target-side ``column_pairs``, all the proof reads.
OrientedLike = OrientedRelationship | DatasetRelationship


def _to_one(*, cardinality: RelationshipCardinality | None, target_keys: list[str], target: SlayerDataset) -> bool:
    return cardinality in (RelationshipCardinality.MANY_TO_ONE, RelationshipCardinality.ONE_TO_ONE) or is_key_set_unique(
        key_fields=target_keys, unique_key_sets=target.key_sets,
    )


def edge_interval(*, edge: OrientedLike, target_dataset: SlayerDataset) -> IntervalHop | None:
    """The interval hop ``edge`` makes onto ``target_dataset``: traversed in its declared direction, its condition
    testing one instant of the source row against a range key its pairs cover (semantics 3.5)."""
    if edge.condition is None:
        return None
    if isinstance(edge, DatasetRelationship):
        declaring, qualifier = None, edge.name or edge.to
    elif not edge.forward:
        return None
    else:
        declaring, qualifier = edge.declaring_dataset, edge.name or edge.to
    return interval_hop(condition=edge.condition, declaring=declaring, qualifier=qualifier,
                        target_keys=[p[1] for p in edge.column_pairs], target=target_dataset)


def reversed_edge(edge: OrientedRelationship) -> OrientedRelationship:
    """``edge`` traversed the other way."""
    return edge.model_copy(update={
        "source_dataset": edge.to, "to": edge.source_dataset, "column_pairs": [(b, a) for a, b in edge.column_pairs],
        "cardinality": invert_cardinality(edge.cardinality), "source_spelling": edge.target_spelling,
        "target_spelling": edge.source_spelling, "forward": not edge.forward,
    })


def is_conditioned(edge: OrientedLike) -> bool:
    return edge.condition is not None


def provably_to_one(*, edge: OrientedLike, target_dataset: SlayerDataset) -> bool:
    """Is ``edge`` provably many-to-one onto ``target_dataset`` in its orientation?
    True iff the oriented cardinality is m:1/1:1, the traversal-target fields
    fully cover a unique key-set of ``target_dataset``, or it is an interval hop."""
    return _to_one(cardinality=edge.cardinality, target_keys=[p[1] for p in edge.column_pairs],
                   target=target_dataset) or edge_interval(edge=edge, target_dataset=target_dataset) is not None


def trusted_to_one(*, edge: OrientedLike, target_dataset: SlayerDataset) -> bool:
    """Is ``edge`` a provably to-one hop that may be lowered assuming its arity: its relationship trusted, its target
    keys covering an enforced key, or a target key unique by construction (spine instant, stage grain, a trusted derived
    key, row number, a list child's own parent row)?"""
    if not provably_to_one(edge=edge, target_dataset=target_dataset):
        return False
    if edge.trusted or is_spine(target_dataset):
        return True
    interval = edge_interval(edge=edge, target_dataset=target_dataset)
    if interval is not None and interval.as_of_key:
        return True
    if isinstance(edge, OrientedRelationship) and edge.lateral is not None:
        return True
    keys = [p[1] for p in edge.column_pairs]
    return is_key_set_unique(key_fields=keys, unique_key_sets=target_dataset.trusted_keys)


def ossie_step(*, edge: OrientedRelationship, datasets_by_name: dict[str, SlayerDataset]) -> bool:
    """Is ``edge`` an Ossie step: across a declared relationship in a direction its cardinality keeps to-one, between
    two distinct datasets (``slayer.core.ossie_steps``)?"""
    source, target = datasets_by_name.get(edge.source_dataset), datasets_by_name.get(edge.to)
    if (edge.product is not None or edge.lateral is not None or source is None or target is None
            or source.name == target.name or is_spine(source) or is_spine(target) or is_conditioned(edge)):
        return False
    forward = edge.declaring_dataset == edge.source_dataset
    declaring, other = (source, target) if forward else (target, source)
    pairs = edge.column_pairs if forward else [(b, a) for a, b in edge.column_pairs]
    cardinality = edge.cardinality if forward else invert_cardinality(edge.cardinality)
    datasets = {declaring.name: declaring, other.name: other}
    directions = ossie_step_directions(
        declaring=declaring.name, to=other.name, cardinality=cardinality, declaring_keys=[p[0] for p in pairs],
        to_keys=[p[1] for p in pairs],
        keyed=lambda name, keys: is_key_set_unique(key_fields=list(keys), unique_key_sets=datasets[name].key_sets),
    )
    return (source.name, target.name) in directions


def _detached_names(datasets_by_name: dict[str, SlayerDataset]) -> frozenset[str]:
    """Datasets with no provably to-one chain to an axis: the spine meets them only as a product."""
    return graph_memoised("detached", dataset=None, datasets_by_name=datasets_by_name,
                          build=lambda: _find_detached(datasets_by_name))


def _find_detached(datasets_by_name: dict[str, SlayerDataset]) -> frozenset[str]:
    datasets ={n: m for n, m in datasets_by_name.items() if not is_spine(m)}
    reached = {n for n, m in datasets.items() if axis_field(m) is not None}
    to_one_into: dict[str, set[str]] = {}
    for m in datasets.values():
        for j in m.relationships:
            t = datasets.get(j.to)
            if t is None:
                continue
            if provably_to_one(edge=j, target_dataset=t):
                to_one_into.setdefault(t.name, set()).add(m.name)
            if _to_one(cardinality=invert_cardinality(j.cardinality), target_keys=[p[0] for p in j.column_pairs],
                       target=m):
                to_one_into.setdefault(m.name, set()).add(t.name)
    frontier = list(reached)
    while frontier:
        fresh = to_one_into.get(frontier.pop(), set()) - reached
        reached |= fresh
        frontier.extend(fresh)
    return frozenset(datasets.keys() - reached)


def _detached_edge(*, source: SlayerDataset, target: SlayerDataset) -> OrientedRelationship:
    """The spine and a dataset without any route to it, meeting only as a product."""
    return OrientedRelationship(
        source_dataset=source.name, to=target.name, column_pairs=[],
        join_type=PRODUCT_JOIN_TYPE, cardinality=RelationshipCardinality.MANY_TO_MANY,
        name=None, declaring_dataset=TIME_SPINE_DATASET,
        source_spelling=source.explicit_spelling, target_spelling=target.explicit_spelling,
        product="detached",
    )


def product_token(*, source: SlayerDataset, target: SlayerDataset, datasets_by_name: dict[str, SlayerDataset],
                  ) -> PathToken:
    """The token of the product hop ``source → target``: the target's spelling, else, when one of ``source``'s
    relationships is spelled the same, a product hop naming the target alone."""
    incident = neighbors(dataset=source, datasets_by_name=datasets_by_name)
    return Hop(kind="product", target=target.name) if matching_edges(incident, target.spelling) else target.spelling


def _unrelated_edge(*, source: SlayerDataset, target: SlayerDataset, token: Hop | None = None) -> OrientedRelationship:
    """The population and a dataset no relationship path reaches, meeting only as a product (``token`` when it is not
    the target's spelling); a singleton target is read to-one, NULL when it has no row (semantics Axiom 3.1)."""
    if target.singleton:
        return OrientedRelationship(
            source_dataset=source.name, to=target.name, column_pairs=[], join_type=JoinType.LEFT,
            cardinality=RelationshipCardinality.MANY_TO_ONE, name=None, spelling=token, declaring_dataset=source.name,
            source_spelling=source.explicit_spelling, target_spelling=target.explicit_spelling, product="singleton",
            trusted=True,
        )
    return OrientedRelationship(
        source_dataset=source.name, to=target.name, column_pairs=[],
        join_type=PRODUCT_JOIN_TYPE, cardinality=RelationshipCardinality.MANY_TO_MANY,
        name=None, spelling=token, declaring_dataset=source.name,
        source_spelling=source.explicit_spelling, target_spelling=target.explicit_spelling,
        product="unrelated",
    )


#: The element field of a list child.
LIST_ELEMENT_FIELD = "value"


def list_child_name(*, parent: str, field: str, datasets_by_name: Mapping[str, SlayerDataset]) -> str:
    """The identity of ``parent``'s ``field`` child among ``datasets_by_name``: the child it holds, else one minted
    against its names (the length prefix keeps ``__`` in names unambiguous)."""
    held = memoised(_universe_key(kind="list_children_held", datasets_by_name=datasets_by_name),
                    holds=tuple(datasets_by_name.values()), build=lambda: _held_children(datasets_by_name))
    return _child_name(parent=parent, field=field, held=held, taken=datasets_by_name)


def _child_name(*, parent: str, field: str, held: Mapping[tuple[str, str], str],
                taken: Mapping[str, SlayerDataset]) -> str:
    return held.get((parent, field)) or mint(f"list__{len(parent)}_{parent}__{field}", taken=taken)


def _held_children(datasets_by_name: Mapping[str, SlayerDataset]) -> dict[tuple[str, str], str]:
    """Each ``(parent, list field)`` a dataset of ``datasets_by_name`` is the element child of: its first such."""
    out: dict[tuple[str, str], str] = {}
    for n, d in datasets_by_name.items():
        if (of := d.list_of) is not None:
            out.setdefault(of, n)
    return out


def _universe_key(*, kind: str, datasets_by_name: Mapping[str, SlayerDataset]) -> tuple[Any, ...]:
    return (kind, tuple((n, id(m)) for n, m in datasets_by_name.items()))


def list_child(*, parent: SlayerDataset, field: DatasetField, datasets_by_name: Mapping[str, SlayerDataset],
               ) -> SlayerDataset:
    """The element child of ``parent``'s list ``field`` among ``datasets_by_name``: one row per non-NULL element, its
    value ``value``. Cached on ``parent`` under everything the child is built from and its identity, so a copied or
    edited parent never reuses a stale one."""
    name = list_child_name(parent=parent.name, field=field.name, datasets_by_name=datasets_by_name)
    return _list_child(parent=parent, field=field, name=name, datasets_by_name=datasets_by_name)


def _list_child(*, parent: SlayerDataset, field: DatasetField, name: str,
                datasets_by_name: Mapping[str, SlayerDataset]) -> SlayerDataset:
    held = datasets_by_name.get(name)
    if held is not None and held.list_of == (parent.name, field.name):
        return held
    key = (parent.name, parent.data_source, field.name, field.element_type, name)
    cached = parent._list_children.get(key)
    if cached is not None:
        return cached
    # Built valid, then renamed. Never a relation of its own.
    child = SlayerDataset(
        name="list_child", source="list_child", data_source=parent.data_source or "list_child",
        fields=[DatasetField(name=LIST_ELEMENT_FIELD, datatype=field.element_type or DataType.OPAQUE)],
    ).model_copy(update={"name": name, "source": name, "data_source": parent.data_source})
    child._list_of = (parent.name, field.name)
    return parent._list_children.setdefault(key, child)


def with_list_children(datasets_by_name: Dict[str, SlayerDataset]) -> Dict[str, SlayerDataset]:
    """``datasets_by_name`` plus the element child of every list field."""
    out = dict(datasets_by_name)
    held = _held_children(out)  # kept current as children are added, so the growing map is scanned once
    for dataset in datasets_by_name.values():
        for field in dataset.list_fields():
            name = _child_name(parent=dataset.name, field=field.name, held=held, taken=out)
            child = _list_child(parent=dataset, field=field, name=name, datasets_by_name=out)
            if child.name not in out:
                out[child.name] = child
                held.setdefault((dataset.name, field.name), child.name)
    return out


def list_universe(datasets_by_name: Mapping[str, SlayerDataset]) -> Dict[str, SlayerDataset]:
    """``with_list_children`` of ``datasets_by_name``, built once per universe in a memo scope (a fresh dict)."""
    return dict(memoised(_universe_key(kind="list_universe", datasets_by_name=datasets_by_name),
                         holds=tuple(datasets_by_name.values()), build=lambda: with_list_children(dict(datasets_by_name))))


def _lateral_edge(*, parent: SlayerDataset, field: str, forward: bool, child: str) -> OrientedRelationship:
    """The hop between ``parent`` and its ``field`` child ``child``: one-to-many forward, the child's own row back."""
    return OrientedRelationship(
        source_dataset=parent.name if forward else child, to=child if forward else parent.name,
        column_pairs=[], join_type=JoinType.INNER,
        cardinality=RelationshipCardinality.ONE_TO_MANY if forward else RelationshipCardinality.MANY_TO_ONE,
        name=field, declaring_dataset=parent.name,
        source_spelling=parent.explicit_spelling if forward else None,
        target_spelling=None if forward else parent.explicit_spelling,
        lateral=field,
    )


def _list_edges(*, dataset: SlayerDataset, datasets_by_name: dict[str, SlayerDataset]) -> list[OrientedRelationship]:
    """``dataset``'s hops to its list children, and a list child's hop back to its parent."""
    out = [_lateral_edge(parent=dataset, field=c.name, forward=True, child=list_child_name(
        parent=dataset.name, field=c.name, datasets_by_name=datasets_by_name)) for c in dataset.list_fields()]
    if dataset.list_of is not None:
        parent = datasets_by_name.get(dataset.list_of[0])
        if parent is not None:
            out.append(_lateral_edge(parent=parent, field=dataset.list_of[1], forward=False, child=dataset.name))
    return out


def is_lateral_edge(edge: OrientedRelationship) -> bool:
    return edge.lateral is not None


def _hop_target(*, edge: OrientedRelationship, current: SlayerDataset, datasets_by_name: dict[str, SlayerDataset]) -> SlayerDataset | None:
    """The dataset ``edge`` reaches from ``current``; a list child is minted when the map lacks it."""
    target = datasets_by_name.get(edge.to)
    if target is None and edge.lateral is not None and edge.cardinality is RelationshipCardinality.ONE_TO_MANY:
        field = current.get_field(edge.lateral)
        if field is not None:
            return list_child(parent=current, field=field, datasets_by_name=datasets_by_name)
    return target


def is_product_edge(edge: OrientedRelationship) -> bool:
    """A keyless product hop (never a declared or axis edge)."""
    return edge.product is not None


def is_unrelated_edge(edge: OrientedRelationship) -> bool:
    return edge.product == "unrelated"


def is_anchor_edge(edge: OrientedRelationship) -> bool:
    return edge.product == "anchor"


def _anchor_edge(*, source: SlayerDataset, target: SlayerDataset) -> OrientedRelationship:
    """The anchor hop from ``source`` to ``target``: a frame change, never a join."""
    return OrientedRelationship(
        source_dataset=source.name, to=target.name, column_pairs=[],
        join_type=PRODUCT_JOIN_TYPE, cardinality=RelationshipCardinality.MANY_TO_MANY,
        name=None, spelling=anchor_token(target.name), declaring_dataset=source.name,
        source_spelling=source.explicit_spelling, target_spelling=target.explicit_spelling,
        product="anchor",
    )


def _declared_toward(dataset: SlayerDataset, target: str, *, spine: bool) -> list[DatasetRelationship]:
    relationships = spine_relationships(dataset, datasets_by_name={TIME_SPINE_DATASET: dataset}) if spine else dataset.relationships
    return [j for j in relationships if j.to == target]


def edges_between(*, source: SlayerDataset, target: SlayerDataset) -> list[OrientedRelationship]:
    """Every edge connecting ``source`` and ``target``, oriented source→target.

    Inspects both datasets' declarations (and the spine's virtual edges), so the answer
    is independent of which side stores the relationship. Never raises — parallel edges
    surface as a length-≥2 list for the caller to reject.
    """
    out: list[OrientedRelationship] = []
    if source.name == target.name:
        return out  # a self-relationship takes no part in paths
    spellings = {m.name: m.explicit_spelling for m in (source, target)}
    if source.population_spine and is_spine(target):
        out.append(_product_edge(source))
    for j in _declared_toward(source, target.name, spine=is_spine(target)):
        out.append(_orient(relationship=j, declaring=source.name, from_dataset=source.name,
                           spellings=spellings))
    for j in _declared_toward(target, source.name, spine=is_spine(source)):
        out.append(_orient(relationship=j, declaring=target.name, from_dataset=source.name,
                           spellings=spellings))
    out.extend(e for e in _list_edges(dataset=source, datasets_by_name={target.name: target})
               if e.to == target.name)
    _observe((e.to for e in out), strict=False)
    return out


def relationship_key_fields(
    *, edge: OrientedRelationship, source: SlayerDataset, target: SlayerDataset,
) -> list[tuple[DatasetField, DatasetField]]:
    """``edge``'s key pairs as their declared fields; raises ``RelationshipKeyError`` on a non-base key."""
    declared_target = (edge.to if edge.declaring_dataset == edge.source_dataset
                       else edge.source_dataset)

    def field(key: str, dataset: SlayerDataset) -> DatasetField:
        err = relationship_key_error(dataset=edge.declaring_dataset, target=declared_target, key=key,
                             side=dataset.name, fields=dataset.fields)
        if err is not None:
            raise err
        col = dataset.get_field(key)
        assert col is not None
        return col

    return [(field(src, source), field(tgt, target)) for src, tgt in edge.column_pairs]


def _virtual_spine_edges(*, dataset: SlayerDataset, datasets_by_name: dict[str, SlayerDataset]) -> list[OrientedRelationship]:
    """``dataset``'s product and detached-dataset hops (none without the spine in the universe)."""
    spine = datasets_by_name.get(TIME_SPINE_DATASET)
    if spine is None:
        return []
    if dataset.population_spine:
        return [_product_edge(dataset)]
    if is_spine(dataset):
        return [_detached_edge(source=dataset, target=datasets_by_name[n]) for n in sorted(_detached_names(datasets_by_name))]
    # An axis is a to-one chain of its own: only an axis-less dataset can be detached.
    if axis_field(dataset) is None and dataset.name in _detached_names(datasets_by_name):
        return [_detached_edge(source=dataset, target=spine)]
    return []


def neighbors(
    *, dataset: SlayerDataset, datasets_by_name: dict[str, SlayerDataset]
) -> list[OrientedRelationship]:
    """Every hop incident to ``dataset``, oriented from ``dataset``.

    Outgoing declarations first, then edges declared on other datasets that reach
    ``dataset`` (inverted). Never raises.
    """
    edges = graph_memoised("neighbors", dataset=dataset, datasets_by_name=datasets_by_name,
                           build=lambda: tuple(_build_neighbors(dataset=dataset, datasets_by_name=datasets_by_name)))
    observe_enumerated(e.to for e in edges)
    return list(edges)


def _build_neighbors(
    *, dataset: SlayerDataset, datasets_by_name: dict[str, SlayerDataset]
) -> list[OrientedRelationship]:
    spellings ={n: m.explicit_spelling for n, m in datasets_by_name.items()}
    spellings[dataset.name] = dataset.explicit_spelling
    virtual = _virtual_spine_edges(dataset=dataset, datasets_by_name=datasets_by_name)
    out = [*virtual, *_list_edges(dataset=dataset, datasets_by_name=datasets_by_name)]
    for j in dataset.relationships:
        if j.to != dataset.name:
            out.append(_orient(relationship=j, declaring=dataset.name, from_dataset=dataset.name,
                               spellings=spellings))
    axis = axis_relationship(dataset) if TIME_SPINE_DATASET in datasets_by_name else None
    if axis is not None:
        virtual.append(_orient(relationship=axis, declaring=dataset.name, from_dataset=dataset.name,
                               spellings=spellings))
        out.append(virtual[-1])
    for other in datasets_by_name.values():
        if other.name == dataset.name:
            continue
        for j in spine_relationships(other, datasets_by_name=datasets_by_name):
            if j.to == dataset.name:
                out.append(_orient(relationship=j, declaring=other.name, from_dataset=dataset.name,
                                   spellings=spellings))
    return _spell_spine_hops(out, virtual=virtual)


def _spell_spine_hops(edges: list[OrientedRelationship], *, virtual: list[OrientedRelationship]) -> list[OrientedRelationship]:
    """``edges`` with each virtual hop into the spine its own token no longer names alone spelled ``SPINE_TOKEN``."""
    shadowed = [v for v in virtual if v.to == TIME_SPINE_DATASET and matching_edges(edges, canonical_token(v)) != [v]]
    if not shadowed:
        return edges
    return [e.model_copy(update={"spelling": SPINE_TOKEN}) if any(e is v for v in shadowed) else e for e in edges]


def spine_token(*, dataset: SlayerDataset, datasets_by_name: dict[str, SlayerDataset]) -> PathToken:
    """The token spelling the spine from ``dataset``: its hop's into it, else ``time_spine`` unless an edge takes it."""
    incident = neighbors(dataset=dataset, datasets_by_name={**datasets_by_name, dataset.name: dataset})
    hop = next((e for e in incident if e.to == TIME_SPINE_DATASET and e.lateral is None), None)
    if hop is not None:
        return canonical_token(hop)
    return SPINE_TOKEN if matching_edges(incident, TIME_SPINE_DATASET) else TIME_SPINE_DATASET


def incident_dataset_names(*, dataset: SlayerDataset, datasets_by_name: dict[str, SlayerDataset]) -> list[str]:
    """Names of every dataset sharing a declared edge with ``dataset``, loaded or not."""
    return sorted({e.to for e in neighbors(dataset=dataset, datasets_by_name=datasets_by_name) if e.lateral is None})


def resolve_hop(
    *,
    current: SlayerDataset,
    token: PathToken,
    datasets_by_name: dict[str, SlayerDataset],
    quoted: bool = False,
    resolved: bool = False,
) -> OrientedRelationship | None:
    """Resolve one path ``token`` from ``current`` (``resolved``: a canonical token, by precedence alone).

    A token matches an incident edge's ``name`` first, then a query stage's
    spelling, else the opposite-endpoint dataset name. Returns ``None`` when nothing matches (the caller raises its own
    reference error) and raises :class:`AmbiguousRelationshipPathError` when two or more
    edges qualify, :class:`AmbiguousHopError` when it names an edge and another edge's target.
    """
    framed = token_anchor(token)
    if framed is not None:
        target = datasets_by_name.get(framed)
        return None if target is None else _anchor_edge(source=current, target=target)
    incident = neighbors(dataset=current, datasets_by_name=datasets_by_name)
    candidates = matching_edges(incident, token, quoted=quoted)
    if not candidates:
        _refuse_self_hop(current=current, token=token, quoted=quoted)
        candidates = _unrelated_hops(current=current, token=token, datasets_by_name=datasets_by_name, quoted=quoted)
    if not candidates:
        _refuse_lost_name(current=current, incident=incident, token=token, quoted=quoted)
        return None
    if len(candidates) > 1:
        raise AmbiguousRelationshipPathError(
            source_dataset=current.name,
            target_dataset=candidates[0].to,
            candidates=candidates,
            token=display_token(token),
            source_spelling=current.spelling,
            target_spelling=candidates[0].target_spelling,
        )
    if not resolved and not isinstance(token, Hop):
        _refuse_edge_target_clash(current=current, edge=candidates[0], incident=incident, token=token, quoted=quoted)
    _observe([candidates[0].to], strict=True)
    return candidates[0]


def _refuse_lost_name(
    *, current: SlayerDataset, incident: list[OrientedRelationship], token: PathToken, quoted: bool,
) -> None:
    """Raise when ``token`` is a name the edges ``current`` inherits carried and none of them kept."""
    if isinstance(token, Hop):
        return
    lost = [e for e in incident if e.lost_name is not None and e.declaring_dataset == e.source_dataset]
    found = match_name(name=token, declared=[e.lost_name for e in lost if e.lost_name is not None], quoted=quoted)
    if found is None:
        return
    carried = [e for e in lost if e.lost_name == found]
    raise AmbiguousRelationshipPathError(
        source_dataset=current.name, target_dataset=carried[0].to, candidates=carried, token=token,
        source_spelling=current.spelling, target_spelling=carried[0].target_spelling, lost_name=found,
    )


def _refuse_edge_target_clash(
    *, current: SlayerDataset, edge: OrientedRelationship, incident: list[OrientedRelationship], token: str,
    quoted: bool,
) -> None:
    """Raise when ``token`` names ``edge`` by its edge name and is also the target dataset of an incident edge into
    another dataset; a quoted token naming the edge exactly clashes only with an exact target."""
    if edge.name is None or match_name(name=token, declared=[edge.name], quoted=quoted) is None:
        return
    exact = quoted and edge.name == token
    other = next((e for e in incident if e.to != edge.to and e.lateral is None and not is_product_edge(e)
                  and match_name(name=token, declared=[e.target_spelling or e.to], quoted=quoted,
                                 exact=exact) is not None), None)
    if other is not None:
        raise AmbiguousHopError(dataset=current.spelling, segment=token, edge=edge.name, other_edge=other.name)


def _refuse_self_hop(*, current: SlayerDataset, token: PathToken, quoted: bool) -> None:
    """Raise when ``token`` spells a hop over one of ``current``'s self-relationships."""
    spellings = {current.name: current.explicit_spelling}
    loops = [_orient(relationship=j, declaring=current.name, from_dataset=current.name, spellings=spellings)
             for j in current.relationships if j.to == current.name]
    found = matching_edges(loops, token, quoted=quoted)
    if found:
        raise SelfRelationshipTraversalError(dataset=current.spelling, relationship=display_token(token))


def _unrelated_hops(
    *, current: SlayerDataset, token: PathToken, datasets_by_name: dict[str, SlayerDataset], quoted: bool = False,
) -> list[OrientedRelationship]:
    """The product hop from a query frame's population to the unrelated dataset ``token`` names."""
    targets = [datasets_by_name[n] for n in sorted(current.unrelated_datasets) if n in datasets_by_name]
    edges = []
    for t in targets:
        hop = product_token(source=current, target=t, datasets_by_name=datasets_by_name)
        edges.append(_unrelated_edge(source=current, target=t, token=hop if isinstance(hop, Hop) else None))
    return matching_edges(edges, token, quoted=quoted)


def addresses_alone(*, edge: OrientedRelationship, incident: list[OrientedRelationship]) -> bool:
    """Whether ``edge``'s canonical token names it alone among ``incident`` (its source's edges)."""
    return matching_edges(incident, canonical_token(edge)) == [edge]


def addressable_token(
    *, current: SlayerDataset, edge: OrientedRelationship, datasets_by_name: dict[str, SlayerDataset],
) -> PathToken | None:
    """``edge``'s hop token from ``current`` (name first), or ``None`` when the hop is unaddressable."""
    incident = neighbors(dataset=current, datasets_by_name=datasets_by_name)
    return canonical_token(edge) if addresses_alone(edge=edge, incident=incident) else None


class WalkMiss(BaseModel):
    """Why a walk returned ``None``: the failing hop and whether it has no edge, an unloaded target, or crosses the spine."""

    model_config = ConfigDict(frozen=True)

    index: int
    token: PathToken
    kind: Literal["no_edge", "unloaded", "spine"]
    target: str | None = None


def _walk(
    *,
    root: SlayerDataset,
    path: Sequence[PathToken],
    datasets_by_name: dict[str, SlayerDataset],
    resolved: bool,
    judge: bool,
    quoted: Sequence[bool] = (),
    via: Sequence[PathToken] = (),
) -> tuple[list[OrientedRelationship] | None, WalkMiss | None]:
    """``resolved``: the tokens are canonical; ``judge``: a hop onto a dataset already on the path raises."""
    current = root
    visited = {root.name}
    chain: list[OrientedRelationship] = []
    flags = (*(False for _ in via), *quoted)
    for i, token in enumerate((*via, *path)):
        if chain and is_spine(current):
            return None, WalkMiss(index=i, token=token, kind="spine")  # a path may end at the spine, never cross it
        edge = resolve_hop(
            current=current, token=token, datasets_by_name=datasets_by_name, quoted=i < len(flags) and flags[i],
            resolved=resolved or i < len(via),
        )
        if edge is None:
            return None, WalkMiss(index=i, token=token, kind="no_edge")
        if is_anchor_edge(edge):
            visited = set()  # a new frame: revisits are frame-local
        if judge and edge.to in visited:
            raise CircularRelationshipPathError(
                reference=".".join(map(display_token, (*via, *path))),
                root_dataset=root.spelling,
                revisited=edge.to,
                hop=display_token(token),
                via=current.name,
            )
        nxt = _hop_target(edge=edge, current=current, datasets_by_name=datasets_by_name)
        if nxt is None:
            return None, WalkMiss(index=i, token=token, kind="unloaded", target=edge.to)
        visited.add(edge.to)
        chain.append(edge)
        current = nxt
    _check_instants(chain=chain, root=root, datasets_by_name=datasets_by_name)
    return chain, None


def _check_instants(
    *, chain: Sequence[OrientedRelationship], root: SlayerDataset, datasets_by_name: Mapping[str, SlayerDataset],
) -> None:
    """Refuse a walked ``chain`` with an ``as_of()`` hop that no earlier hop gives an instant (not while binding)."""
    if not in_condition_binding():
        instant_sources(chain=chain, root=root, datasets_by_name=datasets_by_name)


def _as_of_read(edge: OrientedRelationship) -> frozenset[int]:
    """Each index ``edge``'s condition reads of the carried instant."""
    if edge.condition is None:
        return frozenset()
    reading = condition_reading(condition=edge.condition, declaring=edge.declaring_dataset,
                                qualifier=edge.name or (edge.to if edge.forward else edge.source_dataset))
    return reading.as_of if reading is not None else frozenset()


def _require_instant(edge: OrientedRelationship, *, index: int, values: int | None, source: SlayerDataset) -> None:
    """Refuse ``edge`` reading ``as_of(index)`` on a path from ``source`` carrying no instant (``values`` ``None``),
    or one of fewer ``values``."""
    if values is None:
        raise MissingInstantError(
            summary=f"relationship {(edge.name or edge.to)!r} reads as_of(), but its path from "
                    f"{source.name!r} carries no instant: no earlier hop on it is an interval hop "
                    f"traversed in its declared direction",
            suggestion="reach it through an interval hop, whose instant as_of() then reads")
    if index > values:
        raise index_beyond_instant(relationship=edge.name or edge.to, index=index, values=values)


def instant_sources(
    *, chain: Sequence[OrientedRelationship], root: SlayerDataset, datasets_by_name: Mapping[str, SlayerDataset],
) -> list[int | None]:
    """Per hop of ``chain``, the position of the nearest earlier interval hop whose instant its ``as_of(n)`` reads
    (``None`` for a hop reading none); raises ``MissingInstantError`` for a hop reading one on a path that has none,
    or a value beyond those the instant has."""
    out: list[int | None] = []
    nearest: int | None = None
    values = 0
    for i, edge in enumerate(chain):
        reads = _as_of_read(edge)
        if reads:
            _require_instant(edge, index=max(reads), values=values if nearest is not None else None,
                             source=datasets_by_name.get(chain[0].source_dataset) or root)
        out.append(nearest if reads else None)
        target = datasets_by_name.get(edge.to)
        interval = edge_interval(edge=edge, target_dataset=target) if target is not None else None
        if interval is not None:
            nearest, values = i, len(interval.instant)
    return out


def walk(
    *,
    root: SlayerDataset,
    path: Sequence[PathToken],
    datasets_by_name: dict[str, SlayerDataset],
    judge_revisits: bool,
    quoted: Sequence[bool] = (),
    via: Sequence[PathToken] = (),
) -> list[OrientedRelationship] | None:
    """Resolve a full ``path`` of tokens spelled in one frame from ``root`` into an oriented chain, after following the
    canonical route ``via`` (never re-read as a spelling; ``quoted`` flags ``path`` alone).

    Returns the chain, ``None`` only on an unknown/unloaded hop, and propagates
    :class:`AmbiguousRelationshipPathError` from any ambiguous hop. ``judge_revisits`` (a definition's frame) raises
    :class:`CircularRelationshipPathError` when a hop revisits a dataset already on the path; without it (a query
    path) the revisit is a separate occurrence.
    """
    return _walk(root=root, path=path, datasets_by_name=datasets_by_name, resolved=False, judge=judge_revisits,
                 quoted=quoted, via=via)[0]


def walk_miss(
    *,
    root: SlayerDataset,
    path: Sequence[PathToken],
    datasets_by_name: dict[str, SlayerDataset],
    judge_revisits: bool,
    quoted: Sequence[bool] = (),
    via: Sequence[PathToken] = (),
) -> WalkMiss | None:
    """Why :func:`walk` returns ``None`` for ``path`` (``None`` when it does not; its ``index`` counts ``via``); raises as
    :func:`walk` does."""
    return _walk(root=root, path=path, datasets_by_name=datasets_by_name, resolved=False, judge=judge_revisits,
                 quoted=quoted, via=via)[1]


def walk_terminal(
    *,
    root: SlayerDataset,
    path: Sequence[PathToken],
    datasets_by_name: dict[str, SlayerDataset],
    judge_revisits: bool,
    quoted: Sequence[bool] = (),
    via: Sequence[PathToken] = (),
) -> tuple[SlayerDataset, tuple[PathToken, ...]] | None:
    """``(terminal dataset, canonical path)`` of :func:`walk`, ``None`` where it misses; raises as it does."""
    datasets = list_universe({**datasets_by_name, root.name: datasets_by_name.get(root.name, root)})
    chain = walk(root=root, path=path, datasets_by_name=datasets, judge_revisits=judge_revisits, quoted=quoted,
                 via=via)
    if chain is None:
        return None
    return (datasets[chain[-1].to] if chain else root), canonical_path(chain)


def follow(
    *,
    root: SlayerDataset,
    path: Sequence[PathToken],
    datasets_by_name: dict[str, SlayerDataset],
) -> list[OrientedRelationship] | None:
    """:func:`walk` for an already-resolved, possibly composed key path: revisits are separate occurrences."""
    return _walk(root=root, path=path, datasets_by_name=datasets_by_name, resolved=True, judge=False)[0]


def returns_over(first: OrientedRelationship, second: OrientedRelationship) -> bool:
    """Whether ``second`` crosses ``first``'s relationship straight back."""
    if first.product is not None or first.lateral is not None or second.product is not None \
            or second.lateral is not None:
        return False
    back = reversed_edge(first)
    return (second.source_dataset, second.to, second.declaring_dataset, second.name, second.forward,
            sorted(second.column_pairs)) == (back.source_dataset, back.to, back.declaring_dataset, back.name,
                                             back.forward, sorted(back.column_pairs))


def _owner_stack(
    *, root: SlayerDataset, owner_path: Sequence[PathToken],
    datasets_by_name: dict[str, SlayerDataset],
) -> list[SlayerDataset] | None:
    """The occurrence sequence of the (trusted, already-resolved) ``owner_path`` from ``root``;
    ``None`` when it does not resolve."""
    try:
        chain = follow(root=root, path=owner_path, datasets_by_name=datasets_by_name)
    except AmbiguousRelationshipPathError:
        return None
    if chain is None:
        return None
    datasets = list_universe(datasets_by_name)
    return [root, *(datasets[e.to] for e in chain)]


def _incident_named(
    *, current: SlayerDataset, token: str, datasets_by_name: dict[str, SlayerDataset],
) -> OrientedRelationship | None:
    """The incident edge of ``current`` whose declared ``name`` is ``token``, or
    ``None``. Raises :class:`AmbiguousRelationshipPathError` when two share the name."""
    incident = neighbors(dataset=current, datasets_by_name=datasets_by_name)
    named = [e for e in incident if e.name == token]
    if not named:
        return None
    if len(named) > 1:
        raise AmbiguousRelationshipPathError(
            source_dataset=current.name, target_dataset=named[0].to,
            candidates=named, token=token, source_spelling=current.spelling,
            target_spelling=named[0].target_spelling,
        )
    _refuse_edge_target_clash(current=current, edge=named[0], incident=incident, token=token, quoted=False)
    _observe([named[0].to], strict=True)
    return named[0]


def walk_cancelling(
    *,
    root: SlayerDataset,
    owner_path: Sequence[PathToken],
    tokens: Sequence[str],
    datasets_by_name: dict[str, SlayerDataset],
) -> tuple[PathToken, ...] | None:
    """Resolve a definition default's qualifier ``tokens`` in the owner's frame
    (the owner is ``root`` followed along ``owner_path``), with reverse-hop
    cancellation.

    Per token, precedence is incident edge name → a dataset name on the path
    (cancel) → a dataset-name hop: an incident edge-name token always hops and
    never cancels; a token equal to a dataset already on ``root + owner_path``
    truncates the absolute path back to its innermost occurrence — keeping ``owner_path``'s spelling —
    then resolution continues forward from there. Returns the absolute canonical
    path from ``root`` (``()`` = the root itself), ``None`` on a miss or a hop
    onto an already-visited dataset (see :func:`cancelling_revisit`); ambiguity raises."""
    path, _revisit = _cancelling_walk(
        root=root, owner_path=owner_path, tokens=tokens, datasets_by_name=datasets_by_name,
    )
    return path


def cancelling_revisit(
    *,
    root: SlayerDataset,
    owner_path: Sequence[PathToken],
    tokens: Sequence[str],
    datasets_by_name: dict[str, SlayerDataset],
) -> tuple[str, str, str] | None:
    """``(hop, revisited, via)`` when :func:`walk_cancelling` misses because a hop
    lands on a dataset already on the path, else ``None``."""
    _path, revisit = _cancelling_walk(
        root=root, owner_path=owner_path, tokens=tokens, datasets_by_name=datasets_by_name,
    )
    return revisit


def _cancelling_walk(
    *,
    root: SlayerDataset,
    owner_path: Sequence[PathToken],
    tokens: Sequence[str],
    datasets_by_name: dict[str, SlayerDataset],
) -> tuple[tuple[PathToken, ...] | None, tuple[str, str, str] | None]:
    datasets = dict(datasets_by_name)
    datasets.setdefault(root.name, root)
    datasets = list_universe(datasets)
    stack = _owner_stack(root=root, owner_path=owner_path, datasets_by_name=datasets)
    if stack is None:
        return None, None
    path_tokens: list[PathToken] = list(owner_path)
    for token in tokens:
        edge = _incident_named(current=stack[-1], token=token, datasets_by_name=datasets)
        if edge is None:
            cancel_at = next((i for i in reversed(range(len(stack))) if stack[i].spelling == token), None)
            if cancel_at is not None:
                del stack[cancel_at + 1:]
                del path_tokens[cancel_at:]
                continue
            edge = resolve_hop(current=stack[-1], token=token, datasets_by_name=datasets)
        if edge is None:
            return None, None
        if any(m.name == edge.to for m in stack):
            return None, (token, edge.to, stack[-1].name)
        nxt = datasets.get(edge.to)
        if nxt is None:
            return None, None
        stack.append(nxt)
        path_tokens.append(canonical_token(edge))
    return tuple(path_tokens), None


def _terminal(
    *, root: SlayerDataset, path: Sequence[PathToken], datasets_by_name: dict[str, SlayerDataset], resolved: bool,
) -> SlayerDataset | None:
    datasets = dict(datasets_by_name)
    datasets.setdefault(root.name, root)
    datasets = list_universe(datasets)
    try:
        chain, _miss = _walk(root=root, path=path, datasets_by_name=datasets, resolved=resolved, judge=not resolved)
    except (AmbiguousRelationshipPathError, CircularRelationshipPathError):
        return None
    if chain is None:
        return None
    return datasets.get(chain[-1].to) if chain else root


def terminal_dataset(
    *,
    root: SlayerDataset,
    path: Sequence[PathToken],
    datasets_by_name: dict[str, SlayerDataset],
) -> SlayerDataset | None:
    """Best-effort terminal dataset of ``path`` from ``root``: ``None`` on an
    unresolvable, revisiting, or ambiguous hop — for callers whose contract is
    to skip rather than raise (the strict doors fail closed on their own)."""
    return _terminal(root=root, path=path, datasets_by_name=datasets_by_name, resolved=False)


def resolved_terminal(
    *,
    root: SlayerDataset,
    path: Sequence[PathToken],
    datasets_by_name: dict[str, SlayerDataset],
) -> SlayerDataset | None:
    """:func:`terminal_dataset` of an already-resolved, possibly composed key path (revisits allowed)."""
    return _terminal(root=root, path=path, datasets_by_name=datasets_by_name, resolved=True)


def reaches_spine(*, root: SlayerDataset, path: Sequence[PathToken], datasets_by_name: dict[str, SlayerDataset]) -> bool:
    """A resolved ``path`` from ``root`` ends at the spine; one that does not resolve, when it spells it."""
    terminal = resolved_terminal(root=root, path=path, datasets_by_name=datasets_by_name) if path else None
    return is_spine(terminal) if terminal is not None else bool({TIME_SPINE_DATASET, SPINE_TOKEN} & set(path))


def dataset_field(
    *, dataset: SlayerDataset, datasets_by_name: dict[str, SlayerDataset], key: object,
) -> Optional[DatasetField]:
    """The field leaf ``key`` names, rooted at ``dataset``; ``None`` for anything unresolvable."""
    if isinstance(key, FieldSqlKey):
        owner = dataset if key.dataset == dataset.name else datasets_by_name.get(key.dataset)
        leaf = key.field_name
    elif isinstance(key, FieldKey):
        owner = resolved_terminal(root=dataset, path=key.path, datasets_by_name=datasets_by_name)
        leaf = key.leaf
    else:
        return None
    return owner.get_field(leaf) if owner is not None else None


def dataset_field_type(*, dataset: SlayerDataset, datasets_by_name: dict[str, SlayerDataset]) -> FieldTypeFn:
    """Declared types of field leaves rooted at ``dataset``; ``None`` for anything unresolvable."""
    def field_type(key: ValueKey) -> Optional[DataType]:
        col = dataset_field(dataset=dataset, datasets_by_name=datasets_by_name, key=key)
        return col.datatype if col is not None else None
    return field_type


def dataset_field_element(*, dataset: SlayerDataset, datasets_by_name: dict[str, SlayerDataset]) -> FieldElementFn:
    """Element types of list-typed field leaves rooted at ``dataset``; ``None`` for anything else."""
    def field_element(key: ValueKey) -> Optional[DataType]:
        col = dataset_field(dataset=dataset, datasets_by_name=datasets_by_name, key=key)
        return col.element_type if col is not None else None
    return field_element


def aggregation_owner(
    *, root: SlayerDataset | None, source: ValueKey, datasets_by_name: dict[str, SlayerDataset],
) -> SlayerDataset | None:
    """The dataset declaring ``source``'s aggregation: ``root`` walked along the source
    anchor; ``None`` with no root or an unresolvable hop."""
    if root is None:
        return None
    return resolved_terminal(
        root=root, path=source_anchor_path(source), datasets_by_name=datasets_by_name,
    )
