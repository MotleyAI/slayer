"""The edges a stage inherits on its pass-through key fields, and how declared edges absorb them."""

from __future__ import annotations

from typing import Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from slayer.core.enums import DataType, JoinType, RelationshipCardinality
from slayer.core.errors import AmbiguousRelationshipPathError
from slayer.core.keys import FieldKey, FieldSqlKey, ValueKey
from slayer.core.models import DatasetRelationship, RelationshipOrigin, SlayerDataset, condition_identity
from slayer.core.relationship_condition import ConditionRef, condition_reading, respelled_condition
from slayer.core.relationship_walker import (
    OrientedRelationship, follow, neighbors, orient_relationship, unobserved,
)
from slayer.core.syntax import DottedRef, Ref
from slayer.core.scope import InheritedEdge, PassThrough, StageField

__all__ = [
    "alias_edges",
    "inherited_edges",
    "pass_through",
]

_EdgeId = Tuple[str, str, str, Optional[str], frozenset, Optional[str]]
_Position = Tuple[_EdgeId, ...]


def pass_through(
    *, key: ValueKey, root: Optional[SlayerDataset], datasets_by_name: Dict[str, SlayerDataset],
) -> Optional[PassThrough]:
    """What a row-level output of ``key`` passes through unchanged; ``None`` unless ``key`` is a plain field (a base
    field renamed onto another column included)."""
    if root is None or not isinstance(key, (FieldKey, FieldSqlKey)):
        return None
    leaf = key.leaf if isinstance(key, FieldKey) else key.field_name
    try:
        with unobserved():
            chain = follow(root=root, path=key.path, datasets_by_name=datasets_by_name)
    except AmbiguousRelationshipPathError:
        return None
    if chain is None or (isinstance(key, FieldSqlKey) and not _renamed_base(
            dataset=datasets_by_name.get(chain[-1].to) if chain else root, leaf=leaf)):
        return None
    return PassThrough(path=tuple(chain), field=leaf)


def _renamed_base(dataset: Optional[SlayerDataset], leaf: str) -> bool:
    field = dataset.get_field(leaf) if dataset is not None else None
    return field is not None and field.is_base and field.filter is None


def _edge_id(edge: OrientedRelationship) -> _EdgeId:
    return (edge.declaring_dataset, edge.source_dataset, edge.to, edge.name, frozenset(edge.column_pairs),
            condition_identity(edge.condition))


def _pairs(pairs: Iterable[Sequence[str]]) -> frozenset:
    return frozenset((p[0], p[1]) for p in pairs)


def _declaration(edge: OrientedRelationship, datasets_by_name: Mapping[str, SlayerDataset]) -> Optional[DatasetRelationship]:
    declaring = datasets_by_name.get(edge.declaring_dataset)
    if declaring is None:
        return None
    forward = edge.source_dataset == edge.declaring_dataset
    target = edge.to if forward else edge.source_dataset
    pairs = _pairs(edge.column_pairs if forward else [(t, s) for s, t in edge.column_pairs])
    condition = condition_identity(edge.condition)
    return next((j for j in declaring.relationships if j.to == target and j.name == edge.name
                 and _pairs(j.column_pairs) == pairs and condition_identity(j.condition) == condition), None)


def _origin(
    edge: OrientedRelationship, declaration: DatasetRelationship, datasets_by_name: Mapping[str, SlayerDataset],
) -> RelationshipOrigin:
    forward = edge.source_dataset == edge.declaring_dataset
    inherited = declaration.inherited_from
    if inherited is not None:
        return inherited.model_copy(update={"forward": inherited.forward == forward})
    declaring = datasets_by_name[edge.declaring_dataset]
    target = datasets_by_name.get(declaration.to)
    return RelationshipOrigin(
        dataset=declaring.name, dataset_spelling=declaring.spelling,
        relationship=declaration.name or (target.spelling if target is not None else declaration.to),
        to=declaration.to, name=declaration.name, pairs=_pairs(declaration.column_pairs), forward=forward,
        condition=condition_identity(declaration.condition),
    )


def _one(cardinality: Optional[RelationshipCardinality], *, target_side: bool) -> Optional[bool]:
    if cardinality is None:
        return None
    if target_side:
        return cardinality in (RelationshipCardinality.MANY_TO_ONE, RelationshipCardinality.ONE_TO_ONE)
    return cardinality in (RelationshipCardinality.ONE_TO_MANY, RelationshipCardinality.ONE_TO_ONE)


_COMPOSED = {
    (True, True): RelationshipCardinality.ONE_TO_ONE,
    (True, False): RelationshipCardinality.ONE_TO_MANY,
    (False, True): RelationshipCardinality.MANY_TO_ONE,
    (False, False): RelationshipCardinality.MANY_TO_MANY,
}


def _cardinality(
    edge: OrientedRelationship, *, keys: Sequence[str], grain: Optional[Sequence[str]],
    stage_keys: Sequence[Sequence[str]] = (),
) -> Optional[RelationshipCardinality]:
    """The target side keeps the edge's arity; the stage side is one iff the key covers the grain or another key of the
    stage."""
    target_one = _one(cardinality=edge.cardinality, target_side=True)
    if target_one is None:
        return None
    stage_one = (grain is not None and set(grain) <= set(keys)) or any(k and set(k) <= set(keys) for k in stage_keys)
    return _COMPOSED[(stage_one, target_one)]


def inherited_edges(
    *, fields: Sequence[StageField], grain: Optional[Sequence[str]], root: Optional[SlayerDataset],
    datasets_by_name: Dict[str, SlayerDataset], whole: bool = False, keys: Sequence[Sequence[str]] = (),
) -> Tuple[InheritedEdge, ...]:
    """Every edge touching a dataset the stage reads whose key the stage passes through, oriented from the stage, its
    stage side judged against ``grain`` and the stage's other ``keys``; ``whole``: the stage is ``root``'s own rows,
    keeping ``root``'s edges to itself and a declared condition it cannot restate."""
    if root is None:
        return ()
    out = _candidates(fields=fields, root=root, grain=grain, datasets_by_name=datasets_by_name, whole=whole,
                      keys=keys)
    keeps = _name_keepers([inherited for inherited, _, _ in out])
    return tuple(inherited if i in keeps else _unnamed(inherited=inherited, edge=edge, own=own)
                 for i, (inherited, edge, own) in enumerate(out))


def alias_edges(*, operand: SlayerDataset, fields: Sequence[str],
                datasets_by_name: Mapping[str, SlayerDataset]) -> List[DatasetRelationship]:
    """The edges of a joined alias's rows: every edge incident to ``operand``, from either end, over its ``fields``
    under their own names, at the grain of its row identity (none when no field set identifies a row)."""
    held = [StageField(name=f, sql_alias=f, datatype=DataType.OPAQUE, pass_through=PassThrough(field=f))
            for f in fields]
    universe = {**datasets_by_name, **{r.name: r for r in operand.carried_rows}, operand.name: operand}
    edges = inherited_edges(fields=held, grain=operand.row_identity_key or None, root=operand,
                            datasets_by_name=universe, whole=True)
    return [e.as_relationship() for e in edges]


def _candidates(
    fields: Sequence[StageField], *, root: SlayerDataset, grain: Optional[Sequence[str]],
    datasets_by_name: Dict[str, SlayerDataset], whole: bool, keys: Sequence[Sequence[str]] = (),
) -> List[Tuple[InheritedEdge, OrientedRelationship, Mapping[str, str]]]:
    """Each inherited edge under its source name, with the edge it derives from and the stage's fields at its
    position."""
    positions, names = _positions(fields)
    equal = _equal_fields(positions=positions, names=names)
    out: List[Tuple[InheritedEdge, OrientedRelationship, Mapping[str, str]]] = []
    seen: set = set()
    with unobserved():
        for key, path in positions.items():
            dataset = root if not path else datasets_by_name.get(path[-1].to)
            if dataset is None or dataset.list_of is not None:
                continue
            own = names.get(key, {})
            for edge in _incident(dataset, own=whole and not path, datasets_by_name=datasets_by_name):
                inherited = _inherit(edge=edge, at=key, names=names, grain=grain, datasets_by_name=datasets_by_name,
                                     whole=whole, keys=keys)
                if inherited is None:
                    continue
                # One source edge is inherited once per key mapping; mappings the relationships equate are one mapping.
                mapping = (inherited.origin, tuple(equal.get(c, c) for c in inherited.from_columns))
                if mapping not in seen:
                    seen.add(mapping)
                    out.append((inherited, edge, own))
    return out


def _incident(dataset: SlayerDataset, *, own: bool,
              datasets_by_name: Dict[str, SlayerDataset]) -> List[OrientedRelationship]:
    """Every hop incident to ``dataset``; ``own``: its relationships to itself too, as declared."""
    edges = neighbors(dataset=dataset, datasets_by_name=datasets_by_name)
    if own:
        edges.extend(orient_relationship(relationship=j, declaring=dataset, other=dataset, from_dataset=dataset.name)
                     for j in dataset.relationships if j.to == dataset.name)
    return edges


def _name_keepers(edges: Sequence[InheritedEdge]) -> set[int]:
    """The positions of the edges that keep their source name: one alone under it, else the only one of its bearers
    inherited in its declared direction."""
    bearers: Dict[str, List[int]] = {}
    for i, edge in enumerate(edges):
        if edge.name is not None:
            bearers.setdefault(edge.name, []).append(i)
    keeps = {i for i, edge in enumerate(edges) if edge.name is None}
    for found in bearers.values():
        forward = found if len(found) == 1 else [i for i in found if edges[i].origin.forward]
        if len(forward) == 1:
            keeps.update(forward)
    return keeps


def _unnamed(inherited: InheritedEdge, *, edge: OrientedRelationship, own: Mapping[str, str]) -> InheritedEdge:
    """``inherited`` without its name, its condition spelled by its target."""
    condition = (_stage_condition(edge=edge, own=own, name=None) or inherited.condition) \
        if edge.condition is not None else None
    return inherited.model_copy(update={"name": None, "lost_name": inherited.name, "condition": condition})


def _equal_fields(
    *, positions: Mapping[_Position, Tuple[OrientedRelationship, ...]], names: Mapping[_Position, Mapping[str, str]],
) -> Dict[str, str]:
    """Each stage field's representative among the fields the pass-through relationships equate."""
    parent: Dict[str, str] = {}

    def find(c: str) -> str:
        while parent.get(c, c) != c:
            c = parent[c]
        return c

    for key, path in positions.items():
        if not path:
            continue
        here, there = names.get(key, {}), names.get(key[:-1], {})
        for s, t in path[-1].column_pairs:
            if s in there and t in here:
                a, b = sorted((find(there[s]), find(here[t])))
                parent[b] = a
    return {c: find(c) for c in parent}


def _positions(
    fields: Sequence[StageField],
) -> Tuple[Dict[_Position, Tuple[OrientedRelationship, ...]], Dict[_Position, Dict[str, str]]]:
    """Every relationship path the pass-through fields traverse (prefixes included), and the stage field per base field there."""
    names: Dict[_Position, Dict[str, str]] = {(): {}}
    positions: Dict[_Position, Tuple[OrientedRelationship, ...]] = {(): ()}
    for c in fields:
        if c.pass_through is None:
            continue
        path = c.pass_through.path
        for i in range(len(path) + 1):
            key = tuple(_edge_id(e) for e in path[:i])
            positions.setdefault(key, path[:i])
            names.setdefault(key, {})
        names[tuple(_edge_id(e) for e in path)].setdefault(c.pass_through.field, c.name)
    return positions, names


def _inherit(
    edge: OrientedRelationship, *, at: _Position, names: Mapping[_Position, Mapping[str, str]],
    grain: Optional[Sequence[str]], datasets_by_name: Mapping[str, SlayerDataset], whole: bool = False,
    keys: Sequence[Sequence[str]] = (),
) -> Optional[InheritedEdge]:
    if edge.product is not None or edge.lateral is not None or edge.to not in datasets_by_name:
        return None
    own, proxy = names.get(at, {}), names.get((*at, _edge_id(edge)), {})
    picked = [own.get(d) or proxy.get(t) for d, t in edge.column_pairs]
    declaration = _declaration(edge=edge, datasets_by_name=datasets_by_name)
    if declaration is None or any(c is None for c in picked):
        return None
    origin = _origin(edge=edge, declaration=declaration, datasets_by_name=datasets_by_name)
    condition = _stage_condition(edge=edge, own=own, name=origin.name) if edge.condition is not None else None
    if condition is None and whole and edge.forward:
        condition = edge.condition
    if (edge.condition is not None and condition is None) or (not picked and condition is None):
        return None
    from_columns = tuple(c for c in picked if c is not None)
    return InheritedEdge(
        to=edge.to, from_columns=from_columns, to_columns=tuple(t for _, t in edge.column_pairs), name=origin.name,
        join_type=JoinType.LEFT if declaration.query_local else edge.join_type,
        cardinality=_cardinality(edge=edge, keys=from_columns, grain=grain, stage_keys=keys),
        trusted=edge.trusted,
        origin=origin,
        condition=condition,
    )


def _stage_condition(edge: OrientedRelationship, *, own: Mapping[str, str], name: Optional[str]) -> Optional[str]:
    """``edge``'s condition as the stage declares it: each field of the stage's side read by the stage field passing
    it through, the other side's qualified as the inherited edge, named ``name``, names its target; ``None`` when a field of the
    stage's side is not passed through, or the condition reads ``as_of()`` or has no portable form."""
    declared_target = edge.to if edge.forward else edge.source_dataset
    qualifier = edge.name or declared_target
    reading = condition_reading(condition=edge.condition, declaring=edge.declaring_dataset, qualifier=qualifier)
    if reading is None or reading.problem is not None or reading.uses_as_of:
        return None
    stage_side = "source" if edge.forward else "target"
    target_qualifier = name or edge.to

    def respell(ref: ConditionRef) -> Optional[Ref | DottedRef]:
        if ref.side == stage_side:
            name = own.get(ref.field)
            return Ref(name=name, quoted=True) if name is not None else None
        return DottedRef(parts=(target_qualifier, ref.field), quoted=True, quoted_parts=(False, True))

    return respelled_condition(condition=edge.condition, declaring=edge.declaring_dataset, qualifier=qualifier,
                               respell=respell)
