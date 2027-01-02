"""A joined population (semantics Axiom 16): its relation, each alias's distinct rows, and their planned stages."""

from __future__ import annotations

import itertools
from typing import Callable, Container, Dict, FrozenSet, List, Mapping, Optional, Sequence, Set, Tuple

from pydantic import BaseModel, ConfigDict, InstanceOf

from slayer.core.enums import DataType, JoinType, RelationshipCardinality
from slayer.core.errors import (
    JoinedRelationError, ListTypeError, MissingInstantError, RelationshipConditionError, SlayerError,
)
from slayer.core.keys import (
    AggregateKey, ArithmeticKey, FieldKey, TransformKey, ValueKey, split_top_level_and, walk_value_keys,
)
from slayer.core.models import (
    DatasetField, DatasetMetric, DatasetRelationship, JoinedColumns, RowRepetition, RelationshipOrigin, SlayerDataset,
    is_key_set_unique,
)
from slayer.core.minting import mint
from slayer.core.names import match_name, quoted_name
from slayer.core.query import JoinedRelation, QueryDimension, RelationJoin, RelationJoinType, SlayerQuery, merged_key
from slayer.core.relationship_condition import condition_over_aliases, condition_reading
from slayer.core.relationship_walker import OrientedRelationship, resolve_hop
from slayer.core.scope import CarriedAlias, DatasetScope, PassThrough, StageField, StageSchema
from slayer.core.field_expression import portable_text
from slayer.core.syntax import (
    AggCall, DottedRef, Ref, TransformCall, canonical_metric_text, map_refs, parse_bound_expr, parse_expr, walk_parsed,
)
from slayer.engine.binding import bind_expr
from slayer.engine.key_metadata import bundle_dialect
from slayer.engine.stage_edges import alias_edges
from slayer.engine.stage_keys import cell_keys
from slayer.ir.planned import (
    JoinedList, JoinedOperand, JoinedStep, JoinedTree, PlannedAliasRelation, PlannedJoinedRelation, PlannedQuery,
)
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.sql.naming import identity_token, joined_columns

_AND = " AND "
#: An operand's dataset by its name, ``None`` when no stored dataset or sibling stage has it.
OperandLookup = Callable[[str], Optional[SlayerDataset]]


class JoinedPopulation(BaseModel):
    """A query's joined population: ``dataset`` hosts the query, ``aliases`` are the rows of each alias (and of those its operands carry), ``planned`` their
    stages (the relation first), ``reads`` the sibling stages its operands read."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    dataset: InstanceOf[SlayerDataset]
    aliases: List[InstanceOf[SlayerDataset]]
    planned: List[PlannedQuery]
    reads: List[str]


def _plain_field(field: DatasetField, *, name: str) -> DatasetField:
    """``field`` as a plain field ``name`` of a derived relation."""
    return DatasetField(
        name="_plain", datatype=field.datatype, element_type=field.element_type, label=field.label,
        description=field.description, format=field.format, hidden=field.hidden,
        time_zone=field.time_zone if field.datatype is DataType.DATETIME else None,
        allowed_aggregations=field.allowed_aggregations,
    ).model_copy(update={"name": name}).exactly_spelled()


def _identity_field(name: str) -> DatasetField:
    return DatasetField(name="_identity", datatype=DataType.INTEGER).model_copy(
        update={"name": name}).exactly_spelled()


def _readable(dataset: SlayerDataset) -> List[DatasetField]:
    """The fields of ``dataset`` a joined relation projects: all but internal ones and an alias's identity."""
    return [f for f in dataset.fields if f.role is None and f.name != dataset.alias_key]


class _Builder:
    """Walks a joined relation, numbering its aliases' rows and binding its conditions."""

    def __init__(self, *, relation: JoinedRelation, name: str, lookup: OperandLookup, sibling: Callable[[str], bool],
                 bundle: ResolvedSourceBundle, universe: Mapping[str, SlayerDataset], data_source: str) -> None:
        self.relation = relation
        self.name = name
        self.lookup = lookup
        self.sibling = sibling
        self.bundle = bundle
        self.universe = universe
        self.data_source = data_source
        self.operands: Dict[str, SlayerDataset] = {}
        self.columns: Dict[str, JoinedColumns] = {}
        self.taken: Set[str] = set()
        self.reads: List[str] = []
        #: Each relationship ``unnest`` step's key equalities (by the step's ``id``), as Mode B text.
        self.keys: Dict[int, str] = {}
        #: The ``unnest`` list aliases.
        self.lists: Set[str] = set()

    def operand(self, *, dataset: str, alias: str) -> JoinedOperand:
        found = self.lookup(dataset)
        if found is None:
            raise JoinedRelationError(name=dataset, detail=f"operand {dataset!r} of alias {alias!r} names no stored "
                                                           f"dataset or sibling stage")
        if self.sibling(dataset) and dataset not in self.reads:
            self.reads.append(dataset)
        self.operands[alias] = found
        fields = tuple(f.name for f in _readable(found))
        self.columns[alias] = joined_columns(alias, fields, taken=self.taken)
        return JoinedOperand(alias=alias, dataset=found.name, fields=fields, columns=self.columns[alias],
                             identity=tuple(found.row_identity_key))

    def unnest(self, step: RelationJoin) -> "JoinedOperand | _Collected":
        """An ``unnest`` operand: the dataset its relationship reaches, keyed on its pairs, or its list's elements; a
        longer path the parenthesised chain of its hops, each before the last under a hidden alias."""
        head, quoted = step.unnest_path()[0]
        parent_alias = match_name(name=head, declared=list(self.operands), quoted=quoted)
        assert parent_alias is not None, step.unnest  # an alias to its left, checked at construction
        edges = unnest_hops(step, parent=self.operands[parent_alias], datasets_by_name=self.universe)
        if len(edges) == 1:
            return self.hop(step, edge=edges[0], parent_alias=parent_alias)
        aliases: List[str] = []
        for _ in edges[:-1]:
            aliases.append(mint(f"{step.name}__hop", taken=[*self.operands, *self.taken, *aliases]))
        first = self.operand(dataset=edges[0].to, alias=aliases[0])
        self.keys[id(step)] = _key_text(edges[0], parent=parent_alias, alias=aliases[0])
        rights: List[Tuple[RelationJoin, JoinedOperand | _Collected]] = []
        for i, edge in enumerate(edges[1:], start=1):
            last = i == len(edges) - 1
            hop = RelationJoin.model_construct(type="inner", unnest=f'{quoted_name(aliases[i - 1])}."{_token(step, i)}"',
                                               alias=step.name if last else aliases[i],
                                               column=step.column if last else None)
            rights.append((hop, self.hop(hop, edge=edge, parent_alias=aliases[i - 1])))
        return JoinedTree(first=first), rights

    def hop(self, step: RelationJoin, *, edge: OrientedRelationship, parent_alias: str) -> JoinedOperand:
        """One ``unnest`` hop from ``parent_alias``: the dataset a relationship reaches, or a list's elements."""
        parent = self.operands[parent_alias]
        alias = step.name
        if edge.lateral is None:
            operand = self.operand(dataset=edge.to, alias=alias)
            self.keys[id(step)] = _key_text(edge, parent=parent_alias, alias=alias)
            return operand
        dialect = bundle_dialect(self.bundle)
        if not dialect.native_lists:
            raise ListTypeError(
                summary=f"`unnest` of list {step.unnest!r} needs a database with native lists; "
                        f"{dialect.database_name} has none.",
                suggestion="Run the query on a database with list fields.")
        field = parent.get_field(edge.lateral)
        assert field is not None, edge.lateral
        column = step.column or alias
        element = DatasetField(name="_element", datatype=field.element_type or DataType.OPAQUE).model_copy(
            update={"name": column}).exactly_spelled()
        dataset = SlayerDataset(name="_unnest", data_source=self.data_source, source="_unnest").model_copy(update={
            "name": mint(f"{self.name}__unnest_{alias}", taken=self.bundle.datasets_by_name), "fields": [element]})
        self.operands[alias] = dataset
        self.lists.add(alias)
        self.columns[alias] = joined_columns(alias, (column,), taken=self.taken)
        held = self.columns[parent_alias]
        return JoinedOperand(alias=alias, dataset=dataset.name, fields=(column,), columns=self.columns[alias],
                             unnest=JoinedList(values=held.fields[field.name], parent=held.identity,
                                               element=field.element_type))


def _key_text(edge: OrientedRelationship, *, parent: str, alias: str) -> str:
    """The step's join: the relationship's key equalities and its condition, over the two aliases."""
    keys = [f"{quoted_name(parent)}.{quoted_name(s)} = {quoted_name(alias)}.{quoted_name(t)}"
            for s, t in edge.column_pairs]
    if edge.condition is None:
        return _AND.join(keys)
    label = edge.name or (edge.to if edge.forward else edge.source_dataset)
    reading = condition_reading(condition=edge.condition, declaring=edge.declaring_dataset, qualifier=label)
    if reading is not None and reading.uses_as_of:
        raise MissingInstantError(
            summary=f"relationship {label!r} reads as_of(), but a joined population's step carries no instant",
            suggestion="join the versioned dataset with an `on` testing the instant against its range")
    declaring, other = (parent, alias) if edge.forward else (alias, parent)
    text = condition_over_aliases(condition=edge.condition, declaring=edge.declaring_dataset, qualifier=label,
                                  source=declaring, target=other)
    if text is None:
        raise RelationshipConditionError(
            summary=f"relationship {label!r} has a condition with no portable sql, which a joined population reads")
    return _AND.join([*keys, f"({text})"])


def _token(step: RelationJoin, i: int) -> str:
    """The ``i``-th hop of ``step``'s ``unnest`` path, as written."""
    token, quoted = step.unnest_path()[i]
    return token.replace('"', '""') if quoted else token


def unnest_hops(step: RelationJoin, *, parent: SlayerDataset,
                datasets_by_name: Mapping[str, SlayerDataset]) -> List[OrientedRelationship]:
    """The hops ``step``'s ``unnest`` path takes from its alias's dataset ``parent``: relationships, the last of which
    may be a list field instead."""
    path = step.unnest_path()[1:]
    universe = {**datasets_by_name, parent.name: parent}
    current, edges = parent, []
    for i, (token, quoted) in enumerate(path):
        edge = _unnest_edge(step, current=current, token=token, quoted=quoted, last=i == len(path) - 1,
                            universe=universe)
        edges.append(edge)
        if edge.lateral is None:
            current = universe[edge.to]
    if edges[-1].lateral is None and step.column is not None:
        raise JoinedRelationError(name=step.name, detail=(
            f"`column` names a list's element column, and {step.unnest!r} reaches dataset {edges[-1].to!r}"))
    return edges


def _unnest_edge(step: RelationJoin, *, current: SlayerDataset, token: str, quoted: bool, last: bool,
                 universe: Dict[str, SlayerDataset]) -> OrientedRelationship:
    """One hop of an ``unnest`` path from ``current``: a relationship to a dataset, or (the last) a list field."""
    try:
        edge = resolve_hop(current=current, token=token, datasets_by_name=universe, quoted=quoted)
    except SlayerError as exc:
        raise JoinedRelationError(name=step.unnest or step.name, detail=str(exc)) from exc
    lateral = edge is not None and edge.lateral is not None and \
        edge.cardinality is RelationshipCardinality.ONE_TO_MANY and last
    if edge is None or edge.product is not None or not (lateral or (edge.lateral is None and edge.to in universe)):
        raise JoinedRelationError(name=step.unnest or step.name, detail=(
            f"`unnest` path {step.unnest!r} reaches neither a dataset by relationships nor a list field"))
    return edge


def check_unnest_operands(relation: JoinedRelation, *, datasets: Mapping[str, SlayerDataset],
                          stages: Container[str]) -> None:
    """Each ``unnest`` path of a stored joined population reaches a dataset or a list field."""
    by_alias: Dict[str, SlayerDataset | str | None] = {}
    for alias, operand, step in _ordered(relation):
        if step is None:
            found = None if operand in stages else match_name(name=operand, declared=datasets, quoted=False)
            by_alias[alias] = None if found is None else datasets[found]
        else:
            by_alias[alias] = _unnest_target(step, by_alias=by_alias, datasets=datasets)


_LIST = "list"


def _unnest_target(step: RelationJoin, *, by_alias: Dict[str, SlayerDataset | str | None],
                   datasets: Mapping[str, SlayerDataset]) -> SlayerDataset | str | None:
    """What an ``unnest`` step's path reaches: a dataset, ``_LIST`` for a list's elements, ``None`` from an unchecked
    stage; a path continuing past a list's elements reaches neither."""
    head, quoted = step.unnest_path()[0]
    parent_alias = match_name(name=head, declared=list(by_alias), quoted=quoted)
    parent = by_alias.get(parent_alias) if parent_alias is not None else None
    if parent == _LIST:
        raise JoinedRelationError(name=step.unnest or step.name, detail=(
            f"`unnest` path {step.unnest!r} reaches neither a dataset by relationships nor a list field"))
    if not isinstance(parent, SlayerDataset):
        return None
    edge = unnest_hops(step, parent=parent, datasets_by_name=datasets)[-1]
    return datasets.get(edge.to) if edge.lateral is None else _LIST


def _ordered(relation: JoinedRelation) -> List[Tuple[str, str, Optional[RelationJoin]]]:
    """``(alias, operand, unnest step)`` of every alias, nested joins included, left to right."""
    out: List[Tuple[str, str, Optional[RelationJoin]]] = [(relation.name, relation.dataset, None)]
    for step in relation.joins:
        if step.relation is not None:
            out.extend(_ordered(step.relation))
        else:
            out.append((step.name, step.dataset or "", step if step.unnest is not None else None))
    return out


def _aliases_of(side: JoinedOperand | JoinedTree) -> List[str]:
    return [o.alias for o in side.operands()] if isinstance(side, JoinedTree) else [side.alias]


def _field_of(*, aliases: Sequence[str], name: str, operands: Dict[str, SlayerDataset]) -> List[Tuple[str, str]]:
    """``(alias, field)`` of each alias among ``aliases`` whose operand has field ``name``."""
    out: List[Tuple[str, str]] = []
    for alias in aliases:
        found = match_name(name=name, declared=[f.name for f in _shown(operands[alias])], quoted=False)
        if found is not None:
            out.append((alias, found))
    return out


class _Side(BaseModel):
    """One side of a join: its aliases, and each ``using`` / ``natural`` key merged in it (by folded name), as Mode B
    text."""

    aliases: List[str]
    merged: Dict[str, str] = {}

    def names(self, operands: Dict[str, SlayerDataset]) -> Dict[str, str]:
        """The field names it shows, by folded name: its merged keys, then its aliases' shown fields."""
        out: Dict[str, str] = {}
        for name in [*self.merged, *(f.name for a in self.aliases for f in _shown(operands[a]))]:
            out.setdefault(name.casefold(), name)
        return out


def _shown(dataset: SlayerDataset) -> List[DatasetField]:
    """The fields of an operand its relation shows: a stage's carried columns are not among them."""
    return [f for f in _readable(dataset) if f.name not in dataset.carried_columns]


def _equalities(step: RelationJoin, *, left: _Side, right: _Side,
                operands: Dict[str, SlayerDataset]) -> Tuple[Optional[str], Dict[str, str]]:
    """``using`` / ``natural`` as the conjunction of its key equalities, as Mode B text (``None`` when none), and each
    key it merges."""
    if step.using is not None:
        names = list(dict.fromkeys(step.using))
    else:
        right_names = right.names(operands)
        names = [n for folded, n in left.names(operands).items() if folded in right_names]
    pairs, merged = [], {}
    for name in names:
        lhs, rhs = (_key(name, side=s, operands=operands, which=w) for s, w in ((left, "left"), (right, "right")))
        pairs.append(f"{lhs} = {rhs}")
        merged[name.casefold()] = merged_key(lhs, rhs, kind=step.type)
    return _AND.join(pairs) or None, merged


def _key(name: str, *, side: _Side, operands: Dict[str, SlayerDataset], which: str) -> str:
    """Join key ``name`` on one side, as Mode B text: its merged key there, else its alias's field."""
    if name.casefold() in side.merged:
        return side.merged[name.casefold()]
    metric = next((a for a in side.aliases if operands[a].get_metric(name) is not None), None)
    if metric is not None and not _field_of(aliases=[metric], name=name, operands=operands):
        raise JoinedRelationError(name=name, detail=(
            f"`using` names {name!r}, a metric of alias {metric!r}; a join key is a field"))
    found = _field_of(aliases=side.aliases, name=name, operands=operands)
    if not found:
        raise JoinedRelationError(name=name, detail=f"the join key {name!r} is no field of its {which} side")
    alias, field = found[0]
    return f'"{alias}"."{field}"'


def _written_step(step: RelationJoin) -> str:
    """A join as its query writes it: its ``ON``, ``USING``, ``NATURAL``, ``UNNEST`` or ``CROSS JOIN``."""
    if step.unnest is not None:
        return f"UNNEST({step.unnest})" + (f" ON {step.on}" if step.on else "")
    if step.on is not None:
        return f"ON {step.on}"
    if step.using is not None:
        return f"USING ({', '.join(step.using)})"
    return "NATURAL" if step.natural else "CROSS JOIN"


def _written_steps(relation: JoinedRelation, out: Dict[str, str]) -> Dict[str, str]:
    """Each alias's join as written, a nested relation's own aliases by their own joins."""
    for step in relation.joins:
        if step.relation is not None:
            _written_steps(step.relation, out)
        for alias in step.aliases():
            out.setdefault(alias, _written_step(step))
    return out


def _conditions(relation: JoinedRelation, out: Dict[str, str]) -> Dict[str, str]:
    """Each alias's ``ON`` expression, as written, a nested relation's own aliases by their own joins."""
    for step in relation.joins:
        if step.relation is not None:
            _conditions(relation=step.relation, out=out)
        for alias in step.aliases():
            if step.on is not None:
                out.setdefault(alias, step.on)
    return out


def _repetition(tree: JoinedTree, *, relation: JoinedRelation, operands: Mapping[str, SlayerDataset],
                columns: Mapping[str, JoinedColumns]) -> RowRepetition:
    """Which aliases' rows the joins of ``tree`` may repeat: an alias is matched at most once by the aliases whose
    values its join condition equates with every field of one of its keys (semantics Axiom 1); with each alias's cell
    keys and each outer join's padding, for the keys a stage over it derives."""
    owner: Dict[str, Tuple[str, Optional[str]]] = {c: (a, f) for a, held in columns.items()
                                                   for f, c in held.fields.items()}
    owner.update({held.identity: (a, None) for a, held in columns.items()})
    rules: List[Tuple[str, FrozenSet[str], bool]] = [(a, frozenset(), True) for a in columns if operands[a].singleton]
    equated: Dict[str, Dict[str, List[FrozenSet[str]]]] = {}
    padded = _padded(tree)
    for step in _steps(tree):
        if isinstance(step.right, JoinedOperand) and step.right.unnest is not None:
            parent = owner.get(step.right.unnest.parent)
            if parent is not None:
                rules.append((parent[0], frozenset({step.right.alias}), True))
        for conjunct in split_top_level_and(step.condition) if step.condition is not None else []:
            _equated(conjunct, owner=owner, operands=operands, padded=padded, into=equated)
    for alias, fields in equated.items():
        rules.extend((alias, by, trusted) for by, trusted in _keyed_by(operands[alias], fields=fields))
    plain = tuple(dict.fromkeys((a, by) for a, by, _ in rules))
    return RowRepetition(aliases=tuple(columns), rules=plain, joins=_written_steps(relation, {}),
                         trusted_rules=tuple(dict.fromkeys((a, by) for a, by, t in rules if t)),
                         padding=tuple(_padding(tree)), keys={a: cell_keys(operands[a]) for a in columns},
                         conditions=_conditions(relation=relation, out={}))


def _keyed_by(operand: SlayerDataset, *, fields: Mapping[str, List[FrozenSet[str]]]) -> List[Tuple[FrozenSet[str], bool]]:
    """For each key of ``operand`` whose every field is equated (``fields``: field to each alias set it is equated
    with), each alias set that pins it, with whether that key is trusted: one equation per field."""
    out: Dict[FrozenSet[str], bool] = {}
    trusted = operand.trusted_keys
    for key in [operand.primary_key, *operand.unique_keys, *operand.constructed_keys]:
        if key and all(f in fields for f in key):
            sure = is_key_set_unique(key_fields=list(key), unique_key_sets=trusted)
            for pick in itertools.product(*(fields[f] for f in key)):
                by = frozenset().union(*pick)
                out[by] = out.get(by, False) or sure
    return list(out.items())


def _padding(tree: JoinedTree) -> List[Tuple[FrozenSet[str], FrozenSet[str]]]:
    """Each outer join of ``tree``'s ``(kept, padded)`` aliases, a nested tree's own included."""
    out: List[Tuple[FrozenSet[str], FrozenSet[str]]] = []
    seen = [tree.first.alias]
    for step in tree.steps:
        right = [o.alias for o in step.right.operands()] if isinstance(step.right, JoinedTree) else [step.right.alias]
        if isinstance(step.right, JoinedTree):
            out.extend(_padding(step.right))
        if step.type in ("left", "full"):
            out.append((frozenset(seen), frozenset(right)))
        if step.type in ("right", "full"):
            out.append((frozenset(right), frozenset(seen)))
        seen.extend(right)
    return out


def _padded(tree: JoinedTree) -> Set[str]:
    """The aliases an outer join of ``tree`` may null-pad."""
    return {a for _, padded in _padding(tree) for a in padded}


def _steps(tree: JoinedTree) -> List[JoinedStep]:
    out: List[JoinedStep] = []
    for step in tree.steps:
        out.append(step)
        if isinstance(step.right, JoinedTree):
            out.extend(_steps(step.right))
    return out


def _equated(conjunct: ValueKey, *, owner: Mapping[str, Tuple[str, Optional[str]]],
             operands: Mapping[str, SlayerDataset], padded: Set[str],
             into: Dict[str, Dict[str, List[FrozenSet[str]]]]) -> None:
    """Record ``conjunct``, an equality of an alias's field with values of other aliases (or a constant); a
    NULL-safe one only for a field that holds no NULL, of an alias no outer join null-pads."""
    if not isinstance(conjunct, ArithmeticKey) or len(conjunct.operands) != 2:
        return
    null_safe = conjunct.op == "is not distinct from"
    if conjunct.op not in ("=", "==") and not null_safe:
        return
    reads = [{owner[k.leaf][0] for k in walk_value_keys(o) if isinstance(k, FieldKey) and not k.path and k.leaf in owner}
             for o in conjunct.operands]
    for side, other in ((0, 1), (1, 0)):
        pinned = _own_field(conjunct.operands[side], owner=owner)
        if pinned is None or pinned[0] in reads[other]:
            continue
        alias, field = pinned
        if null_safe and (alias in padded or not _holds_no_null(operands[alias], field=field)):
            continue
        into.setdefault(alias, {}).setdefault(field, []).append(frozenset(reads[other]))


def _own_field(key: ValueKey, *, owner: Mapping[str, Tuple[str, Optional[str]]]) -> Optional[Tuple[str, str]]:
    """The alias and field ``key`` reads as itself, if it is one alias's field."""
    if not isinstance(key, FieldKey) or key.path or key.leaf not in owner:
        return None
    alias, field = owner[key.leaf]
    return None if field is None else (alias, field)


def _holds_no_null(operand: SlayerDataset, *, field: str) -> bool:
    return field in (operand.primary_key or ()) or operand.has_non_null_evidence(field)


def _check_condition(key: ValueKey, *, name: str) -> None:
    """A join condition reads fields of the aliases only: no metric, no aggregate, no path beyond an alias."""
    for node in walk_value_keys(key):
        if isinstance(node, (AggregateKey, TransformKey)):
            spelled = getattr(node, "name", None) or getattr(node, "agg", None) or "an aggregate"
            raise JoinedRelationError(name=name, detail=(
                f"`on` reads {spelled}, an aggregate; a join condition reads fields (metric {spelled!r})"))
        if isinstance(node, FieldKey) and node.path:
            raise JoinedRelationError(name=name, detail="`on` reads a path beyond an alias; read the alias's fields")


class _Joint(BaseModel):
    """An alias set's joint rows: its ``members``, the joined relation's ``column`` numbering their combinations, and
    ``dataset``, their distinct combinations keyed by that number."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    members: Tuple[str, ...]
    column: str
    dataset: InstanceOf[SlayerDataset]


def joint_alias_sets(query: SlayerQuery) -> List[FrozenSet[str]]:
    """The sets of two or more aliases of ``query``'s joined population one of its aggregations' sources reads."""
    relation = query.population
    if not isinstance(relation, JoinedRelation):
        return []
    aliases = relation.aliases()
    found: List[FrozenSet[str]] = []
    for text in [*query.filter_conditions, *(m.metric for m in query.metrics or []),
                 *(d.field for d in query.dimensions or []), *(td.field for td in query.time_dimensions or []),
                 *(o.raw_expression for o in query.order or [] if o.raw_expression)]:
        for read in _alias_sets_read(text, aliases=aliases):
            if read not in found:
                found.append(read)
    return found


def _alias_sets_read(text: str, *, aliases: Sequence[str]) -> List[FrozenSet[str]]:
    """The sets of two or more aliases an aggregation of expression ``text`` reads."""
    try:
        parsed = parse_expr(text)
    except ValueError:
        return []  # its own bind reports it
    reads = [_aliases_read(n.source, aliases=aliases) for n in walk_parsed(parsed) if isinstance(n, AggCall)]
    return [r for r in reads if len(r) > 1]


def _aliases_read(source: object, *, aliases: Sequence[str]) -> FrozenSet[str]:
    """The aliases an aggregation source's row-level references read; a nested aggregation's are its own."""
    nested = {id(n) for t in walk_parsed(source) if isinstance(t, (AggCall, TransformCall))
              for n in walk_parsed(t)}
    found: Set[str] = set()
    for node in walk_parsed(source):
        if isinstance(node, DottedRef) and id(node) not in nested and len(node.parts) > 1:
            alias = match_name(name=node.parts[0], declared=aliases, quoted=node.quoted_at(0))
            if alias is not None:
                found.add(alias)
    return frozenset(found)


def _joints(sets: Sequence[FrozenSet[str]], *, aliases: Sequence[str], operands: Mapping[str, SlayerDataset],
            columns: Mapping[str, JoinedColumns], alias_datasets: Mapping[str, SlayerDataset], taken: Set[str],
            names: Callable[[str], str], host: str, data_source: str) -> List[_Joint]:
    """The joint rows of each alias set: its members' identities and fields as the joined relation holds them, keyed
    by a number per combination of those identities, with a to-one hop to each member's rows."""
    out: List[_Joint] = []
    for members in (tuple(a for a in aliases if a in s) for s in sets):
        if len(members) < 2 or any(j.members == members for j in out):
            continue
        column = mint("__joint", taken=taken)
        taken.add(column)
        held = [columns[a].identity for a in members]
        key = identity_token([*held, *(c for a in members for c in columns[a].fields.values())])
        fields = [_identity_field(key), *(_identity_field(i) for i in held), *(
            _plain_field(f, name=columns[a].fields[f.name]).written_as(a, f.written_name)
            for a in members for f in _readable(operands[a]))]
        # Inherited from the relation's own edge: a route from the joint rows to another alias runs through the
        # relation, never through a member.
        relationships = [DatasetRelationship(
            to="_alias", from_columns=["_identity"], to_columns=["_identity"], join_type=JoinType.LEFT,
            cardinality=RelationshipCardinality.MANY_TO_ONE, trusted=True,
        ).model_copy(update={"to": alias_datasets[a].name, "from_columns": [columns[a].identity],
                             "to_columns": list(alias_datasets[a].primary_key), "name": a}).as_inherited(
            RelationshipOrigin(dataset=host, dataset_spelling=host, relationship=a, to=alias_datasets[a].name, name=a,
                               pairs=frozenset({(columns[a].identity, alias_datasets[a].primary_key[0])}),
                               forward=True)) for a in members]
        name = names("_".join(members))
        dataset = SlayerDataset(name="_joint", data_source=data_source, source="_joint").model_copy(update={
            "name": name, "source": name, "fields": fields, "primary_key": [key], "relationships": relationships})
        out.append(_Joint(members=members, column=column, dataset=dataset.with_joined_columns(
            {a: columns[a] for a in members}).with_alias_key(key)))
    return out


def joined_population(
    *, relation: JoinedRelation, name: str, alias_names: Callable[[str], str], lookup: OperandLookup,
    sibling: Callable[[str], bool], bundle: ResolvedSourceBundle, data_source: str,
    universe: Optional[Mapping[str, SlayerDataset]] = None,
    variables: Optional[Mapping[str, object]] = None, joints: Sequence[FrozenSet[str]] = (),
) -> JoinedPopulation:
    """``relation`` as the dataset ``name`` and its aliases' rows (each named by ``alias_names``), and the joint rows
    of each alias set of ``joints``, with their stages; ``lookup`` finds an operand, ``sibling`` tells a sibling stage
    from a stored dataset; ``unnest`` hops and alias edges read ``universe`` (default ``bundle``'s datasets);
    ``variables`` fill a condition's whole-``IN`` placeholder binding left."""
    universe = bundle.datasets_by_name if universe is None else universe
    builder = _Builder(relation=relation, name=name, lookup=lookup, sibling=sibling, bundle=bundle, universe=universe,
                       data_source=data_source)
    trees = _collect(builder, relation)
    operands = builder.operands
    aliases = list(operands)
    alias_datasets = {a: _alias_dataset(a, name=alias_names(a), operand=operands[a], data_source=data_source,
                                        edges=alias_edges(operand=operands[a], datasets_by_name=universe,
                                                          fields=[f.name for f in _readable(operands[a])]))
                      for a in aliases}
    joint = _joints(joints, aliases=aliases, operands=operands, columns=builder.columns, alias_datasets=alias_datasets,
                    taken=builder.taken, names=alias_names, host=name, data_source=data_source)
    host = _host_dataset(name=name, operands=operands, columns=builder.columns, alias_datasets=alias_datasets,
                         data_source=data_source, joints=joint)
    rows = [*alias_datasets.values(), *(j.dataset for j in joint)]
    binding = bundle.model_copy(update={"population": host, "referenced_datasets": [
        host, *rows, *(m for m in bundle.referenced_datasets if m.name != host.name)]})
    tree, _ = _bound_tree(trees, relation=relation, operands=operands, host=host, bundle=binding, keys=builder.keys,
                          variables=variables or {})
    host = host.with_repetition(_repetition(tree, relation=relation, operands=operands, columns=builder.columns))
    binding = binding.model_copy(update={"population": host, "referenced_datasets": [
        host, *(m for m in binding.referenced_datasets if m.name != host.name)]})
    carried = list({r.name: r for o in operands.values() for r in o.all_carried_rows}.values())
    staged = binding.model_copy(update={"referenced_datasets": [
        *binding.referenced_datasets, *(o for a, o in operands.items()
                                        if a not in builder.lists and binding.get_referenced_dataset(o.name) is None),
        *(r for r in carried if binding.get_referenced_dataset(r.name) is None)]})
    numbered = tuple((j.column, tuple(builder.columns[a].identity for a in j.members)) for j in joint)
    planned = [_planned(name=name, dataset=host, relation=PlannedJoinedRelation(tree=tree, joints=numbered),
                        reads=builder.reads, bundle=staged)]
    for alias, dataset in alias_datasets.items():
        held = builder.columns[alias]
        pairs = tuple((column, field) for field, column in held.fields.items())
        planned.append(_planned(name=dataset.name, dataset=dataset, reads=[name], bundle=staged,
                                relation=PlannedAliasRelation(source=name, alias=alias, columns=pairs,
                                                              identity=held.identity,
                                                              key=identity_token(held.fields))))
    for j in joint:
        held = tuple(builder.columns[a].identity for a in j.members)
        planned.append(_planned(name=j.dataset.name, dataset=j.dataset, reads=[name], bundle=staged,
                                relation=PlannedAliasRelation(
                                    source=name, alias="_".join(j.members), identity=j.column,
                                    columns=tuple((f.name, f.name) for f in j.dataset.fields[1:]),
                                    key=j.dataset.primary_key[0], present=held)))
    return JoinedPopulation(dataset=host, aliases=[*rows, *carried], planned=planned, reads=builder.reads)


_Collected = Tuple[JoinedTree, List[Tuple[RelationJoin, "JoinedOperand | _Collected"]]]


def _collect(builder: _Builder, relation: JoinedRelation) -> _Collected:
    first = builder.operand(dataset=relation.dataset, alias=relation.name)
    rights: List[Tuple[RelationJoin, JoinedOperand | _Collected]] = []
    for step in relation.joins:
        if step.relation is not None:
            rights.append((step, _collect(builder, step.relation)))
        elif step.unnest is not None:
            rights.append((step, builder.unnest(step)))
        else:
            assert step.dataset is not None
            rights.append((step, builder.operand(dataset=step.dataset, alias=step.name)))
    return JoinedTree(first=first), rights


def _bound_tree(collected: _Collected, *, relation: JoinedRelation, operands: Dict[str, SlayerDataset],
                host: SlayerDataset, bundle: ResolvedSourceBundle, keys: Mapping[int, str],
                variables: Mapping[str, object]) -> Tuple[JoinedTree, Dict[str, str]]:
    """The bound tree, and each ``using`` / ``natural`` key merged in it."""
    head, rights = collected
    left = _Side(aliases=[head.first.alias])
    steps: List[JoinedStep] = []
    for step, side in rights:
        if isinstance(side, JoinedOperand):
            right_tree, right = side, _Side(aliases=[side.alias])
        else:
            right_tree, merged = _bound_tree(side, relation=step.relation or relation, operands=operands, host=host,
                                             bundle=bundle, keys=keys, variables=variables)
            right = _Side(aliases=_aliases_of(right_tree), merged=merged)
        if step.unnest is not None:
            kind, text, merged = _unnest_condition(step, key=keys.get(id(step)))
        else:
            kind, text, merged = _condition(step, left=left, right=right, operands=operands)
        condition = None if text is None else _bind_condition(text, name=step.name, host=host, bundle=bundle,
                                                              variables=variables)
        steps.append(JoinedStep(type=kind, right=right_tree, condition=condition))
        left = _Side(aliases=[*left.aliases, *right.aliases], merged={**left.merged, **right.merged, **merged})
    return JoinedTree(first=head.first, steps=tuple(steps)), left.merged


def _condition(step: RelationJoin, *, left: _Side, right: _Side,
               operands: Dict[str, SlayerDataset]) -> Tuple[RelationJoinType, Optional[str], Dict[str, str]]:
    """A join's type and condition (Mode B text), and the keys it merges."""
    if step.on is not None or step.type == "cross":
        return step.type, step.on, {}
    text, merged = _equalities(step, left=left, right=right, operands=operands)
    if text is None and step.natural:
        # No shared field: an inner join is a product, an outer one keeps its unmatched rows.
        return ("cross", None, {}) if step.type == "inner" else (step.type, "1 = 1", {})
    return step.type, text, merged


def _unnest_condition(step: RelationJoin, *,
                      key: Optional[str]) -> Tuple[RelationJoinType, Optional[str], Dict[str, str]]:
    """An ``unnest`` join's type and condition: a relationship's key equalities and its ``on``; a list's ``on``."""
    if not key:
        return step.type, step.on, {}
    kind: RelationJoinType = "inner" if step.type == "cross" else step.type
    return kind, _AND.join(f"({p})" for p in (key, step.on) if p), {}


def _refuse_metrics(parsed: object, *, name: str, host: SlayerDataset) -> None:
    """An ``on`` naming an alias's metric is refused, naming it."""
    for node in walk_parsed(parsed):
        if not isinstance(node, DottedRef) or len(node.parts) != 2:
            continue
        alias = match_name(name=node.parts[0], declared=host.joined_aliases, quoted=node.quoted_at(0))
        if alias is None or match_name(name=node.parts[1], declared=host.joined_columns[alias].fields,
                                       quoted=node.quoted_at(1)) is None:
            raise JoinedRelationError(name=node.parts[1], detail=(
                f"`on` of join {name!r} reads {'.'.join(node.parts)!r}, no field of alias {node.parts[0]!r}; "
                f"a join condition reads fields, never a metric"))


def _bind_condition(text: str, *, name: str, host: SlayerDataset, bundle: ResolvedSourceBundle,
                    variables: Mapping[str, object]) -> ValueKey:
    parsed = parse_bound_expr(text, variables)
    _refuse_metrics(parsed, name=name, host=host)
    try:
        key = bind_expr(parsed, scope=DatasetScope(population=host, anchored=True, operands=True), bundle=bundle).value_key
    except JoinedRelationError:
        raise
    except SlayerError as exc:
        raise JoinedRelationError(name=name, detail=f"`on` does not read fields of its aliases: {exc}") from exc
    _check_condition(key, name=name)
    return key


def _host_dataset(*, name: str, operands: Dict[str, SlayerDataset], columns: Dict[str, JoinedColumns],
                  alias_datasets: Dict[str, SlayerDataset], data_source: str, joints: Sequence[_Joint]) -> SlayerDataset:
    """The joined relation as a dataset: each alias's fields and identity, and a to-one edge per alias to its rows
    and per alias set to its joint rows."""
    fields: List[DatasetField] = []
    relationships: List[DatasetRelationship] = []
    for alias, operand in operands.items():
        held = columns[alias]
        fields.extend(_plain_field(f, name=held.fields[f.name]).written_as(alias, f.written_name)
                      for f in _readable(operand))
        fields.append(_identity_field(held.identity).written_as(alias, identity_token(held.fields)))
        relationships.append(DatasetRelationship(
            to="_alias", from_columns=["_identity"], to_columns=["_identity"], join_type=JoinType.LEFT,
            cardinality=RelationshipCardinality.MANY_TO_ONE, trusted=True,
        ).model_copy(update={"to": alias_datasets[alias].name, "from_columns": [held.identity],
                             "to_columns": [identity_token(held.fields)], "name": alias}))
    for joint in joints:
        fields.append(_identity_field(joint.column))
        relationships.append(DatasetRelationship(
            to="_joint", from_columns=["_identity"], to_columns=["_identity"], join_type=JoinType.LEFT,
            cardinality=RelationshipCardinality.MANY_TO_ONE, trusted=True,
        ).model_copy(update={"to": joint.dataset.name, "from_columns": [joint.column],
                             "to_columns": list(joint.dataset.primary_key), "name": joint.column}))
    dataset = SlayerDataset(name="_joined", data_source=data_source, source="_joined")
    return dataset.model_copy(update={
        "name": name, "source": name, "fields": fields, "relationships": relationships,
    }).with_joined_columns(columns).with_joint_rows({frozenset(j.members): j.dataset.name for j in joints})


def _alias_dataset(alias: str, *, name: str, operand: SlayerDataset, data_source: str,
                   edges: Sequence[DatasetRelationship]) -> SlayerDataset:
    """One alias's distinct rows: its operand's fields as columns keyed by its identity, its metrics, and ``edges``
    (inherited, so a route back to the joined relation runs through the alias)."""
    readable = _readable(operand)
    fields = [_identity_field(identity_token(f.name for f in readable)),
              *(_plain_field(f, name=f.name).written_as(alias, f.written_name) for f in readable)]
    dataset = SlayerDataset(name="_alias", data_source=data_source, source="_alias")
    out = dataset.model_copy(update={
        "name": name, "source": name, "fields": fields, "primary_key": [fields[0].name], "metrics": list(operand.metrics),
        "aggregations": list(operand.aggregations), "relationships": list(edges),
        "default_time_dimension": operand.default_time_dimension,
    })
    # The aliases a stage operand carries, its rows carry: they hold each one's identity and fields.
    return out.with_spelling(alias).with_alias_key(fields[0].name).with_carried(
        aliases=operand.carried_aliases, rows=operand.carried_rows, fields=operand.carried_fields,
        shadowed=frozenset(), columns=operand.carried_columns)


def _planned(*, name: str, dataset: SlayerDataset, relation: PlannedJoinedRelation | PlannedAliasRelation,
             reads: List[str], bundle: ResolvedSourceBundle) -> PlannedQuery:
    schema = StageSchema(relation_name=name, fields=[
        StageField(name=f.name, sql_alias=f.name, datatype=f.datatype or DataType.OPAQUE, element_type=f.element_type,
                   hidden=True)
        for f in dataset.fields])
    return PlannedQuery(source_relation=name, stage_schema=schema, stage_reads=list(reads), stage_bundle=bundle,
                        relation=relation, grain=None)


class Carried(BaseModel):
    """What a raw-row stage carries from its host: the ``dimensions`` projecting it, the host's ``metrics``, and each
    joined alias's ``(alias, identity field, (stage field, field) pairs, rows template)``."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    dimensions: List[QueryDimension]
    metrics: List[DatasetMetric]
    aliases: List[Tuple[str, str, Tuple[Tuple[str, str], ...], InstanceOf[SlayerDataset]]]

    @property
    def names(self) -> List[str]:
        return [d.alias or "" for d in self.dimensions]


def _projected(anchor: str, field: str, *, alias: str) -> QueryDimension:
    """A hidden carried field: ``field`` of ``anchor`` projected as ``alias``."""
    return QueryDimension(field=f'"{anchor}"."{field}"', alias="_carried").model_copy(update={"alias": alias})


def carried_fields(host: SlayerDataset, *, public: Mapping[str, str], taken: Set[str],
                   bundle: ResolvedSourceBundle) -> Carried:
    """What a raw-row stage over ``host`` carries beside its columns (``taken`` their names; ``public`` maps each host
    column a stage column passes through to that column): each alias of a joined host (or of one it carries), its
    identity and fields; else the host's metrics and the fields they read."""
    dims: Dict[str, QueryDimension] = {}
    held: Dict[str, str] = {}
    aliases: List[Tuple[str, str, Tuple[Tuple[str, str], ...], SlayerDataset]] = []
    names = host.joined_aliases or host.carried_aliases
    rows_by_name = {r.name: r for r in host.carried_rows}

    def held_as(source: str, *, read: str, anchor: str) -> str:
        if source in public:
            return public[source]
        if source not in held:
            # A hidden column of its own, renamed past any output of that name.
            held[source] = free_name(source, taken=taken | set(dims))
            dims[held[source]] = _projected(anchor, read, alias=held[source])
        return held[source]

    for alias in names:
        edge = next(j for j in host.relationships if j.name == alias)
        template = bundle.datasets_by_name.get(edge.to) or rows_by_name.get(edge.to)
        assert template is not None, edge.to
        identity, pairs = _carried_columns(host, alias=alias, template=template, held_as=held_as)
        aliases.append((alias, identity, pairs, template))
    metrics = [] if host.joined_aliases else list(host.metrics)
    renames = {f.name: held_as(f.name, read=f.name, anchor=host.spelling) for f in (_readable(host) if metrics else [])}
    return Carried(dimensions=list(dims.values()), metrics=[_renamed(m, renames) for m in metrics], aliases=aliases)


def host_field(host: SlayerDataset, through: PassThrough) -> Optional[str]:
    """The column of ``host`` a pass-through stage output reads: its field, or a joined alias's field's own column."""
    if not through.path:
        return through.field
    if len(through.path) != 1 or through.path[0].name not in host.joined_aliases:
        return None
    return host.joined_columns[through.path[0].name].fields.get(through.field)


def _carried_columns(host: SlayerDataset, *, alias: str, template: SlayerDataset,
                     held_as: Callable[..., str]) -> Tuple[str, Tuple[Tuple[str, str], ...]]:
    """``alias``'s identity column and ``(column, field)`` pairs as a raw-row stage over ``host`` holds them."""
    if host.joined_aliases:
        cols = host.joined_columns[alias]
        pairs = tuple((held_as(cols.fields[f.name], read=cols.fields[f.name], anchor=host.spelling), f.name)
                      for f in _readable(template))
        return held_as(cols.identity, read=cols.identity, anchor=host.spelling), pairs
    held, read = host.carried_fields[alias]
    pairs = tuple((held_as(c, read=c, anchor=host.spelling), f) for c, f in read)
    return held_as(held, read=held, anchor=host.spelling), pairs


def free_name(name: str, *, taken: Set[str]) -> str:
    """``name``, suffixed until no name of ``taken`` is it."""
    out, n = name, 0
    while out in taken:
        n += 1
        out = f"{name}_{n}"
    return out


def _renamed(metric: DatasetMetric, renames: Mapping[str, str]) -> DatasetMetric:
    """``metric`` reading each field ``f`` its stage holds as column ``renames[f]``."""
    text = portable_text(metric.expression)
    if text is None or all(k == v for k, v in renames.items()):
        return metric
    tree = map_refs(parse_expr(text), lambda ref: ref.model_copy(update={"name": renames[ref.name]})
                    if isinstance(ref, Ref) and ref.name in renames else ref)
    return metric.model_copy(update={"expression": canonical_metric_text(tree)})


def carried_aliases(carried: Carried, *, relation: str, data_source: str) -> List[CarriedAlias]:
    """The aliases a raw-row stage ``relation`` carries, each with its rows over that stage."""
    return [CarriedAlias(alias=alias, identity=identity, fields=pairs, key=identity_token(f for _, f in pairs),
                         rows=_alias_dataset(alias, name=f"{relation}__{alias}", operand=template,
                                             data_source=data_source, edges=template.relationships))
            for alias, identity, pairs, template in carried.aliases]


def carried_stages(aliases: Sequence[CarriedAlias], *, relation: str, bundle: ResolvedSourceBundle) -> List[PlannedQuery]:
    """The planned stages of a raw-row stage's carried aliases' rows."""
    return [_planned(name=c.rows.name, dataset=c.rows, reads=[relation], bundle=bundle,
                     relation=PlannedAliasRelation(source=relation, alias=c.alias, columns=c.fields,
                                                   identity=c.identity, key=c.key))
            for c in aliases]
