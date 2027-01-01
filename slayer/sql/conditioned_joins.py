"""A conditioned hop's join condition (sql/conditioned-joins): its condition, resolved to the datasource's SQL, read at
the two aliases; the open-end bound of an interval hop; and the native as-of join's match condition."""

from __future__ import annotations

from typing import Callable, List, Optional, Sequence, Tuple

from pydantic import BaseModel, ConfigDict, InstanceOf
from sqlglot import exp
from sqlglot.expressions.core import Expr, Expression

from slayer.core.enums import DataType
from slayer.core.errors import MissingInstantError, RelationshipConditionError, index_beyond_instant
from slayer.core.field_expression import running_form
from slayer.core.keys import AS_OF
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.names import match_name
from slayer.core.relationship_condition import (
    IntervalHop, condition_reading, later_starts_not_null, pairs_are_key, resolve_condition,
)
from slayer.core.relationship_walker import OrientedRelationship, edge_interval
from slayer.sql.dialects import SqlDialect
from slayer.sql.render.clock import with_zone_clock
from slayer.sql.render.parse import parse_predicate

__all__ = [
    "CONDITIONED_HOP", "HopSide", "RenderedCondition", "bounded_condition", "conditioned_hops", "native_on",
    "rendered_condition", "stamp_conditioned",
]

#: Meta key on a conditioned hop's ``ON``: ``(relationship label, keyless)``.
CONDITIONED_HOP = "slayer_conditioned_hop"

_TEMPORAL = (DataType.DATE, DataType.DATETIME, DataType.DATETIME_TZ)


class HopSide(BaseModel):
    """One dataset of a hop, at its alias, with how one of its fields is read there."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    dataset: InstanceOf[SlayerDataset]
    alias: str
    read: Callable[[DatasetField], Expression]


class RenderedCondition(BaseModel):
    """A hop's condition as SQL: its tree, whether it is a dialect entry, its interval hop, its top-level conjuncts,
    its instant and the start fields the instant is tested against."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    tree: Expression
    native: bool
    #: The interval hop, when the tree's top-level conjuncts correspond one to one to the portable form's.
    interval: Optional[IntervalHop] = None
    conjuncts: Optional[List[Expression]] = None
    instant_trees: Optional[List[Expression]] = None
    start_trees: Optional[List[Expression]] = None

    def instant(self) -> Optional[List[Expression]]:
        """The interval hop's instant, each value as read at the hop's source."""
        return None if self.instant_trees is None else [t.copy() for t in self.instant_trees]


def native_on(rendered: RenderedCondition, *, pairs: Sequence[Expression], target_keys: Sequence[str],
              target: SlayerDataset, dialect: SqlDialect) -> Optional[tuple[Sequence[Expression], Expr]]:
    """The native as-of join's equalities and match condition for a guarded interval whose instant has as many values
    as the bounds have fields and whose pairs, named ``target_keys`` on the target, are exactly its key; ``None`` for
    any other condition, and for a point the database cannot match."""
    interval = rendered.interval
    if interval is None or not interval.guarded or not interval.whole:
        return None  # an unguarded upper test matches no open range: only the generic join keeps it
    if not pairs_are_key(interval, target_keys=target_keys, target=target):
        return None  # a further pair narrows the candidates: the latest start among them may be ended by another
    if len(interval.instant) == 1:
        match = _scalar_match(rendered=rendered, target=target, dialect=dialect)
        return None if match is None else (pairs, match)
    if not later_starts_not_null(interval, target=target):
        return None  # a NULL later start ends the row before it generically, and natively ends nothing
    instant, start = rendered.instant(), rendered.start_trees
    on = None if instant is None or start is None else dialect.asof_point_on(pairs=pairs, instant=instant, start=start)
    return None if on is None else ((), on)


def _scalar_match(rendered: RenderedCondition, *, target: SlayerDataset, dialect: SqlDialect) -> Optional[Expression]:
    """A one-value interval's lower test, its instant NULL at a date or timestamp end's greatest value, which no open
    range holds."""
    interval, conjuncts = rendered.interval, rendered.conjuncts
    assert interval is not None and conjuncts is not None
    lower = conjuncts[interval.lower]
    if not isinstance(lower, (exp.GTE, exp.LTE)):
        return None
    out = lower.copy()
    end = target.get_field(interval.end_fields[0])
    datatype = end.datatype if end is not None else None
    if datatype is not None and datatype in _TEMPORAL:
        side = "this" if interval.lower_instant_left else "expression"
        instant = out.args[side]
        out.set(side, exp.Case(ifs=[exp.If(this=exp.EQ(this=instant.copy(), expression=dialect.greatest_value(datatype)),
                                           true=exp.Null())], default=instant.copy()))
    return out


def label(edge: OrientedRelationship) -> str:
    return edge.name or (edge.to if edge.forward else edge.source_dataset)


def _conjuncts(node: Expression) -> List[Expression]:
    while isinstance(node, exp.Paren) and isinstance(node.this, exp.And):
        node = node.this
    if isinstance(node, exp.And):
        return [*_conjuncts(node.this), *_conjuncts(node.expression)]
    return [node]


def _side_field(side: HopSide, name: str, *, edge: OrientedRelationship) -> DatasetField:
    found = match_name(name=name, declared=[f.name for f in side.dataset.fields], quoted=False)
    field = side.dataset.get_field(found) if found is not None else None
    if field is None:
        raise RelationshipConditionError(
            summary=f"relationship {label(edge)!r}: its condition reads {name!r}, no field of {side.dataset.name!r}")
    return field


def _column_side(column: exp.Column, *, edge: OrientedRelationship, declaring: HopSide, declared_target: HopSide,
                 qualifier: str) -> HopSide:
    """The side ``column`` reads: unqualified or qualified by the declaring dataset, else the target's token."""
    head = column.table
    if head and match_name(name=head, declared=[qualifier], quoted=False) is not None:
        return declared_target
    if not head or match_name(name=head, declared=[edge.declaring_dataset], quoted=False) is not None:
        return declaring
    raise RelationshipConditionError(
        summary=f"relationship {label(edge)!r}: its condition reads {column.sql()!r}, qualified by neither "
                f"{edge.declaring_dataset!r} nor {qualifier!r}")


def _replaced(tree: Expression, node: Expression, by: Expression) -> Expression:
    if node is tree:
        return by
    node.replace(by)
    return tree


def _written_index(call: exp.Anonymous) -> int:
    """The index ``call``, an ``as_of(n)``, reads: 1 when it writes none, 0 when it writes no integer."""
    if not call.expressions:
        return 1
    written = call.expressions[0]
    return int(written.this) if isinstance(written, exp.Literal) and written.is_int else 0


def _carried_value(call: exp.Anonymous, *, edge: OrientedRelationship,
                   carried: Optional[Sequence[Expression]]) -> Expression:
    """The value of the ``carried`` instant ``call``, an ``as_of(n)``, reads."""
    if carried is None:
        raise MissingInstantError(summary=f"relationship {label(edge)!r} reads as_of(), but its path carries "
                                          f"no instant")
    index = _written_index(call)
    if not 1 <= index <= len(carried):
        raise index_beyond_instant(relationship=label(edge), index=index, values=len(carried))
    return carried[index - 1].copy()


def _read(text: str, *, edge: OrientedRelationship, source: HopSide, target: HopSide, dialect: SqlDialect,
          carried: Optional[Sequence[Expression]]) -> Expression:
    """Native condition ``text`` with its clock read in the stage's zone, each field read at its side's alias and
    each ``as_of(n)`` as the n-th value of ``carried``."""
    declaring, declared_target = (source, target) if edge.forward else (target, source)
    qualifier = label(edge) if edge.name else declared_target.dataset.name
    tree = with_zone_clock(parse_predicate(sql=text, target_dialect=dialect), dialect=dialect)
    for column in list(tree.find_all(exp.Column)):  # NOSONAR(S7504) — materialised before in-place replace
        side = _column_side(column, edge=edge, declaring=declaring, declared_target=declared_target,
                            qualifier=qualifier)
        tree = _replaced(tree=tree, node=column, by=side.read(_side_field(side=side, name=column.name, edge=edge)))
    for call in [c for c in tree.find_all(exp.Anonymous) if str(c.this).lower() == AS_OF]:
        tree = _replaced(tree=tree, node=call, by=_carried_value(call=call, edge=edge, carried=carried))
    return tree


def rendered_condition(
    *, edge: OrientedRelationship, source: HopSide, target: HopSide, dialect: SqlDialect,
    carried: Optional[Sequence[Expression]],
) -> RenderedCondition:
    """``edge``'s condition as resolved for the datasource, each field read at its side's alias and each ``as_of(n)``
    as the n-th value of ``carried``; a condition that cannot run there is refused."""
    condition = edge.condition
    assert condition is not None
    edge = _resolved(edge, source=source, target=target, dialect=dialect)
    if edge.condition_error is not None:
        raise edge.condition_error
    assert edge.native_condition is not None
    native = running_form(owner=f"Relationship {label(edge)!r}'s condition", expression=condition,
                          dialect=dialect.ossie_token).native

    def read(text: str) -> Expression:
        return _read(text, edge=edge, source=source, target=target, dialect=dialect, carried=carried)

    tree = read(edge.native_condition)
    instant = [read(value) for value in edge.native_instant] if edge.native_instant is not None else None
    interval = None if native else edge_interval(edge=edge, target_dataset=target.dataset)
    conjuncts = _conjuncts(tree)
    matched = interval is not None and len(conjuncts) == _conjunct_count(edge)
    start = None if interval is None else [
        target.read(_side_field(side=target, name=name, edge=edge)) for name in interval.start_fields]
    return RenderedCondition(tree=tree, native=native, interval=interval if matched else None,
                             conjuncts=conjuncts if matched else None, instant_trees=instant, start_trees=start)


def _resolved(edge: OrientedRelationship, *, source: HopSide, target: HopSide,
              dialect: SqlDialect) -> OrientedRelationship:
    """``edge`` with its condition resolved for the datasource: as its dataset was, else by the statement's resolver."""
    if edge.native_condition is not None or edge.condition_error is not None:
        return edge
    declaring, declared_target = (source, target) if edge.forward else (target, source)
    pairs = edge.column_pairs if edge.forward else [(b, a) for a, b in edge.column_pairs]
    relationship = DatasetRelationship(
        to=declared_target.dataset.name, from_columns=[a for a, _ in pairs], to_columns=[b for _, b in pairs],
        condition=edge.condition, name=edge.name, trusted=edge.trusted)
    resolved = resolve_condition(relationship, declaring=declaring.dataset, target=declared_target.dataset)
    if resolved is None:
        raise RelationshipConditionError(
            summary=f"relationship {label(edge)!r}: its condition was not resolved for {dialect.database_name}")
    return edge.model_copy(update={"native_condition": resolved.native_condition,
                                   "native_instant": resolved.native_instant,
                                   "condition_error": resolved.condition_error})


def _conjunct_count(edge: OrientedRelationship) -> int:
    reading = condition_reading(condition=edge.condition, declaring=edge.declaring_dataset,
                                qualifier=edge.name or (edge.to if edge.forward else edge.source_dataset))
    return len(reading.conjuncts) if reading is not None else -1


def _reads(node: Expression, alias: str) -> bool:
    return (isinstance(node, exp.Column) and node.table == alias) or any(
        c.table == alias for c in node.find_all(exp.Column))


def bounded_condition(rendered: RenderedCondition, *, target: SlayerDataset, alias: str,
                      dialect: SqlDialect) -> Expr:
    """The condition with a guarded one-value upper test on a date or timestamp range key compared with
    ``COALESCE(end, <greatest value>)``, a test of several values with each value after the first tested for NULL;
    anything else as written."""
    interval, conjuncts = rendered.interval, rendered.conjuncts
    if interval is not None and len(interval.instant) > 1:
        return _present_condition(rendered)
    if interval is None or conjuncts is None or not interval.guarded:
        return rendered.tree
    end = target.get_field(interval.end_fields[0])
    datatype = end.datatype if end is not None else None
    if datatype is None or datatype not in _TEMPORAL:
        return rendered.tree
    test = _guarded_test(conjuncts[interval.upper])
    if test is None:
        return rendered.tree
    left, right = _reads(test.this, alias), _reads(test.expression, alias)
    if left == right:
        return rendered.tree
    bound = test.this if left else test.expression
    assert end is not None
    bounded = _coalesced(bound, greatest=dialect.greatest_value(datatype), alias=alias, computed=not end.is_base)
    rewritten = type(test)(this=bounded if left else test.this.copy(),
                           expression=test.expression.copy() if left else bounded)
    parts = [rewritten if i == interval.upper else c.copy() for i, c in enumerate(conjuncts)]
    return exp.and_(*(exp.Paren(this=p) if isinstance(p, exp.Or) else p for p in parts))


def _present_condition(rendered: RenderedCondition) -> Expr:
    """The condition as written, with each value of its instant after the first tested for NULL."""
    present = [exp.Not(this=exp.Is(this=value, expression=exp.Null())) for value in (rendered.instant() or [])[1:]]
    return exp.and_(*(exp.Paren(this=p) if isinstance(p, exp.Or) else p for p in _conjuncts(rendered.tree)), *present)


def _coalesced(bound: Expression, *, greatest: Expr, alias: str, computed: bool) -> Expression:
    """``bound``, the end's read, as ``COALESCE(end, greatest)``: a ``computed`` end whole, else its column of
    ``alias`` inside any read conversion."""
    out = bound.copy()
    end = out if computed or isinstance(out, exp.Column) else next(
        c for c in out.find_all(exp.Column) if c.table == alias)
    return _replaced(tree=out, node=end, by=exp.Coalesce(this=end.copy(), expressions=[greatest]))


def _guarded_test(node: Expression) -> Optional[Expression]:
    """The comparison of ``(end IS NULL OR <comparison>)``."""
    while isinstance(node, exp.Paren):
        node = node.this
    if not isinstance(node, exp.Or):
        return None
    tests = [o for o in (node.this, node.expression) if not isinstance(o, exp.Is)]
    return tests[0] if len(tests) == 1 and isinstance(tests[0], (exp.LT, exp.LTE, exp.GT, exp.GTE)) else None


def stamp_conditioned(on: Expr, *, edge: OrientedRelationship, keyless: bool) -> Expr:
    """Mark ``on`` as a conditioned hop's join condition."""
    on.meta[CONDITIONED_HOP] = (label(edge), keyless)
    return on


def conditioned_hops(statement: Expression) -> Tuple[List[str], List[str]]:
    """The relationships ``statement`` joins by a condition, and those of them with no key pair."""
    stamps: Sequence[Tuple[str, bool]] = [n.meta[CONDITIONED_HOP] for n in statement.walk()
                                          if CONDITIONED_HOP in n.meta]
    return list(dict.fromkeys(s[0] for s in stamps)), list(dict.fromkeys(s[0] for s in stamps if s[1]))
