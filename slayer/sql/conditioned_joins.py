"""A conditioned hop's join condition (sql/conditioned-joins): its condition read at the two aliases, the open-end bound
of an interval hop, and the native as-of join's match condition."""

from __future__ import annotations

from typing import Callable, List, Optional, Sequence, Tuple

from pydantic import BaseModel, ConfigDict
from sqlglot import exp
from sqlglot.expressions.core import Expression

from slayer.core.enums import DataType, TimeGranularity
from slayer.core.errors import MissingInstantError, RelationshipConditionError
from slayer.core.field_expression import running_form
from slayer.core.keys import AS_OF
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.names import match_name
from slayer.core.relationship_condition import IntervalHop, condition_reading
from slayer.core.relationship_walker import OrientedRelationship, edge_interval
from slayer.sql.dialects import SqlDialect
from slayer.sql.render.parse import parse_predicate

__all__ = [
    "CONDITIONED_HOP", "HopSide", "RenderedCondition", "bounded_condition", "conditioned_hops", "rendered_condition",
    "stamp_conditioned",
]

#: Meta key on a conditioned hop's ``ON``: ``(relationship label, keyless)``.
CONDITIONED_HOP = "slayer_conditioned_hop"

_TEMPORAL = (DataType.DATE, DataType.DATETIME, DataType.DATETIME_TZ)


class HopSide(BaseModel):
    """One dataset of a hop, at its alias, with how one of its fields is read there."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    dataset: SlayerDataset
    alias: str
    read: Callable[[DatasetField], Expression]


class RenderedCondition(BaseModel):
    """A hop's condition as SQL: its tree, whether it is a dialect entry, its interval hop and top-level conjuncts."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    tree: Expression
    native: bool
    interval: Optional[IntervalHop] = None
    #: The tree's top-level conjuncts, when they correspond one to one to the portable form's.
    conjuncts: Optional[List[Expression]] = None

    def instant(self) -> Optional[Expression]:
        """The interval hop's instant, as read at the hop's source."""
        lower = self._lower()
        if lower is None or self.interval is None:
            return None
        return (lower.this if self.interval.lower_instant_left else lower.expression).copy()

    def match(self) -> Optional[Expression]:
        """The lower test, the native as-of join's match condition."""
        lower = self._lower()
        return lower.copy() if lower is not None else None

    def _lower(self) -> Optional[Expression]:
        if self.interval is None or self.conjuncts is None:
            return None
        lower = self.conjuncts[self.interval.lower]
        return lower if isinstance(lower, (exp.GTE, exp.LTE)) else None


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


def rendered_condition(
    *, edge: OrientedRelationship, source: HopSide, target: HopSide, dialect: SqlDialect,
    carried: Optional[Expression],
) -> RenderedCondition:
    """``edge``'s condition with each field read at its side's alias and ``as_of()`` as ``carried``."""
    assert edge.condition is not None
    form = running_form(owner=f"Relationship {label(edge)!r}'s condition", expression=edge.condition,
                        dialect=dialect.ossie_token)
    declaring, declared_target = (source, target) if edge.forward else (target, source)
    qualifier = label(edge) if edge.name else declared_target.dataset.name
    tree = parse_predicate(sql=form.text, target_dialect=dialect)
    if not form.native:
        tree = _dated(tree, dialect=dialect, operand=_bound_type(edge, target=target.dataset))
    for column in list(tree.find_all(exp.Column)):  # NOSONAR(S7504) — materialised before in-place replace
        head = column.table
        if not head or (match_name(name=head, declared=[qualifier], quoted=False) is None
                        and match_name(name=head, declared=[edge.declaring_dataset], quoted=False) is not None):
            side = declaring
        elif match_name(name=head, declared=[qualifier], quoted=False) is not None:
            side = declared_target
        else:
            raise RelationshipConditionError(
                summary=f"relationship {label(edge)!r}: its condition reads {column.sql()!r}, qualified by neither "
                        f"{edge.declaring_dataset!r} nor {qualifier!r}")
        read = side.read(_side_field(side, column.name, edge=edge))
        if column is tree:
            tree = read
        else:
            column.replace(read)
    for call in list(tree.find_all(exp.Anonymous)):  # NOSONAR(S7504) — materialised before in-place replace
        if str(call.this).lower() == AS_OF:
            if carried is None:
                raise MissingInstantError(summary=f"relationship {label(edge)!r} reads as_of(), but its path carries "
                                                  f"no instant")
            call.replace(carried.copy())
    interval = None if form.native else edge_interval(edge=edge, target_dataset=target.dataset)
    conjuncts = _conjuncts(tree)
    matched = interval is not None and len(conjuncts) == _conjunct_count(edge)
    return RenderedCondition(tree=tree, native=form.native, interval=interval if matched else None,
                             conjuncts=conjuncts if matched else None)


def _bound_type(edge: OrientedRelationship, *, target: SlayerDataset) -> DataType:
    """The type of the range an interval hop's instant is compared with; a date otherwise."""
    interval = edge_interval(edge=edge, target_dataset=target)
    bound = target.get_field(interval.range_key.start) if interval is not None else None
    return bound.datatype if bound is not None and bound.datatype in _TEMPORAL else DataType.DATE


def _dated(tree: Expression, *, dialect: SqlDialect, operand: DataType) -> Expression:
    """``tree`` with each ``x ± INTERVAL 'n unit'`` as the dialect's date addition (a portable form's meaning)."""
    def lowered(node: Expression) -> Expression:
        if not isinstance(node, (exp.Add, exp.Sub)) or not isinstance(node.expression, exp.Interval):
            return node
        interval = node.expression
        try:
            unit = TimeGranularity(interval.text("unit").lower())
            count = int(interval.this.name)
        except ValueError:
            return node
        signed = -count if isinstance(node, exp.Sub) else count
        return dialect.build_date_add(expr=node.this, count=exp.Literal.number(signed), unit=unit, operand=operand)

    return tree.transform(lowered)


def _conjunct_count(edge: OrientedRelationship) -> int:
    reading = condition_reading(condition=edge.condition, declaring=edge.declaring_dataset,
                                qualifier=edge.name or (edge.to if edge.forward else edge.source_dataset))
    return len(reading.conjuncts) if reading is not None else -1


def bounded_condition(rendered: RenderedCondition, *, target: SlayerDataset, dialect: SqlDialect) -> Expression:
    """The condition with a guarded upper test on a date or timestamp range key compared with
    ``COALESCE(end, <greatest value>)``; anything else as written."""
    interval, conjuncts = rendered.interval, rendered.conjuncts
    if interval is None or conjuncts is None or not interval.guarded:
        return rendered.tree
    end = target.get_field(interval.range_key.end)
    if end is None or end.datatype not in _TEMPORAL:
        return rendered.tree
    guarded = conjuncts[interval.upper]
    test = _guarded_test(guarded)
    if test is None:
        return rendered.tree
    greatest = dialect.greatest_value(end.datatype)
    instant, bound = (test.this, test.expression) if interval.upper_instant_left else (test.expression, test.this)
    bounded = exp.Coalesce(this=bound.copy(), expressions=[greatest])
    pair = (instant.copy(), bounded) if interval.upper_instant_left else (bounded, instant.copy())
    rewritten = type(test)(this=pair[0], expression=pair[1])
    parts = [rewritten if i == interval.upper else c.copy() for i, c in enumerate(conjuncts)]
    return exp.and_(*(exp.Paren(this=p) if isinstance(p, exp.Or) else p for p in parts))


def _guarded_test(node: Expression) -> Optional[Expression]:
    """The comparison of ``(end IS NULL OR <comparison>)``."""
    while isinstance(node, exp.Paren):
        node = node.this
    if not isinstance(node, exp.Or):
        return None
    tests = [o for o in (node.this, node.expression) if not isinstance(o, exp.Is)]
    return tests[0] if len(tests) == 1 and isinstance(tests[0], (exp.LT, exp.LTE, exp.GT, exp.GTE)) else None


def stamp_conditioned(on: Expression, *, edge: OrientedRelationship, keyless: bool) -> Expression:
    """Mark ``on`` as a conditioned hop's join condition."""
    on.meta[CONDITIONED_HOP] = (label(edge), keyless)
    return on


def conditioned_hops(statement: Expression) -> Tuple[List[str], List[str]]:
    """The relationships ``statement`` joins by a condition, and those of them with no key pair."""
    stamps: Sequence[Tuple[str, bool]] = [n.meta[CONDITIONED_HOP] for n in statement.walk()
                                          if CONDITIONED_HOP in n.meta]
    return list(dict.fromkeys(s[0] for s in stamps)), list(dict.fromkeys(s[0] for s in stamps if s[1]))
