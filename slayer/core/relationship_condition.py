"""A relationship's condition: what it reads, the interval hop it may make, and its save-time checks (semantics 3.5).

A condition is read in its declared orientation: a bare name, or one qualified by the declaring dataset's name, reads
the declaring dataset (``source``); a name qualified by the relationship's name, else by its target's name, reads the
target. Analysis reads the portable form only.
"""

from __future__ import annotations

from functools import lru_cache
from typing import Any, Callable, Iterator, Literal, Mapping, Optional, Sequence

import sqlglot
from pydantic import BaseModel, ConfigDict
from sqlglot import exp
from sqlglot.errors import SqlglotError

from slayer.core.enums import DataType
from slayer.core.errors import AsOfOutsideConditionError, RelationshipConditionError
from slayer.core.field_expression import Expression, dialect_tokens, portable_text, token
from slayer.core.keys import AS_OF, BOOLEAN_RESULT_SCALARS, CLOCK_FUNCTIONS
from slayer.core.models import DatasetRelationship, SlayerDataset, relationship_label
from slayer.core.names import match_name
from slayer.core.range_keys import RangeKey, range_key_text
from slayer.core.syntax import (
    AggCall, Arith, BoolOp, Cast, Cmp, DottedRef, Literal as LiteralNode, Ref, ScalarCall, TemporalLiteral,
    TransformCall, UnaryOp, WindowCall, parse_expr, respell_references, walk_parsed,
)

__all__ = [
    "ConditionRef", "ConditionReading", "IntervalHop", "Side", "check_relationship_conditions", "condition_reading",
    "condition_over_aliases", "condition_problem", "respelled_condition", "condition_qualifier", "interval_hop", "refuse_stray_as_of", "relationship_problem",
]

#: The side of a relationship in its declared orientation: the declaring dataset, or its target.
Side = Literal["source", "target"]


class ConditionRef(BaseModel):
    """One name a condition reads: its side and the field name as written."""

    model_config = ConfigDict(frozen=True)

    side: Side
    field: str
    written: str


class ConditionReading(BaseModel):
    """A portable condition parsed in its declared orientation."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    parsed: Any = None
    conjuncts: tuple[Any, ...] = ()
    refs: tuple[ConditionRef, ...] = ()
    uses_as_of: bool = False
    #: Why the condition cannot be read as a row-level expression over its two datasets; ``None`` when it can.
    problem: Optional[str] = None


class IntervalHop(BaseModel):
    """A condition testing one value of the source row, its instant, for membership in a range key of the target."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    range_key: RangeKey
    instant: Any
    #: Positions of the lower and upper tests among the condition's top-level conjuncts.
    lower: int
    upper: int
    #: The upper test is guarded by ``end is null or``.
    guarded: bool
    #: The instant is the left operand of the lower and of the upper test.
    lower_instant_left: bool
    upper_instant_left: bool
    #: The end is by definition the next start of the same key.
    as_of_key: bool
    #: The instant reads no field of the source row and no ``as_of()``.
    constant: bool
    #: The condition is exactly the two tests.
    pure: bool


def condition_qualifier(relationship: DatasetRelationship) -> str:
    """The name a condition qualifies its target's fields with: the relationship's name, else its target's."""
    return relationship.name or relationship.to


def _flatten(node: Any) -> Iterator[Any]:
    if isinstance(node, BoolOp) and node.op == "and":
        for operand in node.operands:
            yield from _flatten(operand)
    else:
        yield node


def _side(ref: Ref | DottedRef, *, declaring: Optional[str], qualifier: str) -> ConditionRef | str:
    """The side and field ``ref`` reads, else why it reads neither dataset; with no ``declaring`` name known, any other
    qualifier reads the declaring dataset."""
    if isinstance(ref, Ref):
        return ConditionRef(side="source", field=ref.name, written=ref.name)
    written = ".".join(ref.parts)
    if len(ref.parts) > 2:
        return f"reads {written!r}, a path beyond its two datasets"
    head, quoted = ref.parts[0], ref.quoted_at(0)
    if match_name(name=head, declared=[qualifier], quoted=quoted) is not None:
        return ConditionRef(side="target", field=ref.parts[1], written=written)
    if declaring is None or match_name(name=head, declared=[declaring], quoted=quoted) is not None:
        return ConditionRef(side="source", field=ref.parts[1], written=written)
    return f"reads {written!r}, qualified by neither {declaring!r} nor {qualifier!r}"


def _row_level_problem(node: Any) -> Optional[str]:
    if isinstance(node, AggCall):
        return f"reads {node.agg}(…), an aggregate; a condition is row-level"
    if isinstance(node, WindowCall):
        name = getattr(node.function, "name", None) or getattr(node.function, "agg", "a window")
        return f"reads {name}(…) over (…), a window function; a condition is row-level"
    if isinstance(node, TransformCall):
        return f"reads {node.op}(…), a transform; a condition is row-level"
    return None


@lru_cache(maxsize=2048)
def _reading(text: str, declaring: Optional[str], qualifier: str) -> ConditionReading:
    try:
        parsed = parse_expr(text)
    except ValueError as exc:
        first = str(exc).splitlines()[0] if str(exc) else type(exc).__name__
        return ConditionReading(problem=f"does not parse: {first}")
    refs: list[ConditionRef] = []
    uses_as_of = False
    for node in walk_parsed(parsed):
        problem = _row_level_problem(node)
        if problem is not None:
            return ConditionReading(parsed=parsed, problem=problem)
        if isinstance(node, (Ref, DottedRef)):
            side = _side(node, declaring=declaring, qualifier=qualifier)
            if isinstance(side, str):
                return ConditionReading(parsed=parsed, problem=side)
            refs.append(side)
        elif isinstance(node, ScalarCall) and node.name == AS_OF:
            uses_as_of = True
    return ConditionReading(parsed=parsed, conjuncts=tuple(_flatten(parsed)), refs=tuple(dict.fromkeys(refs)),
                            uses_as_of=uses_as_of)


def condition_reading(*, condition: Expression | None, declaring: Optional[str], qualifier: str) -> ConditionReading | None:
    """``condition``'s portable form read in its declared orientation; ``None`` without one."""
    text = portable_text(condition)
    return None if text is None else _reading(text, declaring, qualifier)


# --------------------------------------------------------------------------- #
# The interval hop
# --------------------------------------------------------------------------- #
def _target_field(node: Any, *, declaring: Optional[str], qualifier: str) -> Optional[str]:
    if not isinstance(node, (Ref, DottedRef)):
        return None
    side = _side(node, declaring=declaring, qualifier=qualifier)
    return side.field if isinstance(side, ConditionRef) and side.side == "target" else None


def _reads_target(node: Any, *, declaring: Optional[str], qualifier: str) -> bool:
    return any(_target_field(n, declaring=declaring, qualifier=qualifier) is not None for n in walk_parsed(node))


class _Test(BaseModel):
    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    index: int
    instant: Any
    field: str
    instant_left: bool
    inclusive: bool = False
    guarded: bool = False


_FLIPPED = {">=": "<=", "<=": ">=", "<": ">", ">": "<"}


def _comparison(node: Any, *, ops: Mapping[str, bool], declaring: Optional[str], qualifier: str,
                ) -> Optional[tuple[Any, str, bool, bool]]:
    """``(instant, target field, instant on the left, inclusive)`` when ``node`` compares an instant reading no target
    field with a target field by one of ``ops`` (``op`` → inclusive, written with the instant on the left)."""
    if not isinstance(node, Cmp):
        return None
    for instant, other, op, left in ((node.left, node.right, node.op, True),
                                     (node.right, node.left, _FLIPPED.get(node.op), False)):
        field = _target_field(other, declaring=declaring, qualifier=qualifier)
        if op in ops and field is not None and not _reads_target(instant, declaring=declaring, qualifier=qualifier):
            return instant, field, left, ops[op]
    return None


def _is_null_test(node: Any, *, field: str, declaring: Optional[str], qualifier: str) -> bool:
    return (isinstance(node, Cmp) and node.op == "is" and isinstance(node.right, LiteralNode)
            and node.right.value is None and _target_field(node.left, declaring=declaring, qualifier=qualifier) == field)


@lru_cache(maxsize=2048)
def _tests(text: str, declaring: Optional[str], qualifier: str) -> tuple[tuple[_Test, ...], tuple[_Test, ...]]:
    """The condition's candidate lower and upper tests."""
    reading = _reading(text, declaring, qualifier)
    lowers: list[_Test] = []
    uppers: list[_Test] = []
    if reading.problem is not None:
        return (), ()
    for i, conjunct in enumerate(reading.conjuncts):
        lower = _comparison(conjunct, ops={">=": True}, declaring=declaring, qualifier=qualifier)
        if lower is not None:
            lowers.append(_Test(index=i, instant=lower[0], field=lower[1], instant_left=lower[2]))
        upper = _upper(conjunct, index=i, declaring=declaring, qualifier=qualifier)
        if upper is not None:
            uppers.append(upper)
    return tuple(lowers), tuple(uppers)


def _upper(node: Any, *, index: int, declaring: Optional[str], qualifier: str) -> Optional[_Test]:
    ops = {"<": False, "<=": True}
    found = _comparison(node, ops=ops, declaring=declaring, qualifier=qualifier)
    if found is not None:
        return _Test(index=index, instant=found[0], field=found[1], instant_left=found[2], inclusive=found[3])
    if not (isinstance(node, BoolOp) and node.op == "or" and len(node.operands) == 2):
        return None
    for guard, test in (node.operands, tuple(reversed(node.operands))):
        found = _comparison(test, ops=ops, declaring=declaring, qualifier=qualifier)
        if found is not None and _is_null_test(guard, field=found[1], declaring=declaring, qualifier=qualifier):
            return _Test(index=index, instant=found[0], field=found[1], instant_left=found[2], inclusive=found[3],
                         guarded=True)
    return None


def _same_field(written: str, declared: str) -> bool:
    return match_name(name=written, declared=[declared], quoted=False) is not None


def _reads_row(instant: Any) -> bool:
    return any(isinstance(n, (Ref, DottedRef)) or (isinstance(n, ScalarCall) and n.name == AS_OF)
               for n in walk_parsed(instant))


def interval_hop(
    *, condition: Expression | None, declaring: Optional[str], qualifier: str, target_keys: Sequence[str],
    target: SlayerDataset,
) -> Optional[IntervalHop]:
    """The interval hop ``condition`` makes onto ``target`` with pairs whose target fields are ``target_keys``, in its
    declared orientation; ``None`` when it makes none."""
    text = portable_text(condition)
    if text is None or not target.range_keys:
        return None
    lowers, uppers = _tests(text, declaring, qualifier)
    if not lowers or not uppers:
        return None
    covered = {k.casefold() for k in target_keys}
    for entry in target.range_keys:
        if not {k.casefold() for k in entry.key} <= covered:
            continue
        for lower in lowers:
            if not _same_field(lower.field, entry.start):
                continue
            for upper in uppers:
                if (upper.instant == lower.instant and _same_field(upper.field, entry.end)
                        and (entry.end_inclusive or not upper.inclusive)):
                    conjuncts = _reading(text, declaring, qualifier).conjuncts
                    return IntervalHop(
                        range_key=entry, instant=lower.instant, lower=lower.index, upper=upper.index,
                        guarded=upper.guarded, lower_instant_left=lower.instant_left,
                        upper_instant_left=upper.instant_left, as_of_key=target.as_of_key(entry),
                        constant=not _reads_row(lower.instant), pure=len(conjuncts) == 2)
    return None


# --------------------------------------------------------------------------- #
# Types
# --------------------------------------------------------------------------- #
FieldType = Callable[[ConditionRef], Optional[DataType]]

_CLOCK_TYPES = {"current_date": DataType.DATE, "now": DataType.DATETIME, "current_time": DataType.TIME}


def _value_type(node: Any, field_type: FieldType, *, declaring: str, qualifier: str) -> Optional[DataType]:
    """``node``'s type where it is known from its fields, clock functions and temporal literals; ``None`` otherwise."""
    if isinstance(node, (Ref, DottedRef)):
        side = _side(node, declaring=declaring, qualifier=qualifier)
        return field_type(side) if isinstance(side, ConditionRef) else None
    if isinstance(node, TemporalLiteral):
        return DataType.DATE if node.kind == "date" else DataType.DATETIME if node.kind == "timestamp" else None
    if isinstance(node, ScalarCall):
        if node.name in CLOCK_FUNCTIONS:
            return _CLOCK_TYPES.get(node.name)
        if node.name in ("date_add", "coalesce", "ifnull") and node.args:
            return _value_type(node.args[0], field_type, declaring=declaring, qualifier=qualifier)
        return DataType.BOOLEAN if node.name in BOOLEAN_RESULT_SCALARS else None
    if isinstance(node, Arith):
        return _value_type(node.left, field_type, declaring=declaring, qualifier=qualifier)
    if isinstance(node, (Cmp, BoolOp)) or (isinstance(node, UnaryOp) and node.op == "not"):
        return DataType.BOOLEAN
    if isinstance(node, LiteralNode) and isinstance(node.value, bool):
        return DataType.BOOLEAN
    if isinstance(node, Cast):
        return None
    return None


def _family(datatype: DataType) -> str:
    if datatype.is_numeric:
        return "number"
    if datatype.is_temporal:
        return "instant"
    return str(datatype)


def _comparable(a: Optional[DataType], b: Optional[DataType]) -> bool:
    return a is None or b is None or _family(a) == _family(b)


# --------------------------------------------------------------------------- #
# Checks
# --------------------------------------------------------------------------- #
def _dialect_entry_problem(dialect: str, text: str) -> Optional[str]:
    """Why a dialect entry is not row-level (an aggregate, a window, a subquery); text no parser reads is left to the
    database."""
    try:
        tree = sqlglot.parse_one(text, read=_sqlglot_name(dialect))
    except (SqlglotError, ValueError):
        return None
    if tree.find(exp.AggFunc) is not None:
        return "holds an aggregate"
    if tree.find(exp.Window) is not None:
        return "holds a window function"
    if tree.find(exp.Select, exp.Subquery) is not None:
        return "holds a subquery"
    return None


_SQLGLOT_NAMES = {"POSTGRESQL": "postgres", "SQLSERVER": "tsql", "MSSQL": "tsql", "MOTHERDUCK": "duckdb",
                  "MARIADB": "mysql", "REDSHIFT": "redshift"}


def _sqlglot_name(dialect: str) -> Optional[str]:
    name = token(dialect)
    mapped = _SQLGLOT_NAMES.get(name, name.lower())
    return mapped if mapped in sqlglot.Dialect.classes else None


def relationship_problem(
    *, relationship: DatasetRelationship, dataset: SlayerDataset, target: Optional[SlayerDataset],
) -> Optional[str]:
    """Why ``relationship`` (declared on ``dataset``, reaching ``target`` when known) has a condition that fails its
    checks; ``None`` when it passes."""
    return condition_problem(condition=relationship.condition, name=relationship.name, to=relationship.to,
                             dataset=dataset, target=target)


def condition_problem(
    *, condition: Expression | None, name: Optional[str], to: str, dataset: SlayerDataset,
    target: Optional[SlayerDataset],
) -> Optional[str]:
    """Why the condition of the relationship ``name`` (declared on ``dataset`` to ``to``) fails its checks."""
    if condition is None:
        return None
    if to == dataset.name and name is None:
        return "is a self-relationship with a condition and no name; give the relationship a name its condition " \
               "qualifies the other row's fields with"
    for dialect in dict.fromkeys(dialect_tokens(condition)):
        entries = [e for e in condition.nonportable_dialects or [] if token(e.dialect) == token(dialect)] \
            if not isinstance(condition, str) else []
        for entry in entries:
            problem = _dialect_entry_problem(dialect, entry.expression)
            if problem is not None:
                return f"has a {token(dialect)} entry that {problem}; a condition is row-level"
    qualifier = name or to
    reading = condition_reading(condition=condition, declaring=dataset.name, qualifier=qualifier)
    if reading is None:
        return None
    if reading.problem is not None:
        return f"condition {reading.problem}"
    sides = {"source": dataset, "target": target}

    def field_type(ref: ConditionRef) -> Optional[DataType]:
        owner = sides[ref.side]
        field = owner.get_field(_declared(ref.field, owner)) if owner is not None else None
        return field.datatype if field is not None else None

    for ref in reading.refs:
        owner = sides[ref.side]
        if owner is not None and owner.get_field(_declared(ref.field, owner)) is None:
            return f"condition reads {ref.written!r}, no field of {owner.name!r}"
    if _value_type(reading.parsed, field_type, declaring=dataset.name, qualifier=qualifier) is not DataType.BOOLEAN \
            and not _maybe_boolean(reading.parsed, field_type, declaring=dataset.name, qualifier=qualifier):
        return "condition is not boolean"
    if target is not None:
        return _instant_problem(condition=condition, qualifier=qualifier, dataset=dataset, target=target,
                                field_type=field_type)
    return None


def _maybe_boolean(node: Any, field_type: FieldType, *, declaring: str, qualifier: str) -> bool:
    """A value whose type is unknown may be boolean (a field of an absent target)."""
    if isinstance(node, (Ref, DottedRef)):
        side = _side(node, declaring=declaring, qualifier=qualifier)
        return isinstance(side, ConditionRef) and field_type(side) in (None, DataType.BOOLEAN)
    return False


def _instant_problem(*, condition: Expression, qualifier: str, dataset: SlayerDataset, target: SlayerDataset,
                     field_type: FieldType) -> Optional[str]:
    """Why a condition's instant cannot be compared with the range key it tests."""
    text = portable_text(condition)
    assert text is not None
    lowers, uppers = _tests(text, dataset.name, qualifier)
    for test in (*lowers, *uppers):
        bound = next((e for e in target.range_keys if _same_field(test.field, e.start) or _same_field(test.field, e.end)),
                     None)
        if bound is None:
            continue
        bound_field = target.get_field(_declared(test.field, target))
        instant_type = _value_type(test.instant, field_type, declaring=dataset.name, qualifier=qualifier)
        if bound_field is not None and not _comparable(instant_type, bound_field.datatype):
            written = next((r.written for n in walk_parsed(test.instant) if isinstance(n, (Ref, DottedRef))
                            for r in [_side(n, declaring=dataset.name, qualifier=qualifier)]
                            if isinstance(r, ConditionRef)), "the instant")
            return (f"condition compares {written!r} ({instant_type}) with {test.field!r} ({bound_field.datatype}) of "
                    f"{target.name!r}'s {range_key_text(bound)}, which cannot be compared")
    return None


def _declared(name: str, dataset: SlayerDataset) -> str:
    return match_name(name=name, declared=[f.name for f in dataset.fields], quoted=False) or name


def check_relationship_conditions(dataset: SlayerDataset, *, peers: Mapping[str, SlayerDataset]) -> None:
    """Refuse a relationship of ``dataset`` whose condition fails its checks, its target's side where the target is in
    ``peers`` (or is ``dataset``)."""
    for relationship in dataset.relationships:
        target = dataset if relationship.to == dataset.name else peers.get(relationship.to)
        problem = relationship_problem(relationship=relationship, dataset=dataset, target=target)
        if problem is not None:
            raise RelationshipConditionError(
                summary=f"dataset {dataset.name!r}: {relationship_label(to=relationship.to, name=relationship.name)} "
                        f"{problem}")


def condition_over_aliases(*, condition: Expression | None, declaring: str, qualifier: str, source: str,
                           target: str) -> Optional[str]:
    """The portable condition with each field qualified by its side's alias: ``source`` for the declaring dataset,
    ``target`` for the other; ``None`` without a portable form."""
    text = portable_text(condition)
    if text is None:
        return None

    def respell(node: Any) -> Optional[DottedRef]:
        if not isinstance(node, (Ref, DottedRef)):
            return None
        side = _side(node, declaring=declaring, qualifier=qualifier)
        if not isinstance(side, ConditionRef):
            return None
        alias = source if side.side == "source" else target
        return DottedRef(parts=(alias, side.field), quoted=True, quoted_parts=(True, True))

    return respell_references(text, respell=respell)


def respelled_condition(*, condition: Expression | None, declaring: str, qualifier: str,
                        respell: Callable[[ConditionRef], Optional[Ref | DottedRef]]) -> Optional[str]:
    """The portable condition with each reference ``respell`` maps; ``None`` without a portable form, or when
    ``respell`` maps a reference to ``None``."""
    text = portable_text(condition)
    if text is None:
        return None
    missing: list[ConditionRef] = []

    def each(node: Any) -> Optional[Ref | DottedRef]:
        if not isinstance(node, (Ref, DottedRef)):
            return None
        side = _side(node, declaring=declaring, qualifier=qualifier)
        if not isinstance(side, ConditionRef):
            return None
        new = respell(side)
        if new is None:
            missing.append(side)
        return new

    out = respell_references(text, respell=each)
    return None if missing else out


def _calls_as_of(text: str) -> bool:
    try:
        parsed = parse_expr(text)
    except ValueError:
        return False
    return any(isinstance(n, ScalarCall) and n.name == AS_OF for n in walk_parsed(parsed))


def refuse_stray_as_of(dataset: SlayerDataset) -> None:
    """Refuse ``as_of()`` in ``dataset``'s field expressions, metrics and filters."""
    owners = [*((f"field {f.name!r}", portable_text(f.expression)) for f in dataset.fields),
              *((f"metric {m.name!r}", portable_text(m.expression)) for m in dataset.metrics),
              *((f"filter {text!r}", text) for text in dataset.filters)]
    for owner, text in owners:
        if text is not None and AS_OF in text.lower() and _calls_as_of(text):
            raise AsOfOutsideConditionError(
                summary=f"dataset {dataset.name!r}: {owner} reads as_of(), which is valid only in a relationship's "
                        f"condition",
                suggestion="read a field of the row instead")
