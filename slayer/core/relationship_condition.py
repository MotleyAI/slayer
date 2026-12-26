"""A relationship's condition: what it reads, the interval hop it may make, and its save-time checks (semantics 3.5).

A condition is read in its declared orientation: a bare name, or one qualified by the declaring dataset's name, reads
the declaring dataset (``source``); a name qualified by the relationship's name, else by its target's name, reads the
target. Analysis reads the portable form only.
"""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from functools import lru_cache
from collections.abc import Generator
from typing import Any, Callable, Iterator, Literal, Mapping, Optional, Sequence

import sqlglot
from pydantic import BaseModel, ConfigDict
from sqlglot import exp
from sqlglot.errors import SqlglotError

from slayer.core.errors import AmbiguousReferenceError, AsOfOutsideConditionError
from slayer.core.field_expression import Expression, portable_text, token
from slayer.core.keys import AS_OF, CLOCK_FUNCTIONS
from slayer.core.models import DatasetRelationship, SlayerDataset
from slayer.core.names import match_name
from slayer.core.range_keys import RangeKey
from slayer.core.syntax import (
    AsOf, AggCall, BoolOp, Cmp, DottedRef, Literal as LiteralNode, Ref, ScalarCall, TransformCall, WindowCall,
    map_refs, parse_expr, respell_references, walk_parsed,
)

__all__ = [
    "ConditionRef", "ConditionReading", "IntervalHop", "Side", "condition_reading",
    "ConditionResolver", "condition_binding", "condition_over_aliases", "condition_resolver", "resolve_condition", "condition_problem", "in_condition_binding", "respelled_condition", "condition_qualifier", "interval_hop", "refuse_stray_as_of", "relationship_problem",
]

#: The side of a relationship in its declared orientation: the declaring dataset, or its target.
Side = Literal["source", "target"]

_BINDING: ContextVar[bool] = ContextVar("slayer_condition_binding", default=False)


@contextmanager
def condition_binding() -> Generator[None]:
    """Inside the block a condition is bound: ``as_of()`` binds, and its own hop needs no instant."""
    token = _BINDING.set(True)
    try:
        yield
    finally:
        _BINDING.reset(token)


def in_condition_binding() -> bool:
    return _BINDING.get()


#: Resolves a relationship's condition for the datasource a statement renders on: ``(relationship, declaring
#: dataset, target dataset)`` to the relationship carrying its native condition or the error refusing it.
ConditionResolver = Callable[[DatasetRelationship, SlayerDataset, SlayerDataset], DatasetRelationship]
_RESOLVER: ContextVar[Optional[ConditionResolver]] = ContextVar("slayer_condition_resolver", default=None)


@contextmanager
def condition_resolver(resolve: ConditionResolver) -> Generator[None]:
    """Inside the block, a condition not resolved with its dataset is resolved by ``resolve``."""
    token = _RESOLVER.set(resolve)
    try:
        yield
    finally:
        _RESOLVER.reset(token)


def resolve_condition(
    relationship: DatasetRelationship, *, declaring: SlayerDataset, target: SlayerDataset,
) -> Optional[DatasetRelationship]:
    """``relationship`` resolved by the block's resolver; ``None`` outside one."""
    resolve = _RESOLVER.get()
    return resolve(relationship, declaring, target) if resolve is not None else None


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
    #: The clock functions the condition calls.
    clock: frozenset[str] = frozenset()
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
    if len(ref.parts) != 2:
        return f"reads {written!r}, a path beyond its two datasets"
    (head, leaf), quoted = ref.parts, ref.quoted_at(0)
    if match_name(name=head, declared=[qualifier], quoted=quoted) is not None:
        return ConditionRef(side="target", field=leaf, written=written)
    if declaring is None or match_name(name=head, declared=[declaring], quoted=quoted) is not None:
        return ConditionRef(side="source", field=leaf, written=written)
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
    clock: set[str] = set()
    for node in walk_parsed(parsed):
        problem = _row_level_problem(node)
        if problem is not None:
            return ConditionReading(parsed=parsed, problem=problem)
        if isinstance(node, (Ref, DottedRef)):
            side = _side(node, declaring=declaring, qualifier=qualifier)
            if isinstance(side, str):
                return ConditionReading(parsed=parsed, problem=side)
            refs.append(side)
        elif isinstance(node, AsOf):
            uses_as_of = True
        elif isinstance(node, ScalarCall) and node.name in CLOCK_FUNCTIONS:
            clock.add(node.name)
    return ConditionReading(parsed=parsed, conjuncts=tuple(_flatten(parsed)), refs=tuple(dict.fromkeys(refs)),
                            uses_as_of=uses_as_of, clock=frozenset(clock))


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
    #: ``instant`` with each read of the source row spelled one way, so two spellings of one value compare equal.
    canonical: Any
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
                                     (node.right, node.left, _FLIPPED.get(node.op, ""), False)):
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
            lowers.append(_Test(index=i, instant=lower[0], field=lower[1], instant_left=lower[2],
                                canonical=_canonical(lower[0], declaring=declaring, qualifier=qualifier)))
        upper = _upper(conjunct, index=i, declaring=declaring, qualifier=qualifier)
        if upper is not None:
            uppers.append(upper)
    return tuple(lowers), tuple(uppers)


def _upper(node: Any, *, index: int, declaring: Optional[str], qualifier: str) -> Optional[_Test]:
    ops = {"<": False, "<=": True}
    found = _comparison(node, ops=ops, declaring=declaring, qualifier=qualifier)
    if found is not None:
        return _Test(index=index, instant=found[0], field=found[1], instant_left=found[2], inclusive=found[3],
                     canonical=_canonical(found[0], declaring=declaring, qualifier=qualifier))
    if not (isinstance(node, BoolOp) and node.op == "or" and len(node.operands) == 2):
        return None
    for guard, test in (node.operands, tuple(reversed(node.operands))):
        found = _comparison(test, ops=ops, declaring=declaring, qualifier=qualifier)
        if found is not None and _is_null_test(guard, field=found[1], declaring=declaring, qualifier=qualifier):
            return _Test(index=index, instant=found[0], field=found[1], instant_left=found[2], inclusive=found[3],
                         guarded=True, canonical=_canonical(found[0], declaring=declaring, qualifier=qualifier))
    return None


def _canonical(instant: Any, *, declaring: Optional[str], qualifier: str) -> Any:
    """``instant`` with each source-row read a bare name, case-folded unless quoted."""
    def spelled(ref: Ref | DottedRef) -> Any:
        side = _side(ref, declaring=declaring, qualifier=qualifier)
        if not isinstance(side, ConditionRef) or side.side != "source":
            return ref
        quoted = ref.quoted if isinstance(ref, Ref) else ref.quoted_at(1)
        return Ref(name=side.field if quoted else side.field.casefold(), quoted=quoted)
    return map_refs(instant, spelled)


def _field_of(written: str, fields: Sequence[str]) -> Optional[str]:
    """The field of ``fields`` that ``written`` names; ``None`` when none or several do."""
    try:
        return match_name(name=written, declared=fields, quoted=False)
    except AmbiguousReferenceError:
        return None


def _same_field(written: str, declared: str, fields: Sequence[str]) -> bool:
    found = _field_of(written, fields)
    return found is not None and found == _field_of(declared, fields)


def _reads_row(instant: Any) -> bool:
    return any(isinstance(n, (Ref, DottedRef, AsOf))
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
    fields = [f.name for f in target.fields]
    covered = {_field_of(k, fields) for k in target_keys} - {None}
    for entry in target.range_keys:
        if not {_field_of(k, fields) for k in entry.key} <= covered:
            continue
        matched = next(((lo, up) for lo in lowers if _same_field(lo.field, entry.start, fields) for up in uppers
                        if _bounds(lo, up, entry, fields)), None)
        if matched is not None:
            lower, upper = matched
            conjuncts = _reading(text, declaring, qualifier).conjuncts
            return IntervalHop(
                range_key=entry, instant=lower.instant, lower=lower.index, upper=upper.index,
                guarded=upper.guarded, lower_instant_left=lower.instant_left,
                upper_instant_left=upper.instant_left, as_of_key=target.as_of_key(entry),
                constant=not _reads_row(lower.instant), pure=len(conjuncts) == 2)
    return None


def _bounds(lower: Any, upper: Any, entry: RangeKey, fields: Sequence[str]) -> bool:
    """``upper`` tests ``lower``'s instant against ``entry``'s end, inclusively only on an inclusive end."""
    return (upper.canonical == lower.canonical and _same_field(upper.field, entry.end, fields)
            and (entry.end_inclusive or not upper.inclusive))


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


def _dialect_entries_problem(condition: Expression) -> Optional[str]:
    """Why one of ``condition``'s dialect entries is not row-level."""
    if isinstance(condition, str):
        return None
    for entry in condition.nonportable_dialects or []:
        problem = _dialect_entry_problem(token(entry.dialect), entry.expression)
        if problem is not None:
            return f"has a {token(entry.dialect)} entry that {problem}; a condition is row-level"
    return None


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
    problem = _dialect_entries_problem(condition)
    if problem is not None:
        return problem
    qualifier = name or to
    reading = condition_reading(condition=condition, declaring=dataset.name, qualifier=qualifier)
    if reading is None:
        return None
    if reading.problem is not None:
        return f"condition {reading.problem}"
    sides = {"source": dataset, "target": target}
    for ref in reading.refs:
        owner = sides[ref.side]
        if owner is not None and owner.get_field(_declared(ref.field, owner)) is None:
            return f"condition reads {ref.written!r}, no field of {owner.name!r}"
    return None


def _declared(name: str, dataset: SlayerDataset) -> str:
    return match_name(name=name, declared=[f.name for f in dataset.fields], quoted=False) or name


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
    return any(isinstance(n, AsOf) for n in walk_parsed(parsed))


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
