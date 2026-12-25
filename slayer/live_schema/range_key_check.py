"""``validate_datasets``' range-key data check (models/range-keys): per range key and kind of violation, the rows of a
dataset violating it."""

from __future__ import annotations

from typing import Any, List, Literal, Optional, Sequence

from pydantic import BaseModel, computed_field
from sqlglot import exp
from sqlglot.expressions.core import Expr, Expression

from slayer.core.names import qualified_reference
from slayer.core.range_keys import RangeKey, range_key_text
from slayer.core.query import SlayerQuery

__all__ = ["RangeKeyCheck", "RangeKeyFinding", "RangeKeyKind", "range_key_check", "rows_query"]

RangeKeyKind = Literal["overlap", "duplicate_start", "inverted", "gap", "not_checked"]

#: How many violating keys a finding samples.
SAMPLES = 5


class RangeKeyFinding(BaseModel):
    """Report-only ``validate_datasets`` entry: the rows of ``dataset_name`` violating one range key one way."""

    finding: Literal["range_key"] = "range_key"
    data_source: str
    dataset_name: str
    range_key: RangeKey
    kind: RangeKeyKind
    violations: Optional[int] = None
    #: Sample key values of violating rows (start values for a range key with no key fields).
    samples: List[Any] = []
    #: Why a ``not_checked`` range key was not checked.
    detail: Optional[str] = None

    @computed_field
    @property
    def summary(self) -> str:
        head = f"Dataset '{self.dataset_name}' {range_key_text(self.range_key)}"
        if self.kind == "not_checked":
            return f"{head} is not checked: {self.detail}."
        sample = f", e.g. {', '.join(map(str, self.samples))}" if self.samples else ""
        return f"{head}: {self.violations} row(s) violate it by {self.kind}{sample}."


def _key(i: int) -> str:
    return f"k{i}"


_START, _END = "s", "e"


def rows_query(*, dataset: str, entry: RangeKey, as_of_key: bool) -> SlayerQuery:
    """The query listing each row's key fields, start and (unless an as-of key) end, one row per dataset row."""
    reads = [*((k, _key(i)) for i, k in enumerate(entry.key)), (entry.start, _START),
             *([] if as_of_key else [(entry.end, _END)])]
    return SlayerQuery.model_validate({
        "population": dataset, "distinct_dimension_values": False,
        "dimensions": [{"field": qualified_reference(dataset, field), "alias": alias} for field, alias in reads]})


class RangeKeyCheck(BaseModel):
    """The statements counting each kind's violating rows and sampling each kind's keys."""

    model_config = {"arbitrary_types_allowed": True}

    counts: exp.Select
    samples: dict[RangeKeyKind, exp.Select]


def _col(name: str) -> exp.Column:
    return exp.column(exp.to_identifier(name, quoted=True))


def _window(fn: Expression, *, partition: Sequence[Expression], order: bool = True,
            frame: Optional[Literal["before", "after"]] = None) -> exp.Window:
    spec: dict[str, Any] = {"this": fn, "partition_by": [p.copy() for p in partition]}
    if order:
        spec["order"] = exp.Order(expressions=[exp.Ordered(this=_col(_START)),
                                               exp.Ordered(this=_col(_END), nulls_first=False)])
    if frame is not None:
        bounds = {"before": ("UNBOUNDED", "PRECEDING", exp.Literal.number(1), "PRECEDING"),
                  "after": (exp.Literal.number(1), "FOLLOWING", "UNBOUNDED", "FOLLOWING")}[frame]
        spec["spec"] = exp.WindowSpec(kind="ROWS", start=bounds[0], start_side=bounds[1], end=bounds[2],
                                      end_side=bounds[3])
    return exp.Window(**spec)


def _flag(condition: Expr) -> Expression:
    return exp.Case(ifs=[exp.If(this=condition, true=exp.Literal.number(1))], default=exp.Literal.number(0))


def _flags(entry: RangeKey, *, as_of_key: bool) -> dict[RangeKeyKind, Expression]:
    """Each kind's per-row flag over the rows' columns, 1 on a violating row; an as-of key's end cannot overlap,
    invert or leave a gap, so it is checked for duplicate starts only."""
    keys = [_col(_key(i)) for i in range(len(entry.key))]
    start, end = _col(_START), _col(_END)
    duplicate = exp.GT(this=_window(exp.Count(this=exp.Star()), partition=[*keys, start], order=False),
                       expression=exp.Literal.number(1))
    out: dict[RangeKeyKind, Expression] = {"duplicate_start": _flag(duplicate)}
    if as_of_key:
        return out
    lt = exp.LTE if entry.end_inclusive else exp.LT
    before: Literal["before"] = "before"
    after: Literal["after"] = "after"
    inverted = exp.LT(this=end.copy(), expression=start.copy())
    if not entry.end_inclusive:
        inverted = exp.or_(inverted, exp.EQ(this=end.copy(), expression=start.copy()))
    empty = exp.and_(exp.Not(this=exp.Is(this=end.copy(), expression=exp.Null())), inverted)
    # An empty range overlaps nothing: its own partition keeps it out of every other row's windows.
    ranges = [*keys, _flag(empty.copy())]
    open_before = exp.GT(this=exp.Sub(
        this=_window(exp.Count(this=exp.Star()), partition=ranges, frame=before),
        expression=_window(exp.Count(this=end.copy()), partition=ranges, frame=before)),
        expression=exp.Literal.number(0))
    ends_after = lt(this=start.copy(), expression=_window(exp.Max(this=end.copy()), partition=ranges, frame=before))
    next_start = _window(exp.Min(this=start.copy()), partition=ranges, frame=after)
    overlapped = exp.and_(exp.Not(this=exp.Is(this=next_start, expression=exp.Null())), exp.or_(
        exp.Is(this=end.copy(), expression=exp.Null()), lt(this=next_start.copy(), expression=end.copy())))
    out["overlap"] = _flag(exp.and_(exp.Not(this=exp.Paren(this=empty.copy())),
                                   exp.Paren(this=exp.or_(open_before, ends_after, overlapped))))
    out["inverted"] = _flag(empty)
    if entry.contiguous:
        previous = exp.Lag(this=end.copy())
        out["gap"] = _flag(exp.LT(this=_window(previous, partition=keys), expression=start.copy()))
    return out


def range_key_check(*, rows: Expr, entry: RangeKey, as_of_key: bool) -> RangeKeyCheck:
    """The statements over ``rows`` (``rows_query``'s statement) counting and sampling each kind's violations."""
    flags = _flags(entry, as_of_key=as_of_key)
    keys = [_col(_key(i)) for i in range(len(entry.key))] or [_col(_START)]
    flagged = exp.select(*(c.copy() for c in keys), *(f.as_(exp.to_identifier(k, quoted=True))
                                                      for k, f in flags.items())).from_(
        exp.Subquery(this=rows, alias=exp.TableAlias(this=exp.to_identifier("_rows")))).where(
        exp.Not(this=exp.Is(this=_col(_START), expression=exp.Null())))

    def over_flags() -> exp.Subquery:
        return exp.Subquery(this=flagged.copy(), alias=exp.TableAlias(this=exp.to_identifier("_flags")))

    counts = exp.select(*(exp.Coalesce(this=exp.Sum(this=_col(k)), expressions=[exp.Literal.number(0)]).as_(
        exp.to_identifier(k, quoted=True)) for k in flags)).from_(over_flags())
    samples: dict[RangeKeyKind, exp.Select] = {k: exp.select(*(c.copy() for c in keys)).distinct().from_(over_flags()).where(
        exp.EQ(this=_col(k), expression=exp.Literal.number(1))).order_by(*(c.copy() for c in keys)).limit(SAMPLES)
        for k in flags}
    return RangeKeyCheck(counts=counts, samples=samples)
