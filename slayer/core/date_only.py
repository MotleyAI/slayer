"""Date-only comparisons in Mode-B text: a bare ``'YYYY-MM-DD'`` compared by ``<=``, ``>``, ``=`` or ``!=`` (``BETWEEN``
included) is its midnight, where it once was its whole day; each such comparison and its whole-day spelling."""

from __future__ import annotations

import re
from collections import Counter
from typing import List, Optional, Tuple

from pydantic import BaseModel, ConfigDict

from slayer.core.syntax import (
    Cmp, DottedRef, Literal, LocatedReference, Ref, StringLiteralSpan, located_references, parse_template,
    string_literal_spans, walk_parsed,
)
from slayer.core.time_points import is_date_only, next_day

#: Operand-left comparison ops whose date-only reading changed, each with its whole-day op and literal shift.
_WHOLE_DAY = {"<=": ("<", True), ">": (">=", True), "==": ("in", False), "=": ("in", False), "!=": ("not in", False)}
_MIRROR = {"<": ">", "<=": ">=", ">": "<", ">=": "<=", "==": "==", "=": "=", "!=": "!=", "<>": "!="}
_NORMAL = {"=": "==", "==": "==", "<>": "!=", "!=": "!=", "<": "<", "<=": "<=", ">": ">", ">=": ">="}

_OP = r"<=|>=|<>|!=|==|=|<|>"
_OPERAND_LEFT = re.compile(rf"(\s*)({_OP})(\s*)")
_LITERAL_LEFT = re.compile(rf"(\s*)({_OP})(\s*)")
_BETWEEN = re.compile(r"\s+(?:(not)\s+)?between\s+", re.IGNORECASE)
_AND = re.compile(r"\s+and\s+", re.IGNORECASE)
_LEADING = re.compile(r"(?:^|[(,]|\b(?:and|or|not|when|where|then|else|case))$", re.IGNORECASE)
_TRAILING = re.compile(r"^(?:$|[),]|(?:and|or|then|else|end|when)\b)", re.IGNORECASE)


class DateOnlySite(BaseModel):
    """A changed date-only comparison at ``text[start:end]`` of the field ``operand`` (``parts``) with ``date``, and its
    whole-day ``twin``."""

    model_config = ConfigDict(frozen=True)

    start: int
    end: int
    parts: Tuple[str, ...]
    # Per segment of ``parts``, whether it was double-quoted.
    quoted: Tuple[bool, ...] = ()
    operand: str
    date: str
    twin: str


class DateOnlyScan(BaseModel):
    """A text's changed date-only comparisons: those located on a field (``sites``) and how many others there are."""

    model_config = ConfigDict(frozen=True)

    sites: Tuple[DateOnlySite, ...] = ()
    unlocated: int = 0


def _whole_day(op: str, date: str) -> Tuple[str, str]:
    """The operand-left ``(op, literal)`` ``op 'date'`` meant as a whole day; past the last representable day, the
    day's last microsecond bounds it."""
    new_op, shifted = _WHOLE_DAY[op]
    if not shifted:
        return new_op, date
    try:
        return new_op, next_day(date)
    except OverflowError:
        return op, f"{date.strip()} 23:59:59.999999"


def whole_day_spelling(*, operand: str, op: str, date: str) -> str:
    """The comparison ``operand <op> 'date'`` meant when a bare date was its whole day."""
    new_op, literal = _whole_day(op, date)
    return f"{operand} {new_op} '{literal}'"


def scan_date_only(text: str) -> DateOnlyScan:
    """The changed date-only comparisons ``text`` holds, read by the one Mode-B reader; none when it does not parse."""
    literals = [s for s in string_literal_spans(text) if is_date_only(s.value)]
    if not literals:
        return DateOnlyScan()
    try:
        parsed = parse_template(text)
    except Exception:  # noqa: BLE001 — unparseable stored text keeps its spelling
        return DateOnlyScan()
    pending = Counter(_candidates(parsed))
    sites: List[DateOnlySite] = []
    for key, site in _located(text):
        if pending[key] > 0:
            pending[key] -= 1
            sites.append(site)
    return DateOnlyScan(sites=tuple(sites), unlocated=sum(pending.values()))


def normal_op(op: str) -> str:
    """``op`` in the scanner's spelling (``=`` is ``==``, ``<>`` is ``!=``)."""
    return _NORMAL.get(op, op)


def date_comparisons(text: str) -> List[Tuple[Optional[Tuple[str, ...]], str, str, bool]]:
    """``(operand field parts or None, operand-left op, date, literal on the left)`` per changed comparison in
    ``text``; none when it does not parse."""
    try:
        return _comparisons(parse_template(text))
    except Exception:  # noqa: BLE001 — unparseable text has no comparisons to report
        return []


def _candidates(parsed: object) -> List[Tuple[Optional[Tuple[str, ...]], str, str]]:
    """``(operand field parts or None, operand-left op, date)`` per changed comparison in the tree."""
    return [(parts, op, date) for parts, op, date, _ in _comparisons(parsed)]


def _comparisons(parsed: object) -> List[Tuple[Optional[Tuple[str, ...]], str, str, bool]]:
    out = []
    for node in walk_parsed(parsed):
        if not isinstance(node, Cmp) or node.op not in _NORMAL:
            continue
        sides = ((node.right, node.left, node.op, False), (node.left, node.right, _MIRROR[node.op], True))
        for literal, operand, op, literal_left in sides:
            if _date_literal(literal) and not isinstance(operand, Literal) and op in _WHOLE_DAY:
                assert isinstance(literal, Literal) and isinstance(literal.value, str)
                out.append((_parts(operand), _NORMAL[op], literal.value, literal_left))
    return out


def _date_literal(node: object) -> bool:
    return isinstance(node, Literal) and isinstance(node.value, str) and is_date_only(node.value)


def _parts(node: object) -> Optional[Tuple[str, ...]]:
    if isinstance(node, Ref):
        return (node.name,)
    if isinstance(node, DottedRef):
        return tuple(node.parts)
    return None


def _bounded(text: str, *, start: int, end: int) -> bool:
    """Whether ``text[start:end]`` stands alone as a predicate (no operator binds tighter on either side)."""
    return bool(_LEADING.search(text[:start].rstrip())) and bool(_TRAILING.match(text[end:].lstrip()))


def _located(text: str):
    """``(candidate key, site)`` per changed comparison laid out as ``col <op> 'D'``, ``'D' <op> col`` or
    ``col [NOT] BETWEEN 'A' AND 'D'``."""
    spans = string_literal_spans(text)
    refs = located_references(text)
    consumed: set[int] = set()
    for i in range(len(spans) - 1):
        found = _between(text, refs, low=spans[i], high=spans[i + 1])
        if found is not None:
            consumed.update((i, i + 1))
            yield found
    for i, lit in enumerate(spans):
        if i in consumed or not is_date_only(lit.value):
            continue
        found = _operand_left(text, refs, lit) or _literal_left(text, refs, lit)
        if found is not None:
            yield found


def _ending_at(refs: Tuple[LocatedReference, ...], text: str, end: int, pattern: re.Pattern[str]):
    """``(reference, match)`` for the reference ``pattern`` joins, from its end, to offset ``end`` of ``text``."""
    for ref in refs:
        m = pattern.fullmatch(text, ref.end, end) if ref.end <= end else None
        if m is not None:
            return ref, m
    return None


def _between(text: str, refs: Tuple[LocatedReference, ...], *, low: StringLiteralSpan, high: StringLiteralSpan):
    found = _ending_at(refs, text, low.start, _BETWEEN)
    if found is None or not _AND.fullmatch(text, low.end, high.start) or not is_date_only(high.value):
        return None
    ref, m = found
    if not _bounded(text, start=ref.start, end=high.end):
        return None
    operand, low_text = text[ref.start:ref.end], text[low.start:low.end]
    if m.group(1):
        above, upper = _whole_day(">", high.value)
        twin = f"({operand} < {low_text} or {operand} {above} '{upper}')"
    else:
        below, upper = _whole_day("<=", high.value)
        twin = f"({operand} >= {low_text} and {operand} {below} '{upper}')"
    parts, quoted = ref.reading.parts, ref.reading.quoted
    site = DateOnlySite(start=ref.start, end=high.end, parts=parts, quoted=quoted, operand=operand, date=high.value,
                        twin=twin)
    return (parts, "<=", high.value), site


def _operand_left(text: str, refs: Tuple[LocatedReference, ...], lit: StringLiteralSpan):
    found = _ending_at(refs, text, lit.start, _OPERAND_LEFT)
    if found is None:
        return None
    ref, m = found
    if _NORMAL[m.group(2)] not in _WHOLE_DAY or not _bounded(text, start=ref.start, end=lit.end):
        return None
    operand, op = text[ref.start:ref.end], _NORMAL[m.group(2)]
    new_op, value = _whole_day(op, lit.value)
    pad = " " if new_op[0].isalpha() else ""
    twin = f"{operand}{m.group(1) or pad}{new_op}{m.group(3) or pad}'{value}'"
    parts, quoted = ref.reading.parts, ref.reading.quoted
    site = DateOnlySite(start=ref.start, end=lit.end, parts=parts, quoted=quoted, operand=operand, date=lit.value,
                        twin=twin)
    return (parts, op, lit.value), site


def _literal_left(text: str, refs: Tuple[LocatedReference, ...], lit: StringLiteralSpan):
    m = _LITERAL_LEFT.match(text, lit.end)
    ref = next((r for r in refs if m is not None and r.start == m.end()), None)
    if m is None or ref is None:
        return None
    op = _NORMAL[_MIRROR[m.group(2)]]
    if op not in _WHOLE_DAY or not _bounded(text, start=lit.start, end=ref.end):
        return None
    operand = text[ref.start:ref.end]
    new_op, value = _whole_day(op, lit.value)
    if _WHOLE_DAY[op][1]:
        twin = f"'{value}'{m.group(1)}{_MIRROR[new_op]}{m.group(3)}{operand}"
    else:
        twin = f"{operand} {new_op} '{value}'"
    parts, quoted = ref.reading.parts, ref.reading.quoted
    site = DateOnlySite(start=lit.start, end=ref.end, parts=parts, quoted=quoted, operand=operand, date=lit.value,
                        twin=twin)
    return (parts, op, lit.value), site
