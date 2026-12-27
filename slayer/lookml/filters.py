"""Looker filter expressions as SLayer conditions over one field, form by form; a form with no condition of the same
meaning is refused."""

from __future__ import annotations

import re
from typing import Literal

FilterKind = Literal["number", "string", "yesno", "date"]

_NUMBER = r"-?\d+(?:\.\d+)?"
_INTERVAL = re.compile(rf"^(NOT\s+)?([\[(])\s*({_NUMBER}|-?inf)\s*,\s*({_NUMBER}|inf)\s*([\])])$", re.I)
_COMPARISON = re.compile(rf"^(>=|<=|<>|!=|>|<|=)?\s*({_NUMBER})$")
_RANGE = re.compile(rf"^({_NUMBER})\s+to\s+({_NUMBER})$", re.I)
_UNITS = {"second": "seconds", "minute": "minutes", "hour": "hours", "day": "days", "week": "weeks",
          "month": "months", "quarter": "quarters", "year": "years"}
_UNIT = r"(seconds?|minutes?|hours?|days?|weeks?|months?|quarters?|years?)"
_PERIOD = re.compile(r"^\d{4}([-/]\d{2}){0,2}$")
_MOMENT = re.compile(r"^\d{4}[-/]\d{2}[-/]\d{2}[ T]\d{2}:\d{2}(:\d{2})?$")
_SPAN = re.compile(r"\sto\s", re.I)
_NOT_NULL = "NOT NULL"


def _is_point(text: str) -> bool:
    """Whether ``text`` is an absolute date, month, year or moment."""
    return bool(_PERIOD.match(text) or _MOMENT.match(text))


class FilterRefused(Exception):
    """A filter value with no SLayer condition of the same meaning."""


def condition(value: str, *, field: str, kind: FilterKind) -> str:
    """Looker filter expression ``value`` on ``field`` (a SLayer reference) as a SLayer condition."""
    text = value.strip()
    if kind == "yesno":
        return _yesno(text, field=field)
    if kind == "number":
        return _number(text, field=field)
    if kind == "date":
        return _date(text, field=field)
    return _string(value, field=field)


def _literal(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def _either(parts: list[str], *, joiner: str) -> str:
    return parts[0] if len(parts) == 1 else "(" + f" {joiner} ".join(parts) + ")"


# -- yes / no ------------------------------------------------------------------------------------------------------
def _yesno(text: str, *, field: str) -> str:
    if text.lower() == "yes":
        return field
    if text.lower() == "no":
        return f"NOT coalesce({field}, FALSE)"
    raise FilterRefused(f"{text!r} is neither yes nor no")


# -- numbers -------------------------------------------------------------------------------------------------------
def _split_top(text: str) -> list[str]:
    """``text`` split on the commas outside brackets."""
    parts, depth, current = [], 0, ""
    for ch in text:
        if ch in "[(":
            depth += 1
        elif ch in "])":
            depth -= 1
        if ch == "," and depth == 0:
            parts.append(current)
            current = ""
        else:
            current += ch
    return [p.strip() for p in [*parts, current] if p.strip()]


def _number(text: str, *, field: str) -> str:
    positive: list[str] = []
    negative: list[str] = []
    items = _split_top(text)
    if items and items[0].upper().startswith("NOT ") and items[0].upper() != _NOT_NULL:
        # A leading NOT negates the whole list.
        items = [items[0], *(i if i.upper().startswith("NOT ") else f"NOT {i}" for i in items[1:])]
    for item in items:
        negated, found = _number_item(item, field=field)
        (negative if negated else positive).append(found)
    if not positive and not negative:
        raise FilterRefused(f"{text!r} names no number")
    parts = ([_either(positive, joiner="OR")] if positive else []) + negative
    return _either(parts, joiner="AND")


def _number_item(item: str, *, field: str) -> tuple[bool, str]:
    """``(negated, condition)`` of one comma-separated number expression."""
    upper = item.upper()
    if upper == "NULL":
        return False, f"{field} IS NULL"
    if upper == _NOT_NULL:
        return True, f"{field} IS NOT NULL"
    if " AND " in upper or " OR " in upper:
        joiner = "OR" if " OR " in upper else "AND"
        pieces = re.split(rf"\s+{joiner}\s+", item, flags=re.I)
        return False, _either([_number_item(p, field=field)[1] for p in pieces], joiner=joiner)
    if (interval := _INTERVAL.match(item)) is not None:
        return _interval(interval, field=field)
    if (span := _RANGE.match(item)) is not None:
        return False, f"({field} >= {span.group(1)} AND {field} <= {span.group(2)})"
    return _comparison(item, field=field)


def _interval(found: re.Match[str], *, field: str) -> tuple[bool, str]:
    negated, low_open, low, high, high_close = found.groups()
    bounds = []
    if low.lower() != "-inf":
        bounds.append(f"{field} {'>=' if low_open == '[' else '>'} {low}")
    if high.lower() != "inf":
        bounds.append(f"{field} {'<=' if high_close == ']' else '<'} {high}")
    inside = _either(bounds or [f"{field} IS NOT NULL"], joiner="AND")
    return (True, f"(NOT {inside} OR {field} IS NULL)") if negated else (False, inside)


def _comparison(item: str, *, field: str) -> tuple[bool, str]:
    negated = item.upper().startswith("NOT ")
    found = _COMPARISON.match(item[4:].strip() if negated else item)
    if found is None:
        raise FilterRefused(f"{item!r} is no number expression")
    operator, number = found.group(1) or "=", found.group(2)
    if operator in ("<>", "!="):
        negated, operator = not negated, "="
    if not negated:
        return False, f"{field} {operator} {number}"
    if operator != "=":
        raise FilterRefused(f"{item!r} negates a comparison")
    return True, f"({field} != {number} OR {field} IS NULL)"


# -- strings -------------------------------------------------------------------------------------------------------
def _string_items(text: str) -> list[str]:
    """``text`` split on its unescaped commas, ``^`` escapes resolved."""
    items, current, escaped = [], "", False
    for ch in text:
        if escaped:
            current += ch
            escaped = False
        elif ch == "^":
            escaped = True
        elif ch == ",":
            items.append(current)
            current = ""
        else:
            current += ch
    return [i.strip() for i in [*items, current]]


def _string_item(body: str, *, field: str, negated: bool) -> str | None:
    """The condition of one string item; ``None`` for a plain value, which joins the item list."""
    if body == "EMPTY":
        return f"({field} IS NOT NULL AND {field} != '')" if negated else f"({field} IS NULL OR {field} = '')"
    if body == "NULL":
        return f"{field} IS NOT NULL" if negated else f"{field} IS NULL"
    if "%" in body or "_" in body:
        like = f"{field} LIKE {_literal(body)}"
        return f"(NOT {like} OR {field} IS NULL)" if negated else like
    return f"({field} != {_literal(body)} OR {field} IS NULL)" if negated else None


def _string(text: str, *, field: str) -> str:
    values: list[str] = []
    positive: list[str] = []
    negative: list[str] = []
    for item in _string_items(text):
        negated = item.startswith("-")
        body = item[1:] if negated else item
        found = _string_item(body, field=field, negated=negated)
        if found is None:
            values.append(body)
        else:
            (negative if negated else positive).append(found)
    if len(values) == 1:
        positive.insert(0, f"{field} = {_literal(values[0])}")
    elif values:
        positive.insert(0, f"{field} IN ({', '.join(_literal(v) for v in values)})")
    parts = ([_either(positive, joiner="OR")] if positive else []) + negative
    if not parts:
        raise FilterRefused(f"{text!r} names no value")
    return _either(parts, joiner="AND")


# -- dates ---------------------------------------------------------------------------------------------------------
def _date(text: str, *, field: str) -> str:
    upper = text.upper()
    if upper == "NULL":
        return f"{field} IS NULL"
    if upper in (_NOT_NULL, "-NULL"):
        return f"{field} IS NOT NULL"
    lower = text.lower()
    for word, operator in (("before ", "<"), ("after ", ">=")):
        if lower.startswith(word):
            return f"{field} {operator} {_literal(_start(text[len(word):]))}"
    parts = _SPAN.split(text, maxsplit=1)
    if len(parts) == 2:
        return f"({field} >= {_literal(_start(parts[0].strip()))} AND {field} < {_literal(_start(parts[1].strip()))})"
    return _period(text, field=field)


def _start(text: str) -> str:
    """A point whose start a comparison reads: an absolute moment or a relative token."""
    text = text.strip()
    if _is_point(text):
        return text.replace("/", "-")
    lower = text.lower()
    if lower in ("today", "yesterday", "tomorrow", "now"):
        return lower
    if (ago := re.fullmatch(rf"(\d+)\s+{_UNIT}\s+ago", lower)) is not None:
        return f"{ago.group(1)} {_unit(ago.group(2))} ago"
    if (this := re.fullmatch(rf"(this|last|next)\s+{_UNIT}", lower)) is not None:
        return f"{this.group(1)} {_unit(this.group(2))[:-1]}"
    raise FilterRefused(f"{text!r} is no date Looker and SLayer read alike")


def _unit(word: str) -> str:
    return _UNITS[word.rstrip("s")]


def _period(text: str, *, field: str) -> str:
    lower = text.strip().lower()
    if _is_point(text.strip()) or lower in ("today", "yesterday", "tomorrow"):
        return f"{field} in {_literal(_start(text))}"
    if re.fullmatch(rf"(this|last|next)\s+{_UNIT}", lower) or re.fullmatch(rf"\d+\s+{_UNIT}\s+ago", lower):
        return f"{field} in {_literal(_start(lower))}"
    if (window := re.fullmatch(rf"(\d+)\s+{_UNIT}\s+ago\s+for\s+(\d+)\s+{_UNIT}", lower)) is not None:
        back, unit, length, length_unit = int(window.group(1)), _unit(window.group(2)), int(window.group(3)), \
            _unit(window.group(4))
        if unit != length_unit:
            raise FilterRefused(f"{text!r} counts in two units")
        return f"({field} >= {_literal(f'{back} {unit} ago')} AND {field} < {_literal(_offset(back - length, unit))})"
    if (last := re.fullmatch(rf"(?:last\s+)?(\d+)\s+{_UNIT}", lower)) is not None:
        count, unit = int(last.group(1)), _unit(last.group(2))
        if count < 1:
            raise FilterRefused(f"{text!r} counts no period")
        first = f"this {unit[:-1]}" if count == 1 else f"{count - 1} {unit} ago"
        return f"({field} >= {_literal(first)} AND {field} < {_literal(f'next {unit[:-1]}')})"
    raise FilterRefused(f"{text!r} is no date Looker and SLayer read alike")


def _offset(periods: int, unit: str) -> str:
    """The start of the period ``periods`` back (ahead when negative) from the current one."""
    if periods == 0:
        return f"this {unit[:-1]}"
    if periods > 0:
        return f"{periods} {unit} ago"
    return f"{-periods} {unit} from now"
