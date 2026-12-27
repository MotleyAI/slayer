"""Liquid in LookML SQL as SLayer variables, where SLayer has the exact form; anything else is refused."""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

_TAG = re.compile(r"\{%(.*?)%\}|\{\{(.*?)\}\}", re.S)
_USER_ATTRIBUTE = re.compile(r"""^_user_attributes\[\s*['"](\w+)['"]\s*\]$""")
_QUOTED_KINDS = ("string", "date", "date_time")
_BARE_KINDS = ("number", "yesno")
#: Where Liquid sits: a source query, an always-applied filter, a field's or measure's SQL, a table name.
Place = Literal["source", "filter", "field", "table"]


class LiquidRefused(Exception):
    """Liquid with no SLayer form; ``branches`` names a selector's alternatives."""

    def __init__(self, message: str, *, branches: tuple[str, ...] = ()) -> None:
        super().__init__(message)
        self.branches = branches


class Variable(BaseModel):
    """A variable Liquid became: its default, or none when required."""

    model_config = ConfigDict(frozen=True)

    name: str
    default: Any = None
    required: bool = False
    origin: str = ""


class Templated(BaseModel):
    """A parameter or filter field a variable stands for."""

    model_config = ConfigDict(frozen=True)

    kind: str
    variable: str
    default: Any = None
    filter_field: bool = False


def _claim(variables: dict[str, Variable], variable: Variable) -> None:
    """``variable`` added to ``variables``; one name standing for two things is refused."""
    held = variables.setdefault(variable.name, variable)
    if held.origin != variable.origin:
        raise LiquidRefused(f"the variable {variable.name!r} would stand for both {held.origin} and {variable.origin}")


class Translated(BaseModel):
    text: str
    variables: list[Variable] = Field(default_factory=list)


def has_liquid(text: str | None) -> bool:
    return bool(text) and _TAG.search(text or "") is not None


def default_value(kind: str, raw: Any) -> Any:
    """A parameter's ``default_value`` as the variable default of its type."""
    if raw is None:
        return None
    text = str(raw)
    if kind == "number":
        try:
            return int(text) if re.fullmatch(r"-?\d+", text) else float(text)
        except ValueError:
            return None
    if kind == "yesno":
        return text.strip().lower() == "yes"
    return text


def _body(text: str | None) -> str | None:
    """A tag's body, its whitespace-control dashes and spaces trimmed."""
    if text is None:
        return None
    return text.removeprefix("-").removesuffix("-").strip()


def translate(text: str, *, place: Place, lookup: Callable[[str | None, str], Templated | None]) -> Translated:
    """``text`` with its Liquid as SLayer variables; ``lookup(view, name)`` finds a parameter or filter field."""
    out: list[str] = []
    variables: dict[str, Variable] = {}
    matches = list(_TAG.finditer(text))
    pos, i = 0, 0
    while i < len(matches):
        out.append(text[pos:matches[i].start()])
        replacement, last = _translated_tag(text, matches, i, place=place, lookup=lookup, variables=variables)
        out.append(replacement)
        pos, i = matches[last].end(), last + 1
    out.append(text[pos:])
    return Translated(text="".join(out), variables=list(variables.values()))


def _translated_tag(text: str, matches: list[re.Match[str]], i: int, *, place: Place,
                    lookup: Callable[[str | None, str], Templated | None],
                    variables: dict[str, Variable]) -> tuple[str, int]:
    """The SLayer text of the tag at ``matches[i]``, and the index of the last tag it consumes."""
    tag, expression = _body(matches[i].group(1)), _body(matches[i].group(2))
    if expression is not None:
        return _output(expression, place=place, variables=variables), i
    words = (tag or "").split()
    head = words[0] if words else ""
    if head == "parameter" and len(words) == 2:
        return _parameter(words[1], place=place, lookup=lookup, variables=variables), i
    if head in ("date_start", "date_end") and len(words) == 2:
        return _date_bound(words[1], end=head == "date_end", place=place, lookup=lookup, variables=variables), i
    if head == "condition" and len(words) == 2:
        close = next((j for j in range(i + 1, len(matches)) if _body(matches[j].group(1)) == "endcondition"), None)
        if close is None:
            raise LiquidRefused("a {% condition %} block is never closed")
        body = text[matches[i].end():matches[close].start()]
        return _condition(words[1], body, place=place, lookup=lookup, variables=variables), close
    if head == "if":
        raise LiquidRefused(f"{{% {tag} %}} chooses SQL by a value", branches=_branches(text, matches, i))
    raise LiquidRefused(f"{{% {tag} %}} has no SLayer form")


def _output(expression: str, *, place: Place, variables: dict[str, Variable]) -> str:
    found = _USER_ATTRIBUTE.match(expression.strip())
    if found is None:
        raise LiquidRefused(f"{{{{ {expression} }}}} has no SLayer form")
    if place in ("field", "table"):
        raise LiquidRefused(f"the user attribute {found.group(1)!r} sits where SLayer takes no variable")
    name = found.group(1)
    _claim(variables, Variable(name=name, required=True, origin=f"the user attribute {name!r}"))
    return "{" + name + "}"


def _split(name: str) -> tuple[str | None, str]:
    view, _, field = name.rpartition(".")
    return view or None, field


def _parameter(name: str, *, place: Place, lookup: Callable[[str | None, str], Templated | None],
               variables: dict[str, Variable]) -> str:
    found = lookup(*_split(name))
    if found is None or found.filter_field:
        raise LiquidRefused(f"{{% parameter {name} %}} names no parameter")
    if found.kind not in (*_QUOTED_KINDS, *_BARE_KINDS):
        raise LiquidRefused(f"parameter {name!r} is of type {found.kind}, whose value is SQL rather than a value")
    if place in ("field", "table"):
        raise LiquidRefused(f"parameter {name!r} sits where SLayer takes no variable")
    _claim(variables, Variable(name=found.variable, default=found.default, origin=f"parameter {found.variable!r}"))
    placeholder = "{" + found.variable + "}"
    return f"'{placeholder}'" if found.kind in _QUOTED_KINDS else placeholder


def _date_bound(name: str, *, end: bool, place: Place, lookup: Callable[[str | None, str], Templated | None],
                variables: dict[str, Variable]) -> str:
    found = lookup(*_split(name))
    if found is None or not found.filter_field:
        raise LiquidRefused(f"{{% date_{'end' if end else 'start'} {name} %}} names no filter field")
    if place in ("field", "table"):
        raise LiquidRefused(f"filter {name!r} sits where SLayer takes no variable")
    variable = f"{found.variable}_{'end' if end else 'start'}"
    bound = "end" if end else "start"
    _claim(variables, Variable(name=variable, required=True, origin=f"the {bound} of filter {found.variable!r}"))
    return "'{" + variable + "}'"


def _condition(name: str, body: str, *, place: Place, lookup: Callable[[str | None, str], Templated | None],
               variables: dict[str, Variable]) -> str:
    found = lookup(*_split(name))
    if found is None:
        raise LiquidRefused(f"{{% condition {name} %}} names no filter field or parameter")
    if place != "source":
        raise LiquidRefused(f"{{% condition {name} %}} sits outside a derived table's SQL, where SLayer has no "
                            f"optional condition")
    if has_liquid(body):
        raise LiquidRefused(f"{{% condition {name} %}} holds Liquid")
    _claim(variables, Variable(name=found.variable, origin=f"{'filter' if found.filter_field else 'parameter'} "
                                                           f"{found.variable!r}"))
    return "{? " + body.strip() + " IN ({" + found.variable + "}) ?}"


def _branches(text: str, matches: list[re.Match[str]], start: int) -> tuple[str, ...]:
    """The SQL of each branch of the ``{% if %}`` at ``matches[start]``."""
    branches: list[str] = []
    depth, begin = 0, matches[start].end()
    for match in matches[start + 1:]:
        head = ((_body(match.group(1)) or "").split() or [""])[0]
        if head == "if":
            depth += 1
        elif head == "endif" and depth:
            depth -= 1
        elif head in ("elsif", "else", "endif") and depth == 0:
            branches.append(text[begin:match.start()].strip())
            begin = match.end()
            if head == "endif":
                break
    return tuple(branches)
