"""The one reader of ``lkml``: LookML text as raw LookML, its quirks normalised.

``lkml`` returns every value as a string, names a repeated key ``<key>__all``, and never returns on a ``;`` outside a
string or an expression block; this module reads past all three, so nothing else in the package imports it.
"""

from __future__ import annotations

from typing import Any

import lkml.tokens as lkml_tokens
from lkml.keys import CHARACTER_TO_TOKEN
from lkml.lexer import Lexer
from lkml.parser import Parser
from lkml.simple import DictVisitor

#: Keys of objects whose ``filters`` hold Looker filter expressions.
_FILTERED = ("dimensions", "dimension_groups", "measures")
#: Keys whose value is a list that a repeated key appends to.
_ADDITIVE_LISTS = ("extends", "filters", "link", "action")


class LookmlSyntaxError(Exception):
    """A LookML text that does not parse."""


class _GuardedLexer(Lexer):
    """``lkml``'s lexer, refusing a lone ``;`` it would otherwise never pass."""

    def scan(self) -> tuple[lkml_tokens.Token, ...]:
        self.tokens.append(lkml_tokens.StreamStartToken(self.line_number))
        while True:
            ch = self.peek()
            if ch == "\0":
                self.tokens.append(CHARACTER_TO_TOKEN[ch](self.line_number))
                break
            if ch in "\n\t ":
                self.tokens.append(self.scan_whitespace())
            elif ch == "#":
                self.advance()
                self.tokens.append(self.scan_comment())
            elif ch == ";":
                if self.peek_multiple(2) != ";;":
                    raise LookmlSyntaxError(f"a ';' outside a string or an SQL block, on line {self.line_number}")
                self.advance(2)
                self.tokens.append(CHARACTER_TO_TOKEN[ch](self.line_number))
            elif ch == '"':
                self.advance()
                self.tokens.append(self.scan_quoted_literal())
            elif ch in CHARACTER_TO_TOKEN:
                self.advance()
                self.tokens.append(CHARACTER_TO_TOKEN[ch](self.line_number))
            elif self.check_for_expression_block(self.peek_multiple(25)):
                self.tokens.append(self.scan_literal())
                self.advance()
                self.tokens.append(lkml_tokens.ValueToken(self.line_number))
                self.tokens.append(self._expression_block())
            else:
                self.tokens.append(self.scan_literal())
        return tuple(self.tokens)

    def _expression_block(self) -> lkml_tokens.ExpressionBlockToken:
        if ";;" not in self.text[self.index:]:
            raise LookmlSyntaxError(f"an SQL block on line {self.line_number} is never closed with ';;'")
        return self.scan_expression_block()


def parse_text(text: str) -> dict[str, Any]:
    """``text`` as raw LookML: a dict of its top-level keys, each repeated key's values gathered."""
    try:
        tokens = _GuardedLexer(text).scan()
        tree = Parser(tokens).parse()
        raw = DictVisitor().visit(tree)
    except LookmlSyntaxError:
        raise
    except Exception as exc:  # noqa: BLE001
        # Lkml raises whatever its parser meets.
        raise LookmlSyntaxError(f"it does not parse as LookML ({type(exc).__name__}: {exc})") from exc
    if not isinstance(raw, dict):
        raise LookmlSyntaxError("it does not parse as LookML")
    return _normalised(raw, path=())


def _normalised(value: Any, *, path: tuple[str, ...]) -> Any:
    if isinstance(value, list):
        return [_normalised(v, path=path) for v in value]
    if not isinstance(value, dict):
        return value
    out: dict[str, Any] = {}
    for key, item in value.items():
        base, item = _entry(key, item, path=path)
        out[base] = _merged(out.get(base), item) if base in out else item
    if path and path[-1] == "views" and "filters" in out:
        out["filter_fields"] = out.pop("filters")
    return out


def _entry(key: str, item: Any, *, path: tuple[str, ...]) -> tuple[str, Any]:
    """``(key, value)`` with a repeated key's values gathered and filter expressions as pairs."""
    repeated = key.endswith("__all")
    base = key[:-5] if repeated else key
    item = _normalised(item, path=(*path, base))
    if repeated and base in _ADDITIVE_LISTS:
        item = [part for occurrence in item for part in (occurrence if isinstance(occurrence, list) else [occurrence])]
    elif repeated:
        item = item[-1] if item else None  # a repeated scalar: the last one wins
    if base == "filters" and _is_filter_expression_list(path):
        item = filter_pairs(item)
    return base, item


def _is_filter_expression_list(path: tuple[str, ...]) -> bool:
    """Whether a ``filters`` key under ``path`` holds filter expressions rather than ``filter:`` fields."""
    return bool(path) and (path[-1] in _FILTERED or path[-1] in ("explore_source", "always_filter",
                                                                  "conditionally_filter", "queries", "query"))


def _merged(old: Any, new: Any) -> Any:
    if isinstance(old, list) and isinstance(new, list):
        return [*old, *new]
    return new


def filter_pairs(value: Any) -> list[dict[str, str]]:
    """Looker ``filters`` in any of its spellings as ``[{field, value}, ...]``."""
    if value is None:
        return []
    items = value if isinstance(value, list) else [value]
    out: list[dict[str, str]] = []
    for item in items:
        if isinstance(item, list):
            out.extend(filter_pairs(item))
        elif isinstance(item, dict) and "field" in item and "value" in item:
            out.append({"field": str(item["field"]), "value": str(item["value"])})
        elif isinstance(item, dict):
            out.extend({"field": str(k), "value": str(v)} for k, v in item.items())
    return out
