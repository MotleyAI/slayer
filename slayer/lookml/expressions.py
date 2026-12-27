"""LookML SQL read into SLayer expressions: identifiers folded, references and Liquid recognised."""

from __future__ import annotations

import re

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

from slayer.core.enums import ALL_TRANSFORMS, BUILTIN_AGGREGATIONS
from slayer.core.keys import SCALAR_SPECS
from slayer.core.ossie_validity import portable_problem
from slayer.core.query import render_probe_text
from slayer.lookml.liquid import has_liquid
from slayer.lookml.refs import REF_MASK
from slayer.sql.dialects import SqlDialect
from slayer.sql.render.parse import fold_source_identifiers

_LIQUID_MASK = re.compile(r"\{%.*?%\}|\{\{.*?\}\}", re.S)
_VARIABLE_MASK = re.compile(r"\{\??[^{}]*\??\}")
MASKS = (REF_MASK, _LIQUID_MASK)
_STRUCTURAL = (exp.Case, exp.If, exp.Cast, exp.TryCast, exp.Coalesce, exp.Paren, exp.Binary, exp.Unary, exp.Predicate,
               exp.Connector)
_KNOWN = frozenset({*SCALAR_SPECS, *BUILTIN_AGGREGATIONS, *ALL_TRANSFORMS, "coalesce", "case", "if", "cast",
                    "try_cast", "nullif", "concat", "concat_ws"})
IDENTIFIER = re.compile(r"^[A-Za-z_]\w*$", re.ASCII)


class Refused(Exception):
    """A LookML construct with no SLayer form; the message says why."""


class Folder:
    """Folds LookML's physical SQL by the datasource's identifier rules, collecting what no dialect can decide."""

    def __init__(self, dialect: SqlDialect | None) -> None:
        self.dialect = dialect
        self.undecidable: list[str] = []

    def fold(self, text: str, *, table: bool = False) -> str:
        found = fold_source_identifiers(text, dialect=self.dialect, masks=MASKS, table=table)
        self.undecidable += found.undecidable
        if found.unreadable:
            raise Refused(f"its SQL {text.strip()!r} does not parse, so its identifiers could not be read with the "
                          f"source's meaning")
        return found.text


def parses(text: str, *, dialect: str | None) -> exp.Expr:
    """``text`` (placeholders rendered) parsed as SQL; refused when it does not parse."""
    if has_liquid(text):
        raise Refused(f"its SQL {text.strip()!r} holds Liquid")
    try:
        tree = sqlglot.parse_one(render_probe_text(text), read=dialect)
    except (SqlglotError, ValueError) as exc:
        raise Refused(f"its SQL {text.strip()!r} does not parse ({type(exc).__name__})") from exc
    if tree is None:
        raise Refused(f"its SQL {text.strip()!r} is empty")
    return tree


def portable(text: str) -> str | None:
    """Why ``text`` is no expression SLayer runs on every database, else ``None``."""
    try:
        tree = sqlglot.parse_one(render_probe_text(text))
    except (SqlglotError, ValueError) as exc:
        return f"{text!r} does not parse ({type(exc).__name__})"
    for node in tree.find_all(exp.Func):
        if isinstance(node, _STRUCTURAL):
            continue
        name = (node.name if isinstance(node, exp.Anonymous) else node.sql_name()).lower()
        if name not in _KNOWN:
            return f"{name.upper()} is not a function SLayer runs on every database"
    problem = portable_problem(_VARIABLE_MASK.sub("0", text))
    return f"{text!r} is not portable SQL ({problem})" if problem else None


def bare_identifier(text: str) -> str | None:
    """The column ``text`` names when it is one unquoted identifier."""
    stripped = text.strip()
    return stripped if IDENTIFIER.match(stripped) else None


def wrapped(text: str) -> str:
    """``text`` as an operand: parenthesised unless it is one identifier or literal."""
    stripped = text.strip()
    if IDENTIFIER.match(stripped) or re.fullmatch(r"-?\d+(\.\d+)?|'[^']*'", stripped):
        return stripped
    return f"({stripped})"
