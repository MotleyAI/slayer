"""Oracle emission helpers: the server release a dry run sees, the emitted tree, and where a predicate stands."""

from __future__ import annotations

import re

from typing import Any, Optional

import pytest
import sqlglot
from sqlglot import exp
from sqlglot.expressions.core import Expr, Expression

from tests._dev2120_fixtures import patch_profile

#: The live-tested releases as the server reports them; ``None`` is an unknown release.
RELEASES: dict[str, tuple[int, int, int]] = {"18c": (18, 4, 0), "21c": (21, 3, 0), "23ai": (23, 5, 0)}
BEFORE_21 = ("18c",)
FROM_21 = ("21c", "23ai")
BEFORE_23 = ("18c", "21c")
#: Each release plus an unknown one.
EVERY = (*RELEASES, None)


def at_release(monkeypatch: pytest.MonkeyPatch, release: Optional[str]) -> None:
    """The server-profile probe reports ``release`` (``None``: unknown)."""
    patch_profile(monkeypatch, version=None if release is None else RELEASES[release])


def release_id(release: Any) -> str:
    return "unknown" if release is None else str(release)


def oracle_tree(sql: str) -> Expression:
    parsed = sqlglot.parse_one(sql, read="oracle")
    assert isinstance(parsed, Expression)
    return parsed


def in_condition_position(node: Expr) -> bool:
    """WHERE / HAVING / JOIN ON / CASE WHEN condition, or an operand of a connective."""
    child, parent = node, node.parent
    while isinstance(parent, exp.Paren):
        child, parent = parent, parent.parent
    if isinstance(parent, (exp.Where, exp.Having, exp.Connector, exp.Not)):
        return True
    if isinstance(parent, exp.Join):
        return child.arg_key == "on"
    return isinstance(parent, exp.If) and child.arg_key == "this"


def _is_predicate(node: Expr) -> bool:
    if isinstance(node.parent, exp.Escape) and node.arg_key == "this":
        return False
    return isinstance(node, (exp.Predicate, exp.Connector, exp.Not, exp.Escape, exp.RegexpLike))


def predicates_as_values(tree: Expression) -> list[Expr]:
    """Predicates standing where a value is read (Oracle before 23ai has no boolean value)."""
    return [n for n in tree.walk() if _is_predicate(n) and not in_condition_position(n)]


def boolean_types(tree: Expression) -> list[Expr]:
    """``BOOLEAN`` types and ``TRUE`` / ``FALSE`` literals."""
    return [n for n in tree.walk() if isinstance(n, exp.Boolean)
            or (isinstance(n, exp.DataType) and n.this is exp.DataType.Type.BOOLEAN)]


def projection(tree: Expression, alias: str = "v") -> Expression:
    """The outermost SELECT's projected expression named ``alias``, unwrapped from its alias."""
    assert isinstance(tree, exp.Select), tree.sql(dialect="oracle")
    for select in tree.selects:
        if select.alias_or_name == alias:
            value = select.this if isinstance(select, exp.Alias) else select
            assert isinstance(value, Expression)
            return value
    raise AssertionError(f"no projection {alias!r} in {tree.sql(dialect='oracle')}")


def trunc_masks(tree: Expression) -> list[str]:
    """Each truncation's format mask, as its Oracle rendering spells it (``TRUNC(…, '<mask>')``)."""
    truncs = calls(tree, "TRUNC") + list(tree.find_all(exp.DateTrunc, exp.TimestampTrunc))
    found = (re.search(r"'(\w+)'\)$", t.sql(dialect="oracle")) for t in truncs)
    return [m.group(1).upper() for m in found if m]


def calls(tree: Expression, name: str) -> list[exp.Func]:
    """Calls of function ``name`` (sqlglot's own node or an anonymous one)."""
    upper = name.upper()
    return [n for n in tree.find_all(exp.Func)
            if (isinstance(n, exp.Anonymous) and str(n.this).upper() == upper) or n.sql_name() == upper]
