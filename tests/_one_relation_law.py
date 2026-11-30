"""Harness law (python.sql.arc42.md §3.11): each distinct relation is emitted once per statement.

Every statement ``build_planned_statement`` returns is checked: two CTEs of one WITH whose definitions
(body, column list, quoting) are equal once the CTEs each reads are themselves shared are a violation. A
recursive WITH is exempt: every entry hoisted from it is recursive. Violations are kept for the fixture to fail on.
"""

from __future__ import annotations

import functools
import inspect
import sys
from typing import Any, Callable, Dict, List, Optional, Tuple

import pytest
from sqlglot import exp

from tests import _statement_render_law as render_law

#: The statement builders whose returned ``.statement`` is checked.
TARGETS: tuple[tuple[str, str], ...] = (
    ("slayer.sql.generator", "build_planned_statement"),
)

GUARD_MARK = "__one_relation_law__"

_VIOLATIONS: list[str] = []


def take_violations() -> list[str]:
    """The violations recorded since the last call (cleared)."""
    found = list(_VIOLATIONS)
    _VIOLATIONS.clear()
    return found


def _key(ident: exp.Identifier) -> str:
    return ident.name if ident.quoted else ident.name.lower()


def _visible(node: exp.Expr, *, prev: exp.Expr) -> set[str]:
    """The CTE keys a WITH held by ``node`` makes visible to its child ``prev``, by SQL scoping."""
    if isinstance(node, exp.With):
        names = [_key(c.args["alias"].this) for c in node.expressions]
        if node.args.get("recursive"):
            return set(names)
        return set(names[:next(i for i, c in enumerate(node.expressions) if c is prev)])
    with_ = node.args.get("with_")
    if not isinstance(with_, exp.With) or with_ is prev:
        return set()
    return {_key(c.args["alias"].this) for c in with_.expressions}


def _locally_defined(table: exp.Table, *, key: str) -> bool:
    """``table`` binds to a WITH nested inside the body it was copied from, not to the enclosing one."""
    prev: exp.Expr = table
    node = table.parent
    while node is not None:
        if key in _visible(node, prev=prev):
            return True
        prev, node = node, node.parent
    return False


def _canonical_body(cte: exp.CTE, *, visible: List[str], survivor: Dict[str, str]) -> exp.Expr:
    """``cte``'s body with every reference to a visible sibling read through ``survivor``, qualifiers included."""
    body = cte.this.copy()
    renamed: Dict[str, str] = {}
    for table in list(body.find_all(exp.Table)):
        if table.args.get("db") is not None or not isinstance(table.this, exp.Identifier):
            continue
        key = _key(table.this)
        if key not in visible or _locally_defined(table, key=key):
            continue
        target = survivor.get(key, key)
        alias = table.args.get("alias")
        alias_key = _key(alias.this) if isinstance(alias, exp.TableAlias) and alias.this else None
        table.set("this", exp.to_identifier(target, quoted=table.this.quoted or None))
        if alias_key is None or alias_key == key:
            table.set("alias", None)
            renamed[key] = target
    for column in body.find_all(exp.Column):
        qualifier = column.args.get("table")
        if isinstance(qualifier, exp.Identifier) and _key(qualifier) in renamed:
            column.set("table", exp.to_identifier(renamed[_key(qualifier)], quoted=qualifier.quoted or None))
    return body


def _with_twins(with_: exp.With) -> List[Tuple[str, str]]:
    if with_.args.get("recursive"):
        return []
    names = [_key(c.args["alias"].this) for c in with_.expressions]
    survivor: Dict[str, str] = {}
    kept: List[Tuple[Tuple[Any, ...], str]] = []
    twins: List[Tuple[str, str]] = []
    for i, cte in enumerate(with_.expressions):
        ident = cte.args["alias"].this
        key = _key(ident)
        visible = names[:i]
        columns = tuple(c.copy() for c in (cte.args["alias"].columns or []))
        definition = (_canonical_body(cte, visible=visible, survivor=survivor), columns, bool(ident.quoted))
        match = next((name for seen, name in kept if seen == definition), None)
        if match is None:
            kept.append((definition, key))
        else:
            survivor[key] = match
            twins.append((ident.name, match))
    return twins


def twin_relations(statement: exp.Expr) -> List[Tuple[str, str]]:
    """``(twin, first)`` for every CTE of ``statement`` defined equal to an earlier CTE of its WITH."""
    return [pair for with_ in statement.find_all(exp.With) for pair in _with_twins(with_)]


def check(statement: exp.Expr, *, where: str) -> None:
    """Record a violation for every twin relation of ``statement``."""
    twins = twin_relations(statement)
    if twins:
        listed = ", ".join(f"{twin!r} = {first!r}" for twin, first in twins)
        _VIOLATIONS.append(f"{where} emitted a relation twice (sql P11): {listed}")


def guard_builder(fn: Callable, *, where: str) -> Callable:
    """``fn`` with the ``.statement`` of what it returns checked."""
    @functools.wraps(fn)
    def guarded(*args, **kwargs):
        built = fn(*args, **kwargs)
        check(built.statement, where=where)
        return built
    setattr(guarded, GUARD_MARK, where)
    return guarded


def install(mp: pytest.MonkeyPatch) -> list[str]:
    """Guard every present target (and its by-name imports); returns the targets that could not be resolved."""
    missing: list[str] = []
    for module_name, qualname in TARGETS:
        target: Optional[tuple[Any, str, Callable]] = render_law.resolve(module_name, qualname)
        if target is None:
            missing.append(f"{module_name}.{qualname}")
            continue
        owner, attr, fn = target
        guarded = guard_builder(fn, where=f"{module_name}.{qualname}")
        mp.setattr(owner, attr, guarded)
        if inspect.ismodule(owner):
            for mod_name, mod in sys.modules.copy().items():
                if mod_name.startswith("slayer.") and vars(mod).get(attr) is fn:
                    mp.setattr(mod, attr, guarded)
    return missing


__all__ = ["GUARD_MARK", "TARGETS", "check", "guard_builder", "install", "take_violations", "twin_relations"]
