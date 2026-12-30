"""Harness law (python.sql.arc42.md §3.11): each distinct relation is emitted once per statement.

Every statement ``build_planned_statement`` returns is checked: two CTEs of one WITH whose definitions
(body, column list, quoting) are equal once the CTEs each reads are themselves shared are a violation. A
recursive WITH is exempt: every entry hoisted from it is recursive. Violations are kept for the fixture to fail on.
"""

from __future__ import annotations

import functools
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
_GUARDS = render_law.LawGuards()


def armed() -> bool:
    return _GUARDS.armed


def arm() -> None:
    _GUARDS.armed = True


def disarm() -> None:
    _GUARDS.armed = False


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


def _source_key(source: exp.Expr) -> Optional[str]:
    alias = source.args.get("alias")
    ident = alias.this if isinstance(alias, exp.TableAlias) else None
    if ident is None and isinstance(source, exp.Table):
        ident = source.this
    return _key(ident) if isinstance(ident, exp.Identifier) else None


def _sources(select: exp.Expr) -> List[exp.Expr]:
    from_ = select.args.get("from_")
    return [*([from_.this] if isinstance(from_, exp.From) else []), *(j.this for j in select.args.get("joins") or [])]


def _bound_source(ref: exp.Column) -> Optional[exp.Expr]:
    """The source ``ref``'s qualifier binds to, by SQL scoping."""
    qualifier = ref.args.get("table")
    if not isinstance(qualifier, exp.Identifier):
        return None
    node = ref.parent
    while node is not None:
        if isinstance(node, exp.Select):
            source = next((s for s in _sources(node) if _source_key(s) == _key(qualifier)), None)
            if source is not None:
                return source
        node = node.parent
    return None


def _canonical_body(cte: exp.CTE, *, visible: List[str], survivor: Dict[str, str]) -> exp.Expr:
    """``cte``'s body with every reference to a visible sibling read through ``survivor``, with the qualifiers
    bound to it; one whose new name another source in its scope already holds keeps its old name as its alias."""
    body = cte.this.copy()
    bound = [(ref, _bound_source(ref)) for ref in body.find_all(exp.Column)]
    renamed: Dict[int, exp.Identifier] = {}
    for table in list(body.find_all(exp.Table)):
        if table.args.get("db") is not None or not isinstance(table.this, exp.Identifier):
            continue
        key = _key(table.this)
        if key not in visible or _locally_defined(table, key=key):
            continue
        old = table.this
        new = exp.to_identifier(survivor.get(key, key), quoted=old.quoted or None)
        alias = table.args.get("alias")
        alias_key = _key(alias.this) if isinstance(alias, exp.TableAlias) and alias.this else None
        table.set("this", new)
        if alias_key is not None and alias_key != key:
            continue
        select = table.parent_select
        scopes = select.find_all(exp.Select) if select is not None else ()
        if _key(new) in {_source_key(s) for scope in scopes for s in _sources(scope) if s is not table}:
            table.set("alias", exp.TableAlias(this=old.copy()))
            continue
        table.set("alias", None)
        renamed[id(table)] = new
    for ref, source in bound:
        if source is not None and id(source) in renamed:
            ref.set("table", renamed[id(source)].copy())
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
        if _GUARDS.armed:
            check(built.statement, where=where)
        return built
    setattr(guarded, GUARD_MARK, where)
    return guarded


def install(mp: pytest.MonkeyPatch) -> list[str]:
    """Guard every present target (and its by-name imports); idempotent. Returns the targets that could not be
    resolved."""
    missing: list[str] = []
    for module_name, qualname in TARGETS:
        target: Optional[tuple[Any, str, Callable]] = render_law.resolve(module_name, qualname)
        if target is None:
            missing.append(f"{module_name}.{qualname}")
            continue
        owner, attr, _ = target
        _GUARDS.guard(mp, owner=owner, attr=attr, wrap=functools.partial(guard_builder, where=f"{module_name}.{qualname}"))
    _GUARDS.guard_copies(mp)
    return missing


__all__ = [
    "GUARD_MARK", "TARGETS", "arm", "armed", "check", "disarm", "guard_builder", "install", "take_violations",
    "twin_relations",
]
