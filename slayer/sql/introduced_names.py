"""The names a statement introduces (aliases, CTE and derived-table names and their columns) and the references to
them; a physical table, and a column read from one, are never among them."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from typing import Any, Optional

from sqlglot import exp
from sqlglot.expressions.core import Expression
from sqlglot.optimizer.scope import Scope, traverse_scope

__all__ = ["rename_introduced"]


def rename_introduced(statement: Expression, *, rename: Callable[[str], Optional[str]]) -> Expression:
    """A copy of ``statement`` with each introduced name, and each reference to one, respelled by ``rename`` (``None``
    keeps it)."""
    out = statement.copy()
    seen: set[int] = set()
    for identifier in list(_introduced(out)):  # NOSONAR(S7504) — every target read before any is renamed
        if not isinstance(identifier, exp.Identifier) or id(identifier) in seen:
            continue
        seen.add(id(identifier))
        new = rename(identifier.name)
        if new is not None:
            identifier.set("this", new)
    return out


def _introduced(statement: Expression) -> Iterator[Any]:
    for alias in statement.find_all(exp.Alias):
        yield alias.args.get("alias")
    for table_alias in statement.find_all(exp.TableAlias):
        yield table_alias.this
        yield from table_alias.columns
    for scope in traverse_scope(statement):
        yield from _references(scope)


def _references(scope: Scope) -> Iterator[Any]:
    """The identifiers of ``scope`` naming an introduced name: a CTE read by name, a qualifier naming an alias, and a
    column of a derived source or of the select's own aliases."""
    for table in scope.tables:
        if not table.args.get("db") and isinstance(_source(scope, table.name), Scope):
            yield table.this
    own: set[str] = set(getattr(scope.expression, "named_selects", ()))
    for column in _alias_reads(scope.expression, own=own):
        yield column.this
    derived = [s for s in scope.sources.values() if isinstance(s, Scope)]
    for column in scope.columns:
        yield from _column_references(column, scope=scope, own=own, derived=derived)


def _column_references(column: exp.Column, *, scope: Scope, own: set[str], derived: list[Scope]) -> Iterator[Any]:
    """``column``'s identifiers that name an introduced name."""
    qualifier = column.args.get("table")
    if qualifier is None:
        if column.name in own or any(column.name in _selects(s) for s in derived):
            yield column.this
        return
    if column.args.get("db"):
        return
    source = _source(scope, column.table)
    if isinstance(source, Scope):
        yield column.this
        yield qualifier
    elif isinstance(source, exp.Table) and source.alias:
        yield qualifier


def _alias_reads(select: Any, *, own: set[str]) -> Iterator[exp.Column]:
    """The unqualified ORDER BY and GROUP BY columns of ``select`` naming one of its own select aliases."""
    for key in ("order", "group"):
        clause = select.args.get(key) if isinstance(select, exp.Select) else None
        if clause is not None:
            yield from (c for c in clause.find_all(exp.Column)
                        if not c.args.get("table") and c.name in own and c.find_ancestor(exp.Select) is select)


def _source(scope: Optional[Scope], name: str) -> Any:
    """The source ``name`` reads in ``scope`` or an enclosing one, else ``None``."""
    while scope is not None:
        if name in scope.sources:
            return scope.sources[name]
        scope = scope.parent
    return None


def _selects(scope: Scope) -> set[str]:
    return set(getattr(scope.expression, "named_selects", ()))
