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
    outputs: dict[int, set[str]] = {}
    for scope in traverse_scope(statement):  # inner scopes first
        yield from _references(scope, outputs=outputs)


def _references(scope: Scope, *, outputs: dict[int, set[str]]) -> Iterator[Any]:
    """The identifiers of ``scope`` naming an introduced name (a CTE read by name, a qualifier naming an alias, a
    column of a derived source's or the select's own introduced outputs); records the scope's own outputs."""
    for table in scope.tables:
        if not table.args.get("db") and isinstance(_source(scope, table.name), Scope):
            yield table.this
    renamed: set[int] = set()
    for read in scope.columns:
        for identifier in _read_references(read, scope=scope, outputs=outputs):
            if identifier is read.this:
                renamed.add(id(read))
            yield identifier
    own = _aliased(scope.expression) | {
        e.name for e in getattr(scope.expression, "selects", ()) if isinstance(e, exp.Column) and id(e) in renamed}
    outputs[id(scope.expression)] = own
    for read in _alias_reads(scope.expression, own=own):
        yield read.this


def _read_references(read: exp.Column, *, scope: Scope, outputs: dict[int, set[str]]) -> Iterator[Any]:
    """``read``'s identifiers that name an introduced name; a read of a physical source keeps its name."""
    qualifier = read.args.get("table")
    if qualifier is None:
        if any(read.name in _outputs(s, outputs) for s in scope.sources.values() if isinstance(s, Scope)):
            yield read.this
        return
    if read.args.get("db"):
        return
    source = _source(scope, read.table)
    if isinstance(source, Scope):
        if read.name in _outputs(source, outputs):
            yield read.this
        yield qualifier
    elif source is not None and not (isinstance(source, exp.Table) and not source.alias):
        yield qualifier  # an alias SLayer gave a table or a table function


def _outputs(scope: Scope, outputs: dict[int, set[str]]) -> set[str]:
    """The introduced output names of a derived source (a set operation: its first branch's)."""
    query = scope.expression
    while isinstance(query, exp.SetOperation):
        query = query.left
    return outputs.get(id(query), _aliased(query))


def _alias_reads(select: Any, *, own: set[str]) -> Iterator[exp.Column]:
    """The unqualified ORDER BY and GROUP BY columns of ``select`` naming one of its own outputs."""
    for key in ("order", "group"):
        clause = select.args.get(key) if isinstance(select, exp.Select) else None
        if clause is not None:
            yield from (c for c in clause.find_all(exp.Column)
                        if not c.args.get("table") and c.name in own and c.find_ancestor(exp.Select) is select)


def _aliased(query: Any) -> set[str]:
    """The output names ``query`` gives with ``AS``."""
    return {e.alias for e in getattr(query, "selects", ()) if isinstance(e, exp.Alias)}


def _source(scope: Optional[Scope], name: str) -> Any:
    """The source ``name`` reads in ``scope`` or an enclosing one, else ``None``."""
    while scope is not None:
        if name in scope.sources:
            return scope.sources[name]
        scope = scope.parent
    return None
