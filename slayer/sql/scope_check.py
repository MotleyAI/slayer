"""Scope-closure validator for generated SQL.

C1 (binding): every column qualifier binds to its own scope's FROM / JOIN sources.
C2 (projection): a reference into a CTE / derived table names a column it projects.
Sound on the generator's corpus: raises only on a provable leak (unqualified refs and
physical-table columns are unverifiable). Runs on post-mangle output (pre-mangle dotted
aliases would false-flag); ``allow_rls_correlation`` admits the session policy's
``_rls_src`` EXISTS reference. ``SLAYER_VALIDATE_SCOPES=1`` checks every emitted statement.
"""

from __future__ import annotations

import os
from typing import AbstractSet, Dict, FrozenSet, Optional

import sqlglot
from pydantic import BaseModel, ConfigDict
from sqlglot import exp
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers
from sqlglot.optimizer.scope import Scope, ScopeType, traverse_scope

from slayer.sql.naming import assert_unique_cte_names, dialect_folds_case
from slayer.sql.stage_wrapper import navigates_a_list

# ``session_policy._RLS_SRC``: the only legal correlated ref in post-RLS SQL.
_RLS_SRC = "_rls_src"

_ENV_FLAG = "SLAYER_VALIDATE_SCOPES"
_TRUTHY = frozenset({"1", "true", "yes", "on"})


class ScopeLeak(BaseModel):
    """A single provable out-of-scope reference."""

    model_config = ConfigDict(frozen=True)

    kind: str  # "unbound_table" | "unprojected_column"
    reference: str  # e.g. "regions.population"
    scope: str = ""  # human label of the leaking scope
    bound_sources: tuple[str, ...] = ()


class ScopeCheckResult(BaseModel):
    """Structured result of :func:`check_scope_closed`."""

    model_config = ConfigDict(frozen=True)

    closed: bool
    leaks: tuple[ScopeLeak, ...] = ()
    skipped: bool = False
    skip_reason: Optional[str] = None


class ScopeLeakError(AssertionError):
    """Raised by :func:`assert_scope_closed` when a statement is not closed."""


class CteOrderError(AssertionError):
    """A CTE reads a sibling declared later in its ``WITH`` (SQLite tolerates it, DuckDB rejects it)."""


def assert_dependency_ordered_ctes(sql: str, *, dialect: str = "postgres") -> None:
    """Raise :class:`CteOrderError` if a CTE reads a sibling declared later in its ``WITH`` (python.sql.arc42.md P6).

    Judges unqualified references against the nearest defining ``WITH``, folding names as the
    allocator does (``casefold`` would over-equate ``ß``/``ss``). A self reference is not flagged:
    it is indistinguishable from a CTE shadowing a same-named physical table."""
    ast = sqlglot.parse_one(sql, dialect=dialect)
    if ast is None:
        return
    fold = (lambda s: s.lower()) if dialect_folds_case(dialect) else (lambda s: s)
    for tbl in ast.find_all(exp.Table):
        if tbl.args.get("db") is not None or tbl.args.get("catalog") is not None:
            continue  # schema-qualified → physical, never a bare CTE reference
        name = fold(tbl.name)
        binding = _nearest_defining_with(tbl=tbl, name=name, fold=fold)
        if binding is None:
            continue
        with_node, positions = binding
        containing = _containing_cte_index(tbl=tbl, with_node=with_node)
        if containing is None:
            continue  # a main-body reference is always after every CTE
        if positions[name] > containing:
            raise CteOrderError(
                f"CTE at position {containing} in a WITH reads sibling "
                f"{tbl.name!r} declared later (position {positions[name]}); a "
                f"forward CTE reference is undeclared dependency order.\n"
                f"SQL:\n{sql}"
            )


def _cte_positions(*, with_node: exp.With, fold) -> Dict[str, int]:
    """CTE name (``fold``-normalised) → declaration index within ``with_node``."""
    return {
        fold(cte.alias_or_name): i
        for i, cte in enumerate(with_node.expressions)
    }


def _nearest_defining_with(*, tbl: exp.Table, name: str, fold):
    """The nearest ancestor ``WITH`` declaring CTE ``name`` (folded) with its position map, else ``None``."""
    node = tbl.parent
    while node is not None:
        if isinstance(node, exp.With):
            positions = _cte_positions(with_node=node, fold=fold)
            if name in positions:
                return node, positions
        node = node.parent
    return None


def _containing_cte_index(*, tbl: exp.Table, with_node: exp.With) -> Optional[int]:
    """Index of the ``with_node`` CTE whose body contains ``tbl``; ``None`` in the main query body."""
    node = tbl.parent
    while node is not None and node is not with_node:
        if isinstance(node, exp.CTE) and node.parent is with_node:
            for i, cte in enumerate(with_node.expressions):
                if cte is node:
                    return i
        node = node.parent
    return None


def check_scope_closed(
    sql: str, *, dialect: str = "postgres", allow_rls_correlation: bool = False,
    minted_columns: AbstractSet[str] = frozenset(),
) -> ScopeCheckResult:
    """Analyse ``sql`` into a :class:`ScopeCheckResult`; never raises for a leak. ``minted_columns``: the column
    names the statement minted, which a star exports only from a source projecting them."""
    ast = sqlglot.parse_one(sql, dialect=dialect)
    if ast is None:
        return ScopeCheckResult(closed=True, skipped=True, skip_reason="empty parse")
    # A qualifier binds only to a source the database resolves it to: quoted ``"_keys"`` is not ``_keys`` on Snowflake.
    # A table's implicit alias normalises as an alias (BigQuery folds ``Orders`` as an alias, not as a table).
    for tbl in ast.find_all(exp.Table):
        if not tbl.alias and isinstance(tbl.this, exp.Identifier):
            tbl.set("alias", exp.TableAlias(this=tbl.this.copy()))
    ast = normalize_identifiers(ast, dialect=dialect)

    leaks: list[ScopeLeak] = []
    seen: set = set()
    scopes = traverse_scope(ast)
    columns = _Columns(dialect=dialect, scopes={id(s.expression): s for s in scopes},
                       minted=frozenset(n.casefold() for n in minted_columns))
    for scope in scopes:
        for leak in _scope_leaks(scope, columns=columns, allow_rls_correlation=allow_rls_correlation):
            key = (leak.kind, leak.reference, leak.scope)
            if key not in seen:
                seen.add(key)
                leaks.append(leak)
    return ScopeCheckResult(closed=not leaks, leaks=tuple(leaks))


def assert_scope_closed(
    sql: str, *, dialect: str = "postgres", allow_rls_correlation: bool = False,
    minted_columns: AbstractSet[str] = frozenset(),
) -> None:
    """Raise :class:`ScopeLeakError` if ``sql`` is not scope-closed."""
    result = check_scope_closed(
        sql, dialect=dialect, allow_rls_correlation=allow_rls_correlation, minted_columns=minted_columns,
    )
    if result.leaks:
        raise ScopeLeakError(_format_leaks(result.leaks, sql))


def maybe_validate_scopes(sql: str, *, dialect: str = "postgres", allow_rls_correlation: bool = False,
                          minted_columns: AbstractSet[str] = frozenset()) -> None:
    """Run the closure, CTE-name and CTE-order checks iff ``SLAYER_VALIDATE_SCOPES`` is truthy (read per call)."""
    value = os.environ.get(_ENV_FLAG)
    if value is not None and value.strip().lower() in _TRUTHY:
        assert_scope_closed(sql=sql, dialect=dialect, allow_rls_correlation=allow_rls_correlation,
                            minted_columns=minted_columns)
        assert_unique_cte_names(sql=sql, dialect=dialect)
        assert_dependency_ordered_ctes(sql=sql, dialect=dialect)


def _scope_leaks(scope: Scope, *, columns: "_Columns", allow_rls_correlation: bool) -> list[ScopeLeak]:
    label = _scope_label(scope)
    bound = tuple(scope.sources.keys())
    return [
        ScopeLeak(kind=kind, reference=_ref(col), scope=label, bound_sources=bound)
        for col in scope.columns
        if (kind := _leak_kind(scope, col, columns=columns, allow_rls_correlation=allow_rls_correlation)) is not None
    ]


def _leak_kind(scope: Scope, col: exp.Column, *, columns: "_Columns", allow_rls_correlation: bool) -> Optional[str]:
    """C1 ``unbound_table`` (qualifier not bound here), C2 ``unprojected_column`` (an inner SELECT does not project
    the name), else ``None``."""
    qualifier = col.table
    if not qualifier or _array_joined(col, qualifier):
        return None  # unverifiable without a schema
    source = _resolve_source(scope=scope, qualifier=qualifier)
    if source is None:
        source = _resolve_correlated(scope=scope, qualifier=qualifier)
    if source is None and columns.dialect in _NAVIGATING:
        owner = _navigated_owner(scope, col)
        if owner is not None:
            return _navigation_leak(owner, col, columns=columns)
    if source is None:
        return None if allow_rls_correlation and qualifier == _RLS_SRC else "unbound_table"
    if isinstance(source, Scope) and not columns.projects(source, col.name):
        return "unprojected_column"
    return None


#: Databases where ``alias.column.key`` reads into a column of a bound source (Redshift ``SUPER``), not a schema.
_NAVIGATING = frozenset({"redshift"})


def _navigated_owner(scope: Scope, col: exp.Column):
    """The bound source ``col``'s leading part names, which ``col`` navigates a column of; ``None`` if unbound."""
    owner = col.db
    if not owner:
        return None
    found = _resolve_source(scope=scope, qualifier=owner)
    return found if found is not None else _resolve_correlated(scope=scope, qualifier=owner)


def _navigation_leak(owner: object, col: exp.Column, *, columns: "_Columns") -> Optional[str]:
    """C2 when ``owner`` is an inner SELECT not projecting the navigated column, else ``None``."""
    if isinstance(owner, Scope) and not columns.projects(owner, col.table):
        return "unprojected_column"
    return None


def _array_joined(col: exp.Column, qualifier: str) -> bool:
    """Whether a SELECT enclosing ``col`` ClickHouse-``ARRAY JOIN``s ``… AS qualifier`` (unverifiable without a schema)."""
    select = col.find_ancestor(exp.Select)
    while select is not None:
        joins = select.args.get("joins") or []
        if any(j.args.get("kind") == "ARRAY" and isinstance(j.this, exp.Alias) and j.this.alias == qualifier
               for j in joins):
            return True
        select = select.find_ancestor(exp.Select)
    return False


def _resolve_source(scope: Scope, qualifier: str):
    """``qualifier`` among the scope's sources, both read as the dialect reads them (normalised by the caller)."""
    return scope.sources.get(qualifier)


def _resolve_correlated(scope: Scope, qualifier: str):
    """Resolve ``qualifier`` in ancestor scopes across expression-subquery, table-function (``UNNEST``) and
    ``LATERAL`` boundaries only (where SQL permits correlation); any other derived table sees nothing of its parent."""
    current = scope
    while current.parent is not None:
        kind = current.scope_type
        lateral = _is_lateral(current)
        current = current.parent
        if kind in (ScopeType.SUBQUERY, ScopeType.UDTF) or lateral:
            source = _resolve_source(scope=current, qualifier=qualifier)
            if source is not None:
                return source
        elif kind != ScopeType.DERIVED_TABLE:
            break
    return None


def _is_lateral(scope: Scope) -> bool:
    """A ``LATERAL (…)`` derived table, or one navigating a list (Redshift ``FROM x.list AS e AT i``): it reads the
    FROM items before it."""
    wrapper = scope.expression.parent
    return (isinstance(wrapper, exp.Subquery) and isinstance(wrapper.parent, exp.Lateral)) or navigates_a_list(
        scope.expression)


#: Databases whose column names are case-insensitive though sqlglot normalises them case-sensitively.
_CASE_INSENSITIVE_COLUMNS = frozenset({"mysql"})


class _Columns(BaseModel):
    """Column-name resolution over one normalised statement: names match as ``dialect``'s database resolves them."""

    model_config = ConfigDict(arbitrary_types_allowed=True, frozen=True)

    dialect: str
    #: Each scope by ``id`` of its expression.
    scopes: Dict[int, Scope]
    #: The column names the statement minted, case-folded (no declared name equals one in any case).
    minted: FrozenSet[str] = frozenset()

    def key(self, name: str) -> str:
        return name.lower() if self.dialect in _CASE_INSENSITIVE_COLUMNS else name

    def projects(self, inner: Scope, name: str) -> bool:
        """Whether ``inner`` projects ``name``; a star exports what its ``EXCEPT`` list keeps, a minted name only
        from a source projecting it."""
        expr = inner.expression
        if inner.scope_type == ScopeType.UDTF:
            # A table function (``UNNEST``, ``LATERAL (…)``): its alias's column list, else its subquery's outputs.
            named = self._udtf_alias_names(expr)
            if named is not None:
                return self.key(name) in named
            if not (isinstance(expr, exp.Lateral) and isinstance(expr.this, exp.Subquery)):
                return True  # unverifiable without the function's signature
            expr = expr.this.this
        alias = expr.parent.args.get("alias") if isinstance(expr.parent, (exp.CTE, exp.Subquery)) else None
        if isinstance(alias, exp.TableAlias) and alias.columns:
            return self.key(name) in {self.key(c.name) for c in alias.columns}  # ``n(k)`` renames the outputs
        while isinstance(expr, exp.SetOperation):
            expr = expr.this  # left leg carries the public output names
        return self._selects_project(expr, name)

    def _udtf_alias_names(self, expr: exp.Expr) -> Optional[set[str]]:
        """A table function's alias column names; ``None`` without a column list."""
        alias = expr.args.get("alias")
        if not (isinstance(alias, exp.TableAlias) and alias.columns and alias.this is not None):
            return None
        # ``WITH ORDINALITY AS u(value, pos)``: the offset is the alias's last column.
        offset = expr.args.get("offset") if isinstance(expr, exp.Unnest) else None
        named = [*alias.columns, *([offset] if isinstance(offset, exp.Identifier) else [])]
        return {self.key(c.name) for c in named}

    def _selects_project(self, select: exp.Expr, name: str) -> bool:
        wanted = self.key(name)
        explicit: set = set()
        for projection in getattr(select, "selects", None) or []:
            star = _star_of(projection)
            if star is None:
                explicit.add(self.key(projection.alias_or_name))
            elif self._star_projects(select=select, projection=projection, star=star, name=name):
                return True
        return wanted in explicit

    def _star_projects(self, select: exp.Expr, projection: exp.Expr, star: exp.Star, name: str) -> bool:
        """Whether ``star`` exports ``name`` after its ``EXCEPT`` and ``RENAME`` lists."""
        wanted = self.key(name)
        excluded = {self.key(_identifier_name(x)) for x in (star.args.get("except_") or [])}
        if wanted in excluded:
            return False
        renames = {self.key(r.alias): _identifier_name(r.this) for r in (star.args.get("rename") or [])}
        if wanted in renames:
            source = renames[wanted]
            return self.key(source) not in excluded and self._star_exports(
                select=select, projection=projection, name=source)
        if wanted in {self.key(source) for source in renames.values()}:
            return False
        return self._star_exports(select=select, projection=projection, name=name)

    def _star_exports(self, select: exp.Expr, projection: exp.Expr, name: str) -> bool:
        """Whether star ``projection`` of ``select`` exports ``name``: any plain name (unverifiable without a schema);
        a minted one only from a source of ``select`` projecting it."""
        scope = self.scopes.get(id(select))
        if name.casefold() not in self.minted or scope is None:
            return True
        qualifier = projection.table if isinstance(projection, exp.Column) else ""
        if qualifier:
            source = scope.sources.get(qualifier)
            sources = [] if source is None else [source]
        else:
            sources = [source for _, source in scope.selected_sources.values()]
        if qualifier and not sources:
            return True  # unbound: C1's concern
        return any(isinstance(s, Scope) and self.projects(s, name) for s in sources)


def _star_of(projection: exp.Expr) -> Optional[exp.Star]:
    if isinstance(projection, exp.Star):
        return projection
    if isinstance(projection, exp.Column) and isinstance(projection.this, exp.Star):
        return projection.this
    return None


def _identifier_name(node: exp.Expr) -> str:
    return node.name if isinstance(node, (exp.Column, exp.Identifier)) else node.sql()


def _ref(col: exp.Column) -> str:
    return f"{col.table}.{col.name}"


def _scope_label(scope: Scope) -> str:
    node = scope.expression
    parent = node.parent
    if isinstance(parent, exp.CTE):
        return f"CTE {parent.alias}"
    if isinstance(parent, exp.Subquery) and parent.alias:
        return f"subquery {parent.alias}"
    if parent is None:
        return "top-level SELECT"
    return "SELECT"


def _format_leaks(leaks: tuple[ScopeLeak, ...], sql: str) -> str:
    header = f"Scope not closed — {len(leaks)} out-of-scope reference(s):"
    body = [
        f"  - [{leak.kind}] {leak.reference} in {leak.scope} "
        f"(bound sources: {list(leak.bound_sources)})"
        for leak in leaks
    ]
    return "\n".join([header, *body, f"SQL:\n{sql}"])
