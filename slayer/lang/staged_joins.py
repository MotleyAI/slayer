"""A naked aggregate over a written join keeps SQL's meaning: its ``SELECT`` read over the join's raw rows
(lang/measures › An ordinary aggregate over rows a join may have repeated is warned)."""

from __future__ import annotations

from typing import Any, Callable, Dict, List, Optional, Set, Tuple

from pydantic import BaseModel

from slayer.core.enums import duplicate_sensitive
from slayer.core.errors import AggArgumentError, SlayerSqlColumnError
from slayer.core.syntax import (
    SUBQUERY_NODES, AggCall, AggOf, Cte, DerivedTable, DottedRef, GroupBy, GroupingElement, JoinedTable, Ref,
    SelectItem, SqlExpr, SqlName, SqlOption, SqlOptions, SqlQuery, SqlSelect, StarSource, TableName, UnnestTable,
    WindowCall, canonical_metric_text, map_refs,
)
from slayer.lang.bind import aggregate_expression

#: Calls that aggregate nothing of their own.
_NOT_AGGREGATIONS = frozenset({"METRIC", "GROUPING"})


def naked_aggregates(tree: Any, *, every: bool = False) -> List[str]:
    """The duplicate-sensitive aggregates ``tree`` holds outside ``AGG(…)``, as written, in order; ``every``: the
    others reading a column too."""
    out: List[str] = []
    _naked(tree, out=out, every=every)
    return out


def _naked(node: Any, *, out: List[str], every: bool) -> None:
    if isinstance(node, AggOf) or isinstance(node, SUBQUERY_NODES):
        return
    if isinstance(node, AggCall) and node.agg.upper() not in _NOT_AGGREGATIONS and _reads_a_column(node) and (
            every or not node.distinct and duplicate_sensitive(node.agg)):
        out.append(canonical_metric_text(node))
    for child in _children(node):
        _naked(child, out=out, every=every)


def _reads_a_column(node: AggCall) -> bool:
    """Whether ``node`` aggregates a column's rows itself; an aggregate over aggregates reads their groups."""
    return any(isinstance(n, (Ref, DottedRef)) and not _star(n) for n in _row_level((node.source, *node.args)))


def _row_level(node: Any) -> List[Any]:
    """``node``'s nodes outside any aggregate it holds."""
    if isinstance(node, (AggCall, AggOf)):
        return []
    out = [node] if isinstance(node, BaseModel) else []
    for child in _children(node):
        out.extend(_row_level(child))
    return out


def _star(node: Any) -> bool:
    return isinstance(node, StarSource) or (isinstance(node, DottedRef) and node.parts[-1] == "*")


def _children(node: Any) -> List[Any]:
    if isinstance(node, (tuple, list)):
        return list(node)
    if isinstance(node, BaseModel):
        return [getattr(node, f) for f in type(node).model_fields]
    return []


def _walk(node: Any) -> List[Any]:
    out = [node] if isinstance(node, BaseModel) else []
    for child in _children(node):
        out.extend(_walk(child))
    return out


class Staged(BaseModel):
    """A ``SELECT`` read over its join's raw rows: the rewritten query, each of its select items' naked aggregates as
    written, how each item whose text or alias the rewrite changed is shown (as written), and each raw-row column's
    reference as written."""

    query: Any
    aggregates: Dict[int, List[str]]
    #: The raw-row subquery, when the ``SELECT`` was restated over one.
    rows: Any = None
    shown: Dict[int, str] = {}
    columns: Dict[str, str] = {}


def reads_raw_rows(query: SqlQuery) -> bool:
    """Whether ``query`` is a ``SELECT`` over a written join holding a naked duplicate-sensitive aggregate."""
    select = query.body
    return isinstance(select, SqlSelect) and isinstance(select.source, JoinedTable) and _stageable(query) \
        and any(naked_aggregates(t) for t in _trees(query))


def unwrapped_query(query: SqlQuery) -> Optional[Staged]:
    """A ``native_names`` ``SELECT`` that does not read its join's raw rows, each ``AGG(<aggregate>)`` read as its
    aggregate; ``None`` when it holds none."""
    if not isinstance(query.body, SqlSelect) or not _native_names(query) or reads_raw_rows(query):
        return None
    return _unwrapped_query(query)


def staged_join(query: SqlQuery, *, mint: Any, column_of: Callable[[Any], Optional[int]]) -> Optional[Staged]:
    """``query``, a ``SELECT`` over a written join holding a naked duplicate-sensitive aggregate, as the same
    ``SELECT`` over the join's raw rows — ``FROM`` and ``WHERE`` in a subquery projecting every column the rest reads,
    each measure and ``AGG(<aggregate>)`` counted once through it; ``None`` when it holds none (``mint`` names the
    subquery, ``column_of`` gives the join's column a reference names). Under ``native_names`` the raw rows are a
    CTE read natively."""
    if not reads_raw_rows(query):
        return None
    select = query.body
    native = _native_names(query)
    name = mint(_relation_names(select.source) | {c.name.name.casefold() for c in query.ctes})
    rewriter = _Rewriter(relation=name, aliases={i.alias.name.casefold() for i in select.items if i.alias},
                         native=native, relations=_relation_names(select.source), column_of=column_of)
    items = []
    aggregates: Dict[int, List[str]] = {}
    shown: Dict[int, str] = {}
    for item in select.items:
        assert item.expr is not None
        staged, written = _staged_item(item, rewriter=rewriter, native=native)
        if written is not None:
            shown[len(items)] = written
        aggregates[len(items)] = naked_aggregates(item.expr.tree)
        items.append(staged)
    group_by = rewriter.group_by(select.group_by)
    having = rewriter.expr(select.having, outer=True) if select.having is not None else None
    qualify = rewriter.expr(select.qualify, outer=True) if select.qualify is not None else None
    order = tuple(o.model_copy(update={"expr": rewriter.expr(o.expr, outer=True)}) for o in query.order_by)
    inner = SqlQuery(extensions=query.extensions, settings=_NATIVE if native else None,
                     body=SqlSelect(items=(*rewriter.projected, *rewriter.exposed.values()), source=select.source,
                                    where=select.where))
    rows = TableName(parts=(SqlName(name=name),)) if native else DerivedTable(query=inner, alias=SqlName(name=name))
    outer = select.model_copy(update={"items": tuple(items), "where": None, "source": rows, "group_by": group_by,
                                      "having": having, "qualify": qualify})
    ctes = (*query.ctes, Cte(name=SqlName(name=name), query=inner)) if native else query.ctes
    return Staged(query=query.model_copy(update={"body": outer, "order_by": order, "extensions": (), "ctes": ctes}),
                  aggregates=aggregates, shown=shown, columns=rewriter.written, rows=inner)


def _staged_item(item: SelectItem, *, rewriter: "_Rewriter", native: bool) -> Tuple[SelectItem, Optional[str]]:
    """``item`` reading the raw rows, and how it is shown (as written) when its text or alias changed."""
    assert item.expr is not None
    alias, written = item.alias, None
    if alias is None and isinstance(item.expr.tree, (Ref, DottedRef)):
        alias = SqlName(name=_default_name(item.expr))  # the output name its column reference gave it
        written = item.expr.text
    expr = rewriter.expr(item.expr, outer=False)
    if native:  # read as written: its text is its native entry, its name still the one written
        written = item.expr.text if item.alias is None else written
        expr = expr.model_copy(update={"unbound": item.expr.unbound or item.expr.text})
    else:
        expr = expr.model_copy(update={"text": item.expr.text, "unbound": item.expr.unbound})
    return item.model_copy(update={"expr": expr, "alias": alias}), written


_NATIVE = SqlOptions(entries=(SqlOption(key=SqlName(name="native_names"), value=True),))


def _unwrapped_query(query: SqlQuery) -> Optional[Staged]:
    """A ``native_names`` query with each ``AGG(<aggregate>)`` read as its aggregate, which native text counts once;
    ``None`` when it holds none."""
    select: SqlSelect = query.body
    changed = False

    def read(expr: Optional[SqlExpr]) -> Optional[SqlExpr]:
        nonlocal changed
        if expr is None or not _unwrappable(expr.tree):
            return expr
        changed = True
        tree = _unwrapped(expr.tree)
        return expr.model_copy(update={"tree": tree, "text": canonical_metric_text(tree), "unbound": None})

    def element(e: GroupingElement) -> GroupingElement:
        return e.model_copy(update={"expr": read(e.expr), "members": tuple(element(m) for m in e.members)})

    items = tuple(i.model_copy(update={"expr": read(i.expr)}) for i in select.items)
    group_by = select.group_by.model_copy(update={"elements": tuple(element(e) for e in select.group_by.elements)}) \
        if select.group_by is not None else None
    body = select.model_copy(update={"items": items, "group_by": group_by, "having": read(select.having),
                                     "qualify": read(select.qualify)})
    order = tuple(o.model_copy(update={"expr": read(o.expr)}) for o in query.order_by)
    return Staged(query=query.model_copy(update={"body": body, "order_by": order}), aggregates={}) if changed else None


def _unwrappable(tree: Any) -> bool:
    """Whether ``tree`` holds ``AGG`` calls, each of an aggregate expression."""
    calls = [n for n in _walk(tree) if isinstance(n, AggOf)]
    return bool(calls) and all(aggregate_expression(n.argument) for n in calls)


def _unwrapped(node: Any) -> Any:
    if isinstance(node, AggOf):
        return _unwrapped(node.argument)
    if isinstance(node, (tuple, list)):
        return type(node)(_unwrapped(n) for n in node)
    if isinstance(node, BaseModel) and not isinstance(node, SqlName):
        return node.model_copy(update={f: _unwrapped(getattr(node, f)) for f in type(node).model_fields
                                       if f != "written_args"})
    return node


def _native_names(query: SqlQuery) -> bool:
    """Read under ``native_names``: its texts are native, where an aggregation over a join counts once."""
    entries = query.settings.entries if query.settings is not None else ()
    return any(e.key.name.casefold() == "native_names" and e.value is True for e in entries)


def _stageable(query: SqlQuery) -> bool:
    """A select list of expressions."""
    select: SqlSelect = query.body
    return not any(i.star is not None or i.expr is None or i.metric or i.to_measure for i in select.items)


def _trees(query: SqlQuery) -> List[Any]:
    """The expressions a ``SELECT`` reads after ``FROM`` and ``WHERE``."""
    select: SqlSelect = query.body
    exprs: List[Optional[SqlExpr]] = [*(i.expr for i in select.items), select.having, select.qualify,
                                      *(o.expr for o in query.order_by)]
    if select.group_by is not None:
        exprs.extend(_grouping_exprs(select.group_by.elements))
    return [e.tree for e in exprs if e is not None]


def _grouping_exprs(elements: Tuple[GroupingElement, ...]) -> List[Optional[SqlExpr]]:
    """Each element's expression, its members' after it."""
    out: List[Optional[SqlExpr]] = []
    pending = list(elements)
    while pending:
        element = pending.pop(0)
        out.append(element.expr)
        pending[:0] = element.members
    return out


def _relation_names(source: Any) -> Set[str]:
    """The names ``source``'s relations are read by (a query's: its ``FROM``'s)."""
    if isinstance(source, SqlQuery):
        return _relation_names(source.body)
    if isinstance(source, SqlSelect):
        return _relation_names(source.source)
    if isinstance(source, JoinedTable):
        return _relation_names(source.left) | _relation_names(source.right)
    if isinstance(source, TableName):
        return {(source.alias or source.parts[-1]).name.casefold()}
    if isinstance(source, (DerivedTable, UnnestTable)) and source.alias is not None:
        return {source.alias.name.casefold()}
    return set()


def _default_name(expr: SqlExpr) -> str:
    """An unaliased item's output name (``_SelectLowering.default_name``)."""
    tree = expr.tree
    if isinstance(tree, Ref):
        return tree.name
    if isinstance(tree, DottedRef):
        return tree.parts[-1]
    return expr.unbound or expr.text


class _Rewriter:
    """Each column a ``SELECT`` reads, projected by its raw-row subquery ``relation`` and read as that subquery's."""

    def __init__(self, *, relation: str, aliases: Set[str], relations: Set[str],
                 column_of: Callable[[Any], Optional[int]], native: bool = False) -> None:
        self.relation = relation
        #: The join's column a reference names: two spellings of one column are projected once.
        self.column_of = column_of
        #: Each column of the join a subquery reads by its bare name, projected under that name.
        self.exposed: Dict[int, SelectItem] = {}
        self.aliases = aliases
        #: The names the join's relations are read by: a subquery's reference qualified by one is a correlation.
        self.relations = relations
        #: Read under ``native_names``: a bare name is no column, and a reference through the raw rows counts once.
        self.native = native
        self.projected: List[SelectItem] = []
        self.columns: Dict[Any, str] = {}
        #: Each projected column's reference as first written.
        self.written: Dict[str, str] = {}

    def named(self, ref: Any) -> Optional[int]:
        """The join's column ``ref`` names, if one; an ambiguous name is left to where it is read."""
        try:
            return self.column_of(ref.model_copy(update={"evaluated": False}))
        except SlayerSqlColumnError:
            return None

    def column(self, tree: Any, *, metric: bool = False) -> str:
        """The subquery's column projecting ``tree`` (as ``METRIC`` when ``metric``)."""
        written = canonical_metric_text(tree)
        named = self.named(tree) if isinstance(tree, (Ref, DottedRef)) and not metric and not self.native else None
        key = written if named is None else named
        if key not in self.columns:
            self.columns[key] = f"_r{len(self.columns) + 1}"
            self.written[self.columns[key]] = written
            self.projected.append(SelectItem(expr=SqlExpr(tree=tree, text=written, start=0),
                                             alias=SqlName(name=self.columns[key]), metric=metric))
        return self.columns[key]

    def through(self, ref: Any) -> Any:
        """A dotted reference read through the raw rows, which carry the join's aliases."""
        if not isinstance(ref, DottedRef):
            return ref
        return ref.model_copy(update={"parts": (self.relation, *ref.parts),
                                      "quoted_parts": (False, *ref.quoted_parts) if ref.quoted_parts else ()})

    def read(self, name: str, *, evaluated: bool = False) -> DottedRef:
        return DottedRef(parts=(self.relation, name), quoted_parts=(False, False), evaluated=evaluated)

    def expr(self, expr: SqlExpr, *, outer: bool, grouping: bool = False) -> SqlExpr:
        """``expr`` reading the subquery; ``outer`` (``GROUP BY``, ``HAVING``, ``QUALIFY``, ``ORDER BY``) reads select
        aliases too, a ``grouping`` key only where the join has no column of that name."""
        tree = self.node(expr.tree, outer=outer, grouping=grouping)
        if expr.subqueries:  # its text holds them: kept as written
            return expr.model_copy(update={"tree": tree, "subqueries": tuple(
                self.correlated(q, shadowed=set()) for q in expr.subqueries)})
        return expr.model_copy(update={"tree": tree, "text": canonical_metric_text(tree), "unbound": None})

    def correlated(self, node: Any, *, shadowed: Set[str]) -> Any:
        """A subquery with each column of the join it reads by its relation's name read from the raw rows; a relation
        of its own ``FROM`` shadows that name."""
        if isinstance(node, (SqlQuery, SqlSelect)):
            shadowed = shadowed | _relation_names(getattr(node, "source", None) or getattr(node, "body", None))
        if isinstance(node, SqlExpr):
            def read(ref: Any) -> Any:
                if isinstance(ref, DottedRef) and not _star(ref) and ref.parts[0].casefold() in self.relations - shadowed:
                    return self.read(self.column(ref.model_copy(update={"evaluated": False})), evaluated=ref.evaluated)
                if isinstance(ref, Ref) and not ref.evaluated and not self.native:
                    self.expose(ref)
                return ref
            return node.model_copy(update={"tree": map_refs(node.tree, read), "subqueries": tuple(
                self.correlated(q, shadowed=shadowed) for q in node.subqueries)})
        if isinstance(node, (tuple, list)):
            return type(node)(self.correlated(n, shadowed=shadowed) for n in node)
        if isinstance(node, BaseModel) and not isinstance(node, SqlName):
            return node.model_copy(update={f: self.correlated(getattr(node, f), shadowed=shadowed)
                                           for f in type(node).model_fields})
        return node

    def expose(self, ref: Ref) -> None:
        """Project the join's column a subquery reads by bare name ``ref`` under that name: where the subquery's own
        ``FROM`` has no such column, the name still reads the join's."""
        named = self.named(ref)
        if named is not None and named not in self.exposed:  # one column, however its name is cased
            self.exposed[named] = SelectItem(expr=SqlExpr(tree=ref, text=canonical_metric_text(ref), start=0),
                                             alias=SqlName(name=ref.name, quoted=ref.quoted))

    def group_by(self, group_by: Optional[GroupBy]) -> Optional[GroupBy]:
        if group_by is None:
            return None
        return group_by.model_copy(update={"elements": tuple(self.element(e) for e in group_by.elements)})

    def element(self, element: GroupingElement) -> GroupingElement:
        return element.model_copy(update={
            "expr": self.expr(element.expr, outer=True, grouping=True) if element.expr is not None else None,
            "members": tuple(self.element(m) for m in element.members)})

    def node(self, node: Any, *, outer: bool, grouping: bool = False) -> Any:
        if isinstance(node, AggOf):
            if self.native and aggregate_expression(node.argument):
                return map_refs(_unwrapped(node), self.through)
            if self.native:
                raise AggArgumentError(expression=f"AGG({canonical_metric_text(node.argument)})")
            return self.read(self.column(node.argument, metric=True), evaluated=True)
        if isinstance(node, (Ref, DottedRef)):
            return self.reference(node, outer=outer, grouping=grouping)
        if isinstance(node, StarSource):
            return DottedRef(parts=(self.relation, "*")) if self.native else node
        if isinstance(node, (tuple, list)):
            return type(node)(self.node(n, outer=outer, grouping=grouping) for n in node)
        if isinstance(node, (AggCall, WindowCall)) or isinstance(node, BaseModel) and not isinstance(node, SqlName):
            return node.model_copy(update={f: self.node(getattr(node, f), outer=outer, grouping=grouping)
                                           for f in type(node).model_fields if f != "written_args"})
        return node

    def reference(self, node: Ref | DottedRef, *, outer: bool, grouping: bool = False) -> Any:
        if _star(node):
            return DottedRef(parts=(self.relation, "*"))
        if outer and isinstance(node, Ref) and node.name.casefold() in self.aliases and not (
                grouping and not self.native and self.column_of(node) is not None):
            return node  # a select alias; a grouping key names the join's column first, an ambiguous one refused
        if self.native and (isinstance(node, Ref) or node.evaluated):
            return self.through(node)  # a metric or an entry's name; a metric of an alias the raw rows carry
        return self.read(self.column(node.model_copy(update={"evaluated": False})), evaluated=node.evaluated)
