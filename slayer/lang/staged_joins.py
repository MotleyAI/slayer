"""A naked aggregate over a written join keeps SQL's meaning: its ``SELECT`` read over the join's raw rows
(lang/measures › An ordinary aggregate over rows a join may have repeated is warned)."""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Set, Tuple

from pydantic import BaseModel

from slayer.core.enums import duplicate_sensitive
from slayer.core.syntax import (
    SUBQUERY_NODES, AggCall, AggOf, DerivedTable, DottedRef, GroupBy, GroupingElement, JoinedTable, Ref, SelectItem,
    SqlExpr, SqlName, SqlQuery, SqlSelect, StarSource, TableName, UnnestTable, WindowCall,
    canonical_metric_text,
)

#: Calls that aggregate nothing of their own.
_NOT_AGGREGATIONS = frozenset({"METRIC", "GROUPING"})


def naked_aggregates(tree: Any) -> List[str]:
    """The duplicate-sensitive aggregates ``tree`` holds outside ``AGG(…)``, as written, in order."""
    out: List[str] = []
    _naked(tree, out=out)
    return out


def _naked(node: Any, *, out: List[str]) -> None:
    if isinstance(node, AggOf) or isinstance(node, SUBQUERY_NODES):
        return
    if isinstance(node, AggCall) and node.agg.upper() not in _NOT_AGGREGATIONS and not node.distinct \
            and duplicate_sensitive(node.agg) and _reads_a_column(node):
        out.append(canonical_metric_text(node))
    for child in _children(node):
        _naked(child, out=out)


def _reads_a_column(node: AggCall) -> bool:
    return any(isinstance(n, (Ref, DottedRef)) and not _star(n) for n in _walk((node.source, *node.args)))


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
    written, the items its output name was given an alias for, and each subquery column's reference as written."""

    query: Any
    aggregates: Dict[int, List[str]]
    named: Set[int] = set()
    columns: Dict[str, str] = {}


def staged_join(query: SqlQuery, *, mint: Any) -> Optional[Staged]:
    """``query``, a ``SELECT`` over a written join holding a naked duplicate-sensitive aggregate, as the same
    ``SELECT`` over the join's raw rows — ``FROM`` and ``WHERE`` in a subquery projecting every column the rest reads,
    each measure and ``AGG(<aggregate>)`` its measure column there; ``None`` when it holds none (``mint`` names the
    subquery)."""
    select = query.body
    if not isinstance(select, SqlSelect) or not isinstance(select.source, JoinedTable) or _native_names(query) \
            or not _stageable(query):
        return None
    if not any(naked_aggregates(t) for t in _trees(query)):
        return None
    name = mint(_relation_names(select.source))
    rewriter = _Rewriter(relation=name, aliases={i.alias.name.casefold() for i in select.items if i.alias})
    items = []
    aggregates: Dict[int, List[str]] = {}
    named: Set[int] = set()
    for item in select.items:
        assert item.expr is not None
        written = naked_aggregates(item.expr.tree)
        alias = item.alias
        if alias is None and isinstance(item.expr.tree, (Ref, DottedRef)):
            alias = SqlName(name=_default_name(item.expr))  # the output name its column reference gave it
            named.add(len(items))
        expr = rewriter.expr(item.expr, outer=False).model_copy(update={"text": item.expr.text,
                                                                        "unbound": item.expr.unbound})
        rewritten = item.model_copy(update={"expr": expr, "alias": alias})
        aggregates[len(items)] = written
        items.append(rewritten)
    group_by = rewriter.group_by(select.group_by)
    having = rewriter.expr(select.having, outer=True) if select.having is not None else None
    qualify = rewriter.expr(select.qualify, outer=True) if select.qualify is not None else None
    order = tuple(o.model_copy(update={"expr": rewriter.expr(o.expr, outer=True)}) for o in query.order_by)
    inner = SqlQuery(extensions=query.extensions, body=SqlSelect(items=tuple(rewriter.projected), source=select.source,
                                                                where=select.where))
    outer = select.model_copy(update={
        "items": tuple(items), "where": None, "source": DerivedTable(query=inner, alias=SqlName(name=name)),
        "group_by": group_by, "having": having, "qualify": qualify,
    })
    return Staged(query=query.model_copy(update={"body": outer, "order_by": order, "extensions": ()}),
                  aggregates=aggregates, named=named, columns={c: w for w, c in rewriter.columns.items()})


def _native_names(query: SqlQuery) -> bool:
    """Read under ``native_names``: its texts are native, where an aggregation over a join counts once."""
    entries = query.settings.entries if query.settings is not None else ()
    return any(e.key.name.casefold() == "native_names" and e.value is True for e in entries)


def _stageable(query: SqlQuery) -> bool:
    """A select list of expressions, none holding a subquery."""
    select: SqlSelect = query.body
    if any(i.star is not None or i.expr is None or i.metric or i.to_measure for i in select.items):
        return False
    return not any(isinstance(n, SUBQUERY_NODES) for t in _trees(query) for n in _walk(t))


def _trees(query: SqlQuery) -> List[Any]:
    """The expressions a ``SELECT`` reads after ``FROM`` and ``WHERE``."""
    select: SqlSelect = query.body
    exprs: List[Optional[SqlExpr]] = [*(i.expr for i in select.items), select.having, select.qualify,
                                      *(o.expr for o in query.order_by)]
    if select.group_by is not None:
        exprs.extend(_grouping_exprs(select.group_by.elements))
    return [e.tree for e in exprs if e is not None]


def _grouping_exprs(elements: Tuple[GroupingElement, ...]) -> List[Optional[SqlExpr]]:
    return [x for e in elements for x in (e.expr, *_grouping_exprs(e.members))]


def _relation_names(source: Any) -> Set[str]:
    """The names ``source``'s relations are read by."""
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

    def __init__(self, *, relation: str, aliases: Set[str]) -> None:
        self.relation = relation
        self.aliases = aliases
        self.projected: List[SelectItem] = []
        self.columns: Dict[str, str] = {}

    def column(self, tree: Any, *, metric: bool = False) -> str:
        """The subquery's column projecting ``tree`` (as ``METRIC`` when ``metric``)."""
        written = canonical_metric_text(tree)
        if written not in self.columns:
            self.columns[written] = f"_r{len(self.columns) + 1}"
            self.projected.append(SelectItem(expr=SqlExpr(tree=tree, text=written, start=0),
                                             alias=SqlName(name=self.columns[written]), metric=metric))
        return self.columns[written]

    def read(self, name: str, *, evaluated: bool = False) -> DottedRef:
        return DottedRef(parts=(self.relation, name), quoted_parts=(False, False), evaluated=evaluated)

    def expr(self, expr: SqlExpr, *, outer: bool) -> SqlExpr:
        """``expr`` reading the subquery; ``outer`` (``HAVING``, ``QUALIFY``, ``ORDER BY``) reads select aliases too."""
        tree = self.node(expr.tree, outer=outer)
        return expr.model_copy(update={"tree": tree, "text": canonical_metric_text(tree), "unbound": None})

    def group_by(self, group_by: Optional[GroupBy]) -> Optional[GroupBy]:
        if group_by is None:
            return None
        return group_by.model_copy(update={"elements": tuple(self.element(e) for e in group_by.elements)})

    def element(self, element: GroupingElement) -> GroupingElement:
        return element.model_copy(update={
            "expr": self.expr(element.expr, outer=True) if element.expr is not None else None,
            "members": tuple(self.element(m) for m in element.members)})

    def node(self, node: Any, *, outer: bool) -> Any:
        if isinstance(node, AggOf):
            return self.read(self.column(node.argument, metric=True), evaluated=True)
        if isinstance(node, (Ref, DottedRef)):
            return self.reference(node, outer=outer)
        if isinstance(node, StarSource):
            return node
        if isinstance(node, (tuple, list)):
            return type(node)(self.node(n, outer=outer) for n in node)
        if isinstance(node, (AggCall, WindowCall)) or isinstance(node, BaseModel) and not isinstance(node, SqlName):
            return node.model_copy(update={f: self.node(getattr(node, f), outer=outer)
                                           for f in type(node).model_fields if f != "written_args"})
        return node

    def reference(self, node: Ref | DottedRef, *, outer: bool) -> Any:
        if _star(node):
            return DottedRef(parts=(self.relation, "*"))
        if outer and isinstance(node, Ref) and node.name.casefold() in self.aliases:
            return node  # a select alias
        return self.read(self.column(node.model_copy(update={"evaluated": False})), evaluated=node.evaluated)
