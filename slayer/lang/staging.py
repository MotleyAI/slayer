"""A ``SELECT`` whose windows or ``QUALIFY`` read rows no one native query has, restaged in SQL's clause order:
its groups after ``HAVING`` (every grouping set's together), then its windows, then ``QUALIFY``, ``DISTINCT``,
``ORDER BY`` and the row limits."""

from __future__ import annotations

from decimal import Decimal
from typing import Any, Callable, List, Optional, Sequence, Tuple

from pydantic import BaseModel, ConfigDict

from slayer.core.errors import UnsupportedSlayerSqlError
from slayer.core.minting import mint
from slayer.core.names import text_words
from slayer.core.syntax import (
    SUBQUERY_NODES, AggCall, AggOf, BoolOp, DerivedTable, DottedRef, GroupBy, GroupingElement, Literal, Ref,
    SelectItem, SqlExpr, SqlName, SqlOrderItem, SqlQuery, SqlSelect, TransformCall, WindowCall, statement_text,
    walk_parsed,
)
from slayer.lang.grouping import grouping_sets

#: Whether a bare name is a column of the statement's relation.
IsColumn = Callable[[SqlName], bool]


def _windowed(tree: Any) -> bool:
    return any(isinstance(n, WindowCall) for n in walk_parsed(tree))


def _conjuncts(tree: Any) -> List[Any]:
    if isinstance(tree, BoolOp) and tree.op == "and":
        return [c for operand in tree.operands for c in _conjuncts(operand)]
    return [tree]


def _ordinal(tree: Any) -> Optional[int]:
    if isinstance(tree, Literal) and isinstance(tree.value, Decimal) and tree.value == tree.value.to_integral_value():
        return int(tree.value)
    return None


def _several_sets(group: Optional[GroupBy]) -> bool:
    return group is not None and not group.all and not group.plain and len(grouping_sets(group.elements)) > 1


def restaged(query: SqlQuery, *, is_column: IsColumn) -> Optional[SqlQuery]:
    """``query`` restaged when its windows or ``QUALIFY`` read rows no one native query has; else ``None``."""
    select: SqlSelect = query.body
    exprs = [*(i.expr for i in select.items if i.expr is not None), *(o.expr for o in query.order_by)]
    windowed = any(_windowed(e.tree) for e in exprs) or (select.qualify is not None and _windowed(select.qualify.tree))
    if select.having is not None or _several_sets(select.group_by):
        if not windowed and select.qualify is None:
            return None
        return _Restaging(query, is_column=is_column).statement(groups=True)
    if select.qualify is not None and windowed and any(
            _before_windows(c, select=select, is_column=is_column) for c in _conjuncts(select.qualify.tree)):
        return _Restaging(query, is_column=is_column).statement(groups=False)
    return None


def _aggregating(tree: Any) -> bool:
    return any(isinstance(n, (AggCall, AggOf, TransformCall)) or (isinstance(n, (Ref, DottedRef)) and n.evaluated)
               for n in walk_parsed(tree))


def _before_windows(conjunct: Any, *, select: SqlSelect, is_column: IsColumn) -> bool:
    """Whether a native filter would apply ``QUALIFY`` conjunct ``conjunct`` before the windows: it reads none, and
    no aggregate of an aggregated ``SELECT`` (a native filter on one applies after them)."""
    if _windowed(conjunct):
        return False
    aggregated = select.group_by is not None or any(i.expr is not None and _aggregating(i.expr.tree)
                                                    for i in select.items)
    if not aggregated:
        return True
    if _aggregating(conjunct):
        return False
    aliases = {(i.alias.name if i.alias.quoted else i.alias.name.casefold()) for i in select.items
               if i.alias is not None and i.expr is not None and _aggregating(i.expr.tree)}
    return not any(isinstance(n, Ref) and not n.evaluated and (n.name if n.quoted else n.name.casefold()) in aliases
                   and not is_column(SqlName(name=n.name, quoted=n.quoted)) for n in walk_parsed(conjunct))


class _Leaf(BaseModel):
    """A value the windows read, evaluated over the statement's groups: its tree and the expression it is read in."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    tree: Any
    expr: SqlExpr
    name: str


class _Restaging:
    """Builds the restaged statement: ``groups`` (the grouped rows after ``HAVING``) when it aggregates in more than
    one native query's cells, then ``windows`` (every select item, ``QUALIFY`` conjunct and ordering key), then the
    final ``SELECT``."""

    def __init__(self, query: SqlQuery, *, is_column: IsColumn) -> None:
        self.query = query
        self.select: SqlSelect = query.body
        self.is_column = is_column
        self.taken = set(text_words(query.model_dump_json()))
        self.leaves: List[_Leaf] = []

    def fresh(self, base: str) -> str:
        name = mint(base, taken=self.taken)
        self.taken.add(name)
        return name

    @staticmethod
    def ref(name: str) -> Ref:
        return Ref(name=name, quoted=True)

    def expr(self, tree: Any, *, like: SqlExpr) -> SqlExpr:
        return SqlExpr(tree=tree, text=statement_text(tree), start=like.start, subqueries=like.subqueries)

    # ---- names --------------------------------------------------------------------
    def item_name(self, item: SelectItem) -> Optional[SqlName]:
        """The result name a select item is read by: its alias, else the column it names."""
        if item.alias is not None:
            return item.alias
        tree = item.expr.tree if item.expr is not None else None
        if isinstance(tree, Ref) and not tree.evaluated:
            return SqlName(name=tree.name, quoted=tree.quoted)
        if isinstance(tree, DottedRef) and not tree.evaluated:
            return SqlName(name=tree.parts[-1], quoted=True)
        return None

    def output(self, item: SelectItem) -> SqlName:
        """The name the final ``SELECT`` gives ``item``: its own, else its text, as SQL names it."""
        assert item.expr is not None
        return self.item_name(item) or SqlName(name=item.expr.unbound or item.expr.text, quoted=True)

    def aliased(self, tree: Any) -> Any:
        """``tree`` with each bare name no column has, but a select item does, read as that item's expression."""
        if isinstance(tree, Ref) and not tree.evaluated:
            name = SqlName(name=tree.name, quoted=tree.quoted)
            if not self.is_column(name):
                item = next((i for i in self.select.items if i.expr is not None and i.alias is not None
                             and _same(name, i.alias)), None)
                if item is not None:
                    assert item.expr is not None
                    if item.expr.subqueries:
                        raise UnsupportedSlayerSqlError(construct=tree.name,
                                                        reason="a select alias over a subquery read after the windows")
                    return item.expr.tree
            return tree
        if isinstance(tree, (tuple, list)):
            return type(tree)(self.aliased(t) for t in tree)
        if not isinstance(tree, BaseModel) or isinstance(tree, SUBQUERY_NODES):
            return tree
        return tree.model_copy(update={f: self.aliased(getattr(tree, f)) for f in type(tree).model_fields})

    # ---- the grouped rows -------------------------------------------------------------
    def split(self, tree: Any, *, like: SqlExpr) -> Any:
        """``tree`` over the grouped rows: each aggregate and column it reads outside a window's own structure a
        leaf, evaluated over the groups."""
        if isinstance(tree, WindowCall):
            function = tree.function
            if isinstance(function, AggCall):
                function = function.model_copy(update={"source": self.split(function.source, like=like),
                                                       "args": self.split(function.args, like=like),
                                                       "filter": self.split(function.filter, like=like)})
            else:
                function = self.split(function, like=like)
            return tree.model_copy(update={"function": function, "partition": self.split(tree.partition, like=like),
                                           "order": self.split(tree.order, like=like)})
        if isinstance(tree, (AggCall, AggOf, TransformCall, Ref, DottedRef, *SUBQUERY_NODES)):
            return self.ref(self.leaf(tree, like=like))
        if isinstance(tree, (tuple, list)):
            return type(tree)(self.split(t, like=like) for t in tree)
        if not isinstance(tree, BaseModel):
            return tree
        return tree.model_copy(update={f: self.split(getattr(tree, f), like=like) for f in type(tree).model_fields})

    def leaf(self, tree: Any, *, like: SqlExpr) -> str:
        held = next((leaf for leaf in self.leaves if leaf.tree == tree), None)
        if held is None:
            held = _Leaf(tree=tree, expr=like, name=self.fresh("value"))
            self.leaves.append(held)
        return held.name

    def grouping(self, element: GroupingElement) -> GroupingElement:
        """A ``GROUP BY`` element with each ordinal read as the select item it names."""
        if element.kind != "key":
            return element.model_copy(update={"members": tuple(self.grouping(m) for m in element.members)})
        assert element.expr is not None
        number = _ordinal(element.expr.tree)
        if number is not None and 1 <= number <= len(self.select.items) and self.select.items[number - 1].expr:
            return element.model_copy(update={"expr": self.select.items[number - 1].expr})
        return element

    def groups(self, visible: Sequence[Tuple[SelectItem, str]]) -> SqlQuery:
        """The grouped rows after ``HAVING``: the select items holding no window (by their aliases, which ``HAVING``
        may read), then the leaves."""
        items = [SelectItem(expr=i.expr, alias=i.alias or SqlName(name=name, quoted=True), start=i.start)
                 for i, name in visible]
        items += [SelectItem(expr=SqlExpr(tree=leaf.tree, text=statement_text(leaf.tree), start=leaf.expr.start,
                                          subqueries=leaf.expr.subqueries),
                             alias=SqlName(name=leaf.name, quoted=True)) for leaf in self.leaves]
        group = self.select.group_by
        if group is not None and not group.all:
            group = group.model_copy(update={"elements": tuple(self.grouping(e) for e in group.elements)})
        body = SqlSelect(items=tuple(items), source=self.select.source, where=self.select.where, group_by=group,
                         having=self.select.having, start=self.select.start)
        return SqlQuery(extensions=self.query.extensions, body=body, start=self.query.start)

    # ---- the restaged statement -------------------------------------------------------
    def statement(self, *, groups: bool) -> SqlQuery:
        select = self.select
        if any(i.expr is None for i in select.items):
            raise UnsupportedSlayerSqlError(construct="*", reason="a star beside windows over the statement's groups")
        names = [self.fresh("column") for _ in select.items]
        window_items: List[SelectItem] = []
        held: List[Tuple[SelectItem, str]] = []
        for item, name in zip(select.items, names):
            assert item.expr is not None
            if groups and not _windowed(item.expr.tree):
                held.append((item, name))
                column = item.alias.name if item.alias is not None else name
                window_items.append(SelectItem(expr=self.expr(self.ref(column), like=item.expr),
                                               alias=SqlName(name=name, quoted=True), start=item.start))
            else:
                tree = self.split(item.expr.tree, like=item.expr) if groups else item.expr.tree
                window_items.append(SelectItem(expr=self.expr(tree, like=item.expr) if groups else item.expr,
                                               alias=SqlName(name=name, quoted=True), start=item.start))
        conditions: List[str] = []
        for conjunct in (_conjuncts(select.qualify.tree) if select.qualify is not None else []):
            assert select.qualify is not None
            tree = self.aliased(conjunct)
            tree = self.split(tree, like=select.qualify) if groups else tree
            conditions.append(self.fresh("qualify"))
            window_items.append(SelectItem(expr=self.expr(tree, like=select.qualify),
                                           alias=SqlName(name=conditions[-1], quoted=True)))
        order: List[SqlOrderItem] = []
        for entry in self.query.order_by:
            if self.names_item(entry.expr.tree):
                order.append(entry)
                continue
            tree = self.aliased(entry.expr.tree)
            tree = self.split(tree, like=entry.expr) if groups else tree
            key = self.fresh("order")
            window_items.append(SelectItem(expr=self.expr(tree, like=entry.expr), alias=SqlName(name=key, quoted=True)))
            order.append(entry.model_copy(update={"expr": self.expr(self.ref(key), like=entry.expr)}))
        if groups:
            inner = DerivedTable(query=self.groups(held), alias=SqlName(name=self.fresh("groups"), quoted=True))
            windows = SqlSelect(items=tuple(window_items), source=inner, start=select.start)
            windows_query = SqlQuery(body=windows, start=self.query.start)
        else:
            windows = select.model_copy(update={"items": tuple(window_items), "qualify": None, "distinct": False})
            windows_query = SqlQuery(extensions=self.query.extensions, body=windows, start=self.query.start)
        rows = DerivedTable(query=windows_query, alias=SqlName(name=self.fresh("rows"), quoted=True))
        final = [SelectItem(expr=SqlExpr(tree=self.ref(name), text=name, start=item.start), alias=self.output(item),
                            options=item.options, start=item.start) for item, name in zip(select.items, names)]
        where = None
        if conditions:
            tree = BoolOp(op="and", operands=tuple(self.ref(c) for c in conditions)) if len(conditions) > 1 \
                else self.ref(conditions[0])
            where = SqlExpr(tree=tree, text=statement_text(tree), start=select.qualify.start if select.qualify else 0)
        body = SqlSelect(distinct=select.distinct, items=tuple(final), source=rows, where=where, start=select.start)
        return self.query.model_copy(update={"ctes": (), "extensions": (), "body": body, "order_by": tuple(order)})

    def names_item(self, tree: Any) -> bool:
        """Whether an ordering key names a select item, by ordinal or by a name no column has."""
        if _ordinal(tree) is not None:
            return True
        if not isinstance(tree, Ref) or tree.evaluated:
            return False
        name = SqlName(name=tree.name, quoted=tree.quoted)
        named = [n for n in (self.item_name(i) for i in self.select.items) if n is not None]
        return any(_same(name, n) for n in named) and (not self.is_column(name) or any(
            i.alias is not None and _same(name, i.alias) for i in self.select.items))


def _same(name: SqlName, other: SqlName) -> bool:
    if name.quoted or other.quoted:
        return name.name == other.name
    return name.name.casefold() == other.name.casefold()


__all__ = ["restaged"]
