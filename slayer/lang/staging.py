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


def _key_trees(select: SqlSelect, *, is_column: IsColumn) -> List[Any]:
    """The trees of the select items ``GROUP BY`` names, by ordinal, alias or expression; none under ``GROUP BY ALL``."""
    group = select.group_by
    if group is None or group.all:
        return []
    out: List[Any] = []
    for key in (e.tree for s in grouping_sets(group.elements) for e in s):
        item = _named_item(select, key=key, is_column=is_column)
        if item is not None and item.expr is not None and not any(item.expr.tree == t for t in out):
            out.append(item.expr.tree)
    return out


def _named_item(select: SqlSelect, *, key: Any, is_column: IsColumn) -> Optional[SelectItem]:
    """The select item grouping key ``key`` names, by ordinal, alias or expression."""
    number = _ordinal(key)
    if number is not None:
        return select.items[number - 1] if 1 <= number <= len(select.items) else None
    items = [i for i in select.items if i.expr is not None]
    if isinstance(key, Ref) and not key.evaluated and not is_column(SqlName(name=key.name, quoted=key.quoted)):
        name = SqlName(name=key.name, quoted=key.quoted)
        return next((i for i in items if i.alias is not None and _same(name=name, other=i.alias)), None)
    return next((i for i in items if i.expr is not None and i.expr.tree == key), None)


def restaged(query: SqlQuery, *, is_column: IsColumn) -> Optional[SqlQuery]:
    """``query`` restaged when its windows or ``QUALIFY`` read rows no one native query has; else ``None``."""
    select: SqlSelect = query.body
    keys = _key_trees(select, is_column=is_column)
    exprs = [*(i.expr for i in select.items if i.expr is not None and not any(i.expr.tree == k for k in keys)),
             *(o.expr for o in query.order_by)]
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
        self.keys = _key_trees(self.select, is_column=is_column)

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
                             and _same(name=name, other=i.alias)), None)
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
        leaf, evaluated over the groups; so is a subtree equal to a grouping key."""
        if any(tree == k for k in self.keys):
            return self.ref(self.leaf(tree, like=like))
        if isinstance(tree, WindowCall):
            function = tree.function
            if isinstance(function, AggCall):
                function = function.model_copy(update={"source": self.split(function.source, like=like),
                                                       "args": self.split(function.args, like=like),
                                                       "filter": self.split(function.filter, like=like)})
            else:
                function = self.split(function, like=like)
            # A select alias in a window's keys reads its item (lang/relations).
            partition, order = self.aliased(tree.partition), self.aliased(tree.order)
            partition = self.excluded(partition, like=like) if tree.excluding else partition
            return tree.model_copy(update={"function": function, "partition": self.split(partition, like=like),
                                           "order": self.split(order, like=like), "excluding": False})
        if isinstance(tree, (AggCall, AggOf, TransformCall, Ref, DottedRef, *SUBQUERY_NODES)):
            return self.ref(self.leaf(tree, like=like))
        if isinstance(tree, (tuple, list)):
            return type(tree)(self.split(t, like=like) for t in tree)
        if not isinstance(tree, BaseModel):
            return tree
        return tree.model_copy(update={f: self.split(getattr(tree, f), like=like) for f in type(tree).model_fields})

    def excluded(self, keys: Sequence[Any], *, like: SqlExpr) -> Tuple[Any, ...]:
        """``PARTITION BY EXCLUDING keys`` as explicit keys over the groups: each grouping set's keys less ``keys``, the
        sets told apart by ``GROUPING``; each key is still bound where the groups are."""
        sets = self.grain_sets()
        grain: List[Any] = []
        for key in (k for s in sets for k in s):
            if not any(_same_key(key, g) for g in grain):
                grain.append(key)
        for key in keys:
            self.leaf(AggCall(source=key, agg="count"), like=like)
        kept = [g for g in grain if not any(_same_key(g, k) or _same_key(self.aliased(g), k) for k in keys)]
        flags = [AggCall(source=g, agg="GROUPING") for g in grain] if len(sets) > 1 else []
        return (*flags, *kept)

    def grain_sets(self) -> List[Tuple[Any, ...]]:
        """The keys of each grouping set of the statement, as trees."""
        group = self.select.group_by
        if group is None:
            return [()]
        if group.all:
            return [tuple(i.expr.tree for i in self.select.items
                          if i.expr is not None and not _aggregating(i.expr.tree) and not _windowed(i.expr.tree))]
        return [tuple(e.tree for e in s) for s in grouping_sets([self.grouping(e) for e in group.elements])]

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
        window_items, held = self.item_windows(names, groups=groups)
        conditions = self.conditions(window_items, groups=groups)
        order = self.ordering(window_items, groups=groups)
        rows = DerivedTable(query=self.windows(window_items, held=held, groups=groups),
                            alias=SqlName(name=self.fresh("rows"), quoted=True))
        final = [SelectItem(expr=SqlExpr(tree=self.ref(name), text=name, start=item.start), alias=self.output(item),
                            options=item.options, start=item.start) for item, name in zip(select.items, names)]
        body = SqlSelect(distinct=select.distinct, items=tuple(final), source=rows, where=self.kept(conditions),
                         start=select.start)
        return self.query.model_copy(update={"ctes": (), "extensions": (), "body": body, "order_by": tuple(order)})

    def over(self, tree: Any, *, like: SqlExpr, groups: bool) -> SqlExpr:
        """``tree`` read where the windows run: over the grouped rows when ``groups``."""
        return self.expr(self.split(tree, like=like) if groups else tree, like=like)

    def item_windows(self, names: List[str], *, groups: bool) -> Tuple[List[SelectItem], List[Tuple[SelectItem, str]]]:
        """Each select item where the windows run, named by ``names``; and, under ``groups``, those holding no window or
        a grouping key, evaluated with the groups."""
        window_items: List[SelectItem] = []
        held: List[Tuple[SelectItem, str]] = []
        for item, name in zip(self.select.items, names):
            assert item.expr is not None
            alias = SqlName(name=name, quoted=True)
            if groups and (not _windowed(item.expr.tree) or any(item.expr.tree == k for k in self.keys)):
                held.append((item, name))
                column = item.alias.name if item.alias is not None else name
                expr = self.expr(self.ref(column), like=item.expr)
            else:
                expr = self.over(item.expr.tree, like=item.expr, groups=groups) if groups else item.expr
            window_items.append(SelectItem(expr=expr, alias=alias, start=item.start))
        return window_items, held

    def conditions(self, window_items: List[SelectItem], *, groups: bool) -> List[str]:
        """Each ``QUALIFY`` conjunct as a column where the windows run; their names."""
        qualify = self.select.qualify
        names: List[str] = []
        for conjunct in (_conjuncts(qualify.tree) if qualify is not None else []):
            assert qualify is not None
            names.append(self.fresh("qualify"))
            window_items.append(SelectItem(expr=self.over(self.aliased(conjunct), like=qualify, groups=groups),
                                           alias=SqlName(name=names[-1], quoted=True)))
        return names

    def ordering(self, window_items: List[SelectItem], *, groups: bool) -> List[SqlOrderItem]:
        """The ``ORDER BY`` over the final rows: a select item as named, any other key a column where the windows
        run."""
        order: List[SqlOrderItem] = []
        for entry in self.query.order_by:
            if self.names_item(entry.expr.tree):
                order.append(entry)
                continue
            key = self.fresh("order")
            window_items.append(SelectItem(expr=self.over(self.aliased(entry.expr.tree), like=entry.expr, groups=groups),
                                           alias=SqlName(name=key, quoted=True)))
            order.append(entry.model_copy(update={"expr": self.expr(self.ref(key), like=entry.expr)}))
        return order

    def windows(self, window_items: List[SelectItem], *, held: List[Tuple[SelectItem, str]], groups: bool) -> SqlQuery:
        """The query where the windows run: over the grouped rows, else over the statement's own relation."""
        if groups:
            inner = DerivedTable(query=self.groups(held), alias=SqlName(name=self.fresh("groups"), quoted=True))
            return SqlQuery(body=SqlSelect(items=tuple(window_items), source=inner, start=self.select.start),
                            start=self.query.start)
        windows = self.select.model_copy(update={"items": tuple(window_items), "qualify": None, "distinct": False})
        return SqlQuery(extensions=self.query.extensions, body=windows, start=self.query.start)

    def kept(self, conditions: List[str]) -> Optional[SqlExpr]:
        """The final ``WHERE``: every ``QUALIFY`` condition holds."""
        if not conditions:
            return None
        refs = [self.ref(c) for c in conditions]
        tree = BoolOp(op="and", operands=tuple(refs)) if len(refs) > 1 else refs[0]
        qualify = self.select.qualify
        return SqlExpr(tree=tree, text=statement_text(tree), start=qualify.start if qualify is not None else 0)

    def names_item(self, tree: Any) -> bool:
        """Whether an ordering key names a select item, by ordinal or by a name no column has."""
        if _ordinal(tree) is not None:
            return True
        if not isinstance(tree, Ref) or tree.evaluated:
            return False
        name = SqlName(name=tree.name, quoted=tree.quoted)
        named = [n for n in (self.item_name(i) for i in self.select.items) if n is not None]
        return any(_same(name=name, other=n) for n in named) and (not self.is_column(name) or any(
            i.alias is not None and _same(name=name, other=i.alias) for i in self.select.items))


def _same_key(key: Any, other: Any) -> bool:
    """Whether two keys name one column: by name, a qualifier matching either one or none."""
    a, b = _column_name(key), _column_name(other)
    if a is None or b is None:
        return key == other
    (qualifier, name), (other_qualifier, other_name) = a, b
    return _same(name=name, other=other_name) and (qualifier is None or other_qualifier is None
                                                   or _same(name=qualifier, other=other_qualifier))


def _column_name(tree: Any) -> Optional[Tuple[Optional[SqlName], SqlName]]:
    if isinstance(tree, Ref) and not tree.evaluated:
        return None, SqlName(name=tree.name, quoted=tree.quoted)
    if isinstance(tree, DottedRef) and not tree.evaluated and len(tree.parts) == 2:
        return (SqlName(name=tree.parts[0], quoted=tree.quoted_at(0)),
                SqlName(name=tree.parts[1], quoted=tree.quoted_at(1)))
    return None


def _same(*, name: SqlName, other: SqlName) -> bool:
    if name.quoted or other.quoted:
        return name.name == other.name
    return name.name.casefold() == other.name.casefold()


__all__ = ["restaged"]
