"""A statement lowered to native query objects: relations, the measure type, both conformances, and the stages."""

from __future__ import annotations

from decimal import Decimal
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

from pydantic import BaseModel, ConfigDict

from slayer.core.deprecation import deprecated_input
from slayer.core.enums import SqlConformance
from slayer.core.errors import (
    GroupingSetError, MeasureTypeError, OssieL2RefusalError, SlayerSqlColumnError, SlayerSqlRelationError,
    UnsupportedSlayerSqlError,
)
from slayer.core.ossie_conformance import read_expression
from slayer.core.syntax import (
    AggCall, AggOf, BoolOp, Cast, Cmp, DateTrunc, DerivedTable, DottedRef, GroupBy, GroupingElement, JoinedTable,
    Literal, OrderItem, Ref, ScalarCall, SelectItem, SetOperation, SqlExpr, SqlName, SqlOrderItem, SqlQuery, SqlSelect,
    TableName, TransformCall, WindowCall, map_refs, parse_expr, statement_text, walk_parsed,
)
from slayer.lang.bind import Binder, GroupingCall, OuterRef, Use, text_of
from slayer.lang.catalog import CatalogDataset, CatalogModel, CatalogResolver
from slayer.lang.grouping import grouping_sets
from slayer.lang.names import result_names
from slayer.lang.native import Native
from slayer.lang.refusals import refuse_correlation
from slayer.lang.scope import Column, Measure, OuterScope, Source, find_column, resolve, same_name, written_name
from slayer.lang.subqueries import PendingGuard, SubqueryLowering, SubqueryRows

_SELECT, _WHERE, _GROUP_BY, _HAVING, _ORDER_BY = "SELECT", "WHERE", "GROUP BY", "HAVING", "ORDER BY"
_GROUP_HINT = "List it in GROUP BY"
_AGGREGATES = (AggCall, AggOf, TransformCall)
_LIMIT_LATER = "Limit the rows after evaluating the measure"


class OutputColumn(BaseModel):
    """A result column: its name, the key of the native response carrying it, and whether it is an aggregate."""

    name: str
    key: str
    metric: bool = False


class Guard(BaseModel):
    """A check run before the statement: the native query list whose one value ``n`` must not exceed 1, and the
    scalar subquery it guards."""

    queries: List[Dict[str, Any]]
    subquery: str


class Conversion(BaseModel):
    """A statement as native query objects (stages first, the final query last), its result columns in order, the
    datasource its relations live in, the scalar-subquery guards to run first and the deprecations it read."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    queries: List[Dict[str, Any]]
    columns: List[OutputColumn]
    data_source: Optional[str] = None
    guards: List[Guard] = []
    warnings: List[Any] = []


class _Item(BaseModel):
    """A select-list item after binding: ``value`` (row-level or grouped), ``aggregate``, a carried ``measure``, or a
    bare ``pending`` measure whose reading waits on whether its statement aggregates."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    name: str
    text: str
    tree: Any = None
    kind: str
    measure: Optional[Measure] = None
    fields: List[Tuple[str, Any]] = []
    window: bool = False
    key: str = ""


class _Cte(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    name: SqlName
    query: SqlQuery
    scope: Tuple["_Cte", ...]


#: A lowered query: at the top, its final native entry and result columns; else ``None`` and the relation it returns.
Lowered = Tuple[Optional[Dict[str, Any]], Any]


def _conjuncts(tree: Any) -> List[Any]:
    if isinstance(tree, BoolOp) and tree.op == "and":
        return [c for operand in tree.operands for c in _conjuncts(operand)]
    return [tree]


def _ordinal(tree: Any) -> Optional[int]:
    if isinstance(tree, Literal) and isinstance(tree.value, Decimal) and tree.value == tree.value.to_integral_value():
        return int(tree.value)
    return None


def _reads_column(tree: Any) -> bool:
    return any(isinstance(n, (Ref, DottedRef)) for n in walk_parsed(tree))


def _replaced(tree: Any, pairs: Sequence[Tuple[Any, Any]]) -> Any:
    """``tree`` with each subtree equal to an ``old`` of ``pairs`` replaced by its ``new``, outermost first; an
    aggregate's input is left as is."""
    hit = next((new for old, new in pairs if tree == old), None) if pairs else None
    if hit is not None:
        return hit
    if isinstance(tree, (tuple, list)):
        return type(tree)(_replaced(t, pairs) for t in tree)
    if not isinstance(tree, BaseModel) or isinstance(tree, (GroupingCall, *_AGGREGATES)):
        return tree
    return tree.model_copy(update={f: _replaced(getattr(tree, f), pairs) for f in type(tree).model_fields})


def _absent_nulls(tree: Any, absent: Sequence[Any], *, dataset: Optional[CatalogDataset]) -> Any:
    """``tree`` with each key ``absent`` from its grouping set read as NULL of that key's type: ``CAST(NULL AS t)``
    for a field of known type, else the NULL its own values aggregate to over no row."""
    pairs = []
    for key in absent:
        field = key.parts[1] if isinstance(key, DottedRef) and len(key.parts) == 2 and dataset is not None \
            and key.parts[0] == dataset.name else None
        typed = dataset.types.get(field) if dataset is not None and field is not None else None
        null = Cast(source=Literal(value=None), type_text=typed) if typed is not None else AggCall(
            source=ScalarCall(name="iif", args=(Literal(value=False), key, Literal(value=None))), agg="max")
        pairs.append((key, null))
    return _replaced(tree, pairs)


def _settled(tree: Any, *, present: Sequence[Any], keys: Sequence[Any]) -> Any:
    """``tree`` with each ``GROUPING(…)`` its integer, the leftmost argument the most significant bit: 1 for a key of
    ``keys`` not ``present`` in this grouping set; an argument that is no key is refused."""
    if isinstance(tree, GroupingCall):
        value = 0
        for arg in tree.args:
            if not any(arg == k for k in keys):
                raise GroupingSetError(construct=tree.text, reason="GROUPING takes grouping keys only")
            value = value * 2 + (0 if any(arg == p for p in present) else 1)
        return Literal(value=Decimal(value))
    if isinstance(tree, (tuple, list)):
        return type(tree)(_settled(t, present=present, keys=keys) for t in tree)
    if not isinstance(tree, BaseModel):
        return tree
    return tree.model_copy(update={f: _settled(getattr(tree, f), present=present, keys=keys)
                                   for f in type(tree).model_fields})


def _structural_problem(query: SqlQuery) -> None:
    """Refuse a form a later change lowers, anywhere in ``query``, before anything is resolved."""
    for cte in query.ctes:
        _structural_problem(cte.query)
    _body_problem(query.body)
    for item in query.order_by:
        _expression_problem(item.expr)


def _body_problem(body: Any) -> None:
    if isinstance(body, SetOperation):
        _body_problem(body.left)
        _body_problem(body.right)
        return
    if isinstance(body, SqlQuery):
        _structural_problem(body)
        return
    select: SqlSelect = body
    if select.source is None:
        raise UnsupportedSlayerSqlError(construct="FROM", reason="a statement without FROM")
    _source_problem(select.source)
    exprs = [i.expr for i in select.items if i.expr is not None] + [select.where, select.having]
    exprs += _grouping_exprs(select.group_by.elements if select.group_by is not None else ())
    for expr in exprs:
        _expression_problem(expr)


def _grouping_exprs(elements: Sequence[GroupingElement]) -> List[SqlExpr]:
    return [x for e in elements for x in ([e.expr] if e.expr is not None else _grouping_exprs(e.members))]


def _expression_problem(expr: Optional[SqlExpr]) -> None:
    for query in expr.subqueries if expr is not None else ():
        _structural_problem(query)


def _source_problem(source: Any) -> None:
    if isinstance(source, JoinedTable):
        raise UnsupportedSlayerSqlError(construct="JOIN", reason="a join of relations")
    if isinstance(source, DerivedTable):
        _structural_problem(source.query)


def _stage_source(stage: str, *, names: Sequence[str], keys: Sequence[str]) -> Source:
    return Source(population=stage, columns=[Column(name=n, value=DottedRef(parts=(stage, k)))
                                             for n, k in zip(names, keys)])


class Lowering:
    """Lowers one statement; holds the stages it emits, the datasource its relations live in, the guards its scalar
    subqueries need and the deprecations it read."""

    def __init__(self, resolver: CatalogResolver, *, conformance: SqlConformance, data_source: Optional[str]) -> None:
        self.resolver = resolver
        self.strict = conformance is SqlConformance.OSSIE_L2
        self.prefer = data_source
        self.data_source: Optional[str] = None
        self.stages: List[Dict[str, Any]] = []
        self.guards: List[Guard] = []
        self.warnings: List[Any] = []
        self._warned: Set[str] = set()
        self._models: Optional[List[CatalogModel]] = None
        self._keys = 0
        self._relationships = 0

    def key(self) -> str:
        """A result key no other column of the statement has, a stage's included."""
        self._keys += 1
        return f"_{self._keys}"

    def relationship(self) -> str:
        """A query-local relationship name no other of the statement has."""
        self._relationships += 1
        return f"sql_rel_{self._relationships}"

    # ---- the conformance -------------------------------------------------------
    def reading(self, construct: str, clause: str, reason: str, hint: Optional[str]) -> None:
        """A form only ``slayer`` reads: refused under ``ossie-l2``."""
        if self.strict:
            raise OssieL2RefusalError(construct=construct, clause=clause, reason=reason, hint=hint)

    def warned(self, spelling: str) -> bool:
        """Whether the statement already warned of deprecated ``spelling``: a subquery may be lowered more than once."""
        seen = spelling in self._warned
        self._warned.add(spelling)
        return seen

    def layer1(self, expr: Optional[SqlExpr], clause: str) -> None:
        """Under ``ossie-l2``, every expression is Ossie Layer 1."""
        if self.strict and expr is not None:
            problem = read_expression(expr.outer_text)
            if problem is not None:
                raise OssieL2RefusalError(construct=expr.text, clause=clause, reason=problem,
                                          hint="Write it in Ossie Layer 1, or run it under the slayer conformance")

    # ---- statements --------------------------------------------------------------
    async def statement(self, query: SqlQuery) -> Conversion:
        _structural_problem(query)
        final, outputs = await self.query(query, scope=(), top=True)
        assert final is not None
        return Conversion(queries=[*self.stages, final], columns=outputs, data_source=self.data_source,
                          guards=self.guards, warnings=self.warnings)

    async def query(self, query: SqlQuery, *, scope: Tuple[_Cte, ...], top: bool, outer: Optional[OuterScope] = None,
                    outermost: bool = False) -> Lowered:
        """``query`` lowered; ``outermost`` reads its select list as the outermost statement's (an input of its set
        operation)."""
        for cte in query.ctes:
            scope = (*scope, _Cte(name=cte.name, query=cte.query, scope=scope))
        if isinstance(query.body, SqlSelect):
            return await _SelectLowering(self, query, scope=scope, top=top, outer=outer, outermost=outermost).run()
        return await self.compound(query, scope=scope, top=top)

    async def subquery_rows(self, query: SqlQuery, *, scope: Tuple[Any, ...], outer: OuterScope,
                            empty: bool = False) -> SubqueryRows:
        """A subquery's result rows, one column per select item then one per correlation key; with ``empty`` its
        rows over no input (its correlations read as false)."""
        if isinstance(query.body, SqlSelect):
            for cte in query.ctes:
                scope = (*scope, _Cte(name=cte.name, query=cte.query, scope=scope))
            lowering = _SelectLowering(self, query.model_copy(update={"ctes": ()}), scope=scope, top=False, outer=outer,
                                       empty=empty)
            source = (await lowering.run())[1]
            return SubqueryRows(source=source, width=len(lowering.items), keys=lowering.correlated,
                                unique=lowering.unique, aggregated=lowering.aggregates)
        source = (await self.query(query, scope=scope, top=False))[1]
        return SubqueryRows(source=source, width=len(source.columns))

    async def relation(self, source: Any, *, scope: Tuple[_Cte, ...]) -> Source:
        if isinstance(source, DerivedTable):
            inner = (await self.query(source.query, scope=scope, top=False))[1]
            names = [(source.alias,)] if source.alias is not None else []
            return inner.named(source.alias, names=names)
        table: TableName = source
        if len(table.parts) == 1:
            cte = next((c for c in reversed(scope) if same_name(table.parts[0], c.name.name)), None)
            if cte is not None:
                inner = (await self.query(cte.query, scope=cte.scope, top=False))[1]
                return inner.named(table.alias, names=[(cte.name,)])
        dataset = await self.dataset(table.parts)
        if self.data_source is not None and dataset.data_source != self.data_source:
            raise UnsupportedSlayerSqlError(
                construct=written_name(table.parts),
                reason=f"a statement over two datasources, {self.data_source!r} and {dataset.data_source!r}")
        self.data_source = dataset.data_source
        columns = [Column(name=f, value=DottedRef(parts=(dataset.name, f))) for f in dataset.fields]
        columns += [Column(name=m.name, measure=Measure(name=m.name, definition=DottedRef(
            parts=(dataset.name, m.name), evaluated=True))) for m in dataset.measures]
        model, name = SqlName(name=dataset.model), SqlName(name=dataset.name)
        bound = Source(population=dataset.name, dataset=dataset, columns=columns)
        return bound.named(table.alias, names=[(name,), (model, name)])

    async def models(self) -> List[CatalogModel]:
        if self._models is None:
            models = await self.resolver.models()
            if self.prefer is not None:
                models = [m for m in models if m.data_source == self.prefer]
            self._models = models
        return self._models

    async def dataset(self, parts: Sequence[SqlName]) -> CatalogDataset:
        written = written_name(parts)
        models = await self.models()
        if len(parts) == 2:
            owners = [m for m in models if same_name(parts[0], m.name)]
            found = [(m, d) for m in owners for d in m.datasets if same_name(parts[1], d)]
            candidates = [f"{m.name}.{d}" for m in owners for d in m.datasets]
        elif len(parts) == 1:
            found = [(m, d) for m in models for d in m.datasets if same_name(parts[0], d)]
            candidates = [f"{m.name}.{d}" for m, d in found]
        else:
            found, candidates = [], []
        if len(found) > 1:
            raise SlayerSqlRelationError(name=written, candidates=candidates, ambiguous=True)
        if not found:
            raise SlayerSqlRelationError(name=written, candidates=candidates)
        model, name = found[0]
        return await self.resolver.dataset(model=model, name=name)

    def stage(self, native: Native) -> str:
        name = f"sql_stage_{len(self.stages) + 1}"
        self.stages.append(native.dump(name))
        return name

    def entry_stage(self, entry: Dict[str, Any]) -> str:
        """``entry``, a native query object, as a stage."""
        name = f"sql_stage_{len(self.stages) + 1}"
        self.stages.append({"name": name, **entry})
        return name

    def materialized(self, source: Source, *, operator: str) -> Tuple[str, List[str]]:
        """``source`` as a stage of its columns in order, and their keys; an unevaluated measure is refused (§7.8)."""
        column = next((c for c in source.columns if c.measure is not None), None)
        if column is not None:
            assert column.measure is not None
            measure = column.measure.name
            raise MeasureTypeError(construct=f"{operator} over {measure}", clause=_SELECT,
                                   reason=f"a set operation over the unevaluated measure {measure!r} ({column.name})",
                                   hint=f"Evaluate it first: AGG({column.name})")
        native = Native(population=source.population, filters=[text_of(f) for f in source.filters],
                        relationships=list(source.relationships), distinct=False)
        keys = [self.key() for _ in source.columns]
        native.dimensions = [{"field": text_of(c.value), "alias": k} for c, k in zip(source.columns, keys)]
        return self.stage(native), keys

    # ---- set operations ------------------------------------------------------------
    async def compound(self, query: SqlQuery, *, scope: Tuple[_Cte, ...], top: bool) -> Lowered:
        """A set operation or a parenthesised body, with ``query``'s ordering and row limits over its result."""
        body = query.body
        if isinstance(body, SetOperation):
            left = await self.set_input(body.left, scope=scope, outermost=top, operator=_operator(body))
            right = await self.set_input(body.right, scope=scope, outermost=top, operator=_operator(body))
            entry: Dict[str, Any] = {"operation": body.op.lower(), "all": body.all, "inputs": [left[0], right[0]]}
            return self.combined(entry, names=left[1], keys=left[2], query=query, top=top)
        stage, names, keys = await self.set_input(body, scope=scope, outermost=top, operator="a query body")
        return self.combined(self.over(stage, keys), names=names, keys=keys, query=query, top=top)

    @staticmethod
    def over(stage: str, keys: Sequence[str]) -> Dict[str, Any]:
        """A native entry reading every column of ``stage``."""
        return Native(population=stage, distinct=False, dimensions=[
            {"field": text_of(DottedRef(parts=(stage, k))), "alias": k} for k in keys]).dump()

    def combined(self, entry: Dict[str, Any], *, names: List[str], keys: List[str], query: SqlQuery,
                 top: bool) -> Lowered:
        """``entry`` ordered and limited as ``query`` says: the final entry at the top, else a stage."""
        names = result_names(names) if top else names
        order = [self.set_order(item, names=names, keys=keys) for item in query.order_by]
        entry = {**entry, **({"order": order} if order else {})}
        for key, value in (("limit", query.limit), ("offset", query.offset)):
            if value is not None:
                entry[key] = value
        if top:
            return entry, [OutputColumn(name=n, key=k) for n, k in zip(names, keys)]
        return None, _stage_source(self.entry_stage(entry), names=names, keys=keys)

    async def set_input(self, body: Any, *, scope: Tuple[_Cte, ...], outermost: bool,
                        operator: str) -> Tuple[str, List[str], List[str]]:
        """``body`` as a stage: its name, its columns' names and keys."""
        if isinstance(body, SetOperation):
            left = await self.set_input(body.left, scope=scope, outermost=outermost, operator=_operator(body))
            right = await self.set_input(body.right, scope=scope, outermost=outermost, operator=_operator(body))
            entry = {"operation": body.op.lower(), "all": body.all, "inputs": [left[0], right[0]]}
            return self.entry_stage(entry), left[1], left[2]
        query = SqlQuery(body=body) if isinstance(body, SqlSelect) else body
        source = (await self.query(query, scope=scope, top=False, outermost=outermost))[1]
        stage, keys = self.materialized(source, operator=operator)
        return stage, [c.name for c in source.columns], keys

    @staticmethod
    def set_order(item: SqlOrderItem, *, names: List[str], keys: List[str]) -> Dict[str, Any]:
        """An ``ORDER BY`` item over a set operation's result, naming one of its columns by name or ordinal."""
        tree = item.expr.tree
        number = _ordinal(tree)
        chosen: Optional[str] = None
        if number is not None and 1 <= number <= len(keys):
            chosen = keys[number - 1]
        elif isinstance(tree, Ref) and not tree.evaluated:
            name = SqlName(name=tree.name, quoted=tree.quoted)
            chosen = next((k for n, k in zip(names, keys) if same_name(name, n)), None)
        if chosen is None:
            raise SlayerSqlColumnError(name=item.expr.text, candidates=names,
                                       reason="the ORDER BY of a set operation names its result columns")
        direction = "desc" if item.descending else "asc"
        return {"field": chosen, "direction": direction, "nulls": item.nulls or ("first" if item.descending else "last")}


def _operator(body: SetOperation) -> str:
    return f"{body.op}{' ALL' if body.all else ''}"


class _SelectLowering:
    """One ``SELECT`` with its query's ordering and row limits. Inside a subquery, each correlation with ``outer`` (an
    equality with one of its columns) becomes a key of its rows, false over ``empty`` input; ``group_by`` is one
    grouping set of the statement, the keys of the others ``absent``."""

    def __init__(self, owner: Lowering, query: SqlQuery, *, scope: Tuple[Any, ...], top: bool,
                 outer: Optional[OuterScope] = None, outermost: bool = False, empty: bool = False,
                 group_by: Optional[GroupBy] = None, absent: Sequence[SqlExpr] = ()) -> None:
        self.owner = owner
        self.query = query
        self.select: SqlSelect = query.body
        self.scope = scope
        self.top = top
        self.outermost = top or outermost
        self.outer = outer
        self.empty = empty
        self.group = group_by if group_by is not None else self.select.group_by
        self.absent = list(absent)
        self.items: List[_Item] = []
        self.source: Source = Source(population="", columns=[])
        self.relationships: List[Dict[str, Any]] = []
        self.guards: List[PendingGuard] = []
        self.where_filters: List[Tuple[Any, int]] = []
        self.conjunct: Optional[int] = None
        self.expr: Optional[SqlExpr] = None
        self.subqueries = SubqueryLowering(self)
        #: Each correlation: the inner key tree and the enclosing query's column it equals.
        self.correlations: List[Tuple[Any, OuterRef]] = []
        #: Each correlation key of the rows this query returns: its column, and the enclosing column it equals.
        self.correlated: List[Tuple[str, OuterRef]] = []
        self.unique = False
        self.aggregates = False

    @property
    def outer_scope(self) -> OuterScope:
        """This query's relation, as the enclosing scope of a subquery it holds."""
        return OuterScope(source=self.source, parent=self.outer)

    def binder(self, clause: str, *, conjunct: Any = None) -> Binder:
        return Binder(self.source, clause=clause, reading=self.owner.reading, outer=self.outer,
                      subqueries=self.subqueries.lower, conjunct=conjunct)

    async def bind(self, expr: SqlExpr, clause: str) -> Tuple[Any, Use]:
        tree, use = await self.bind_tree(expr.tree, expr, clause)
        self.owner.layer1(expr, clause)
        if use.outer:
            refuse_correlation(expr.text, f"a correlation in {clause}")
        return tree, use

    async def bind_tree(self, tree: Any, expr: SqlExpr, clause: str, *, conjunct: Any = None) -> Tuple[Any, Use]:
        """``tree``, a part of ``expr``, bound in ``clause``."""
        use = Use()
        previous, self.expr = self.expr, expr
        try:
            return await self.binder(clause, conjunct=conjunct).bind(tree, use), use
        finally:
            self.expr = previous

    @property
    def keyed(self) -> List[Tuple[Any, OuterRef]]:
        """The correlations that key this query's rows (none over empty input)."""
        return [] if self.empty else self.correlations

    async def run(self) -> Lowered:
        self.source = await self.owner.relation(self.select.source, scope=self.scope)
        if self.group is not None and not self.group.all and not self.group.plain:
            return await self.grouping_sets()
        await self.select_list()
        where = await self.where()
        keys, grouped = await self.group_by()
        having = await self.having()
        aggregated = (grouped or having is not None or where[1]
                      or any(i.kind == "aggregate" for i in self.items))
        self.settle_pending(aggregated=aggregated)
        filters = [*self.source.filters, *where[0]]
        filters += [Cmp(op="is not", left=inner, right=Literal(value=None)) for inner, _ in self.keyed]
        if self.empty and self.correlations:
            filters.append(Literal(value=False))
        self.aggregates = aggregated
        if aggregated:
            out = await self.aggregated(keys=keys, explicit=grouped, filters=filters, having=having or [])
        else:
            out = await self.rows(filters=filters)
        self.emit_guards()
        return out

    # ---- the select list ---------------------------------------------------------
    async def select_list(self) -> None:
        for item in self.select.items:
            if item.star is not None:
                self.star(item)
            else:
                self.items.append(await self.item(item))
        names = result_names([i.name for i in self.items]) if self.outermost else [i.name for i in self.items]
        for item, name in zip(self.items, names):
            item.name, item.key = name, self.owner.key()

    def star(self, item: SelectItem) -> None:
        qualifier = item.star or ()
        if qualifier and not any(len(q) == len(qualifier) and all(same_name(w, n.name) for w, n in zip(qualifier, q))
                                 for q in self.source.qualifiers):
            raise SlayerSqlColumnError(name=f"{written_name(qualifier)}.*", candidates=[
                written_name(q) for q in self.source.qualifiers], reason="the star names no relation of FROM")
        written = f"{written_name(qualifier)}.*" if qualifier else "*"
        for column in self.source.columns:
            if column.measure is None:
                self.items.append(_Item(name=column.name, text=column.name, tree=column.value, kind="value",
                                        fields=[(column.name, column.value)]))
            elif self.outermost:
                self.owner.reading(written, _SELECT, "a top-level star returns its relation's fields only under the "
                                                     "slayer conformance", "List the columns, evaluating each measure with AGG")
            else:
                self.items.append(_Item(name=column.name, text=column.name, kind="measure", measure=column.measure))

    async def item(self, item: SelectItem) -> _Item:
        expr = item.expr
        assert expr is not None
        name = item.alias.name if item.alias is not None else self.default_name(expr)
        if item.metric or item.to_measure:
            return await self.metric(item, expr, name=name)
        tree = expr.tree
        if isinstance(tree, (Ref, DottedRef)) and not tree.evaluated and not self.outermost:
            found = resolve(self.source, tree).column
            if found is not None and found.measure is not None:
                self.owner.layer1(expr, _SELECT)
                return _Item(name=name, text=expr.text, kind="pending", measure=found.measure)
        bound, use = await self.bind(expr, _SELECT)
        kind = "aggregate" if use.aggregate else "value"
        return _Item(name=name, text=expr.text, tree=bound, kind=kind, fields=use.fields, window=use.window)

    @staticmethod
    def default_name(expr: SqlExpr) -> str:
        tree = expr.tree
        if isinstance(tree, Ref):
            return tree.name
        if isinstance(tree, DottedRef):
            return tree.parts[-1]
        return expr.text

    async def metric(self, item: SelectItem, expr: SqlExpr, *, name: str) -> _Item:
        """``METRIC(expr) AS name``, or its deprecated spelling ``expr TO MEASURE AS name``: a measure of the
        subquery, defined by an aggregate expression."""
        written = f"METRIC({expr.text})"
        if item.to_measure:
            self.owner.reading(f"{expr.text} TO MEASURE AS {name}", _SELECT,
                               "Ossie defines a measure with METRIC() only", f"{written} AS {name}")
            if not self.owner.warned(f"{expr.text} TO MEASURE AS {name}"):
                self.owner.warnings.append(deprecated_input(f"{expr.text} TO MEASURE AS {name}", f"{written} AS {name}",
                                                            removal="3.0"))
        bound, use = await self.bind(expr, _SELECT)
        if use.fields or not use.aggregate:
            construct = use.fields[0][0] if use.fields else expr.text
            raise MeasureTypeError(construct=construct, clause=_SELECT,
                                   reason="METRIC defines a measure from an aggregate; this reads a value outside one",
                                   hint="Aggregate every field the definition reads, e.g. METRIC(SUM(sal))")
        if self.outermost:
            self.owner.reading(written, _SELECT, "a statement returns an unevaluated measure only under the slayer "
                                                 "conformance", "Define the measure in a subquery and evaluate it with AGG")
            return _Item(name=name, text=written, tree=bound, kind="aggregate")
        return _Item(name=name, text=written, kind="measure", measure=Measure(name=name, definition=bound))

    def settle_pending(self, *, aggregated: bool) -> None:
        """A bare measure in a subquery: carried when its statement does not aggregate, evaluated when it does."""
        for item in self.items:
            if item.kind != "pending":
                continue
            assert item.measure is not None
            if aggregated:
                self.owner.reading(item.text, _SELECT, "a bare measure is evaluated as AGG of it only under the slayer "
                                                       "conformance", f"AGG({item.text})")
                item.kind, item.tree = "aggregate", item.measure.evaluated()
            else:
                item.kind = "measure"

    # ---- WHERE, GROUP BY, HAVING -------------------------------------------------
    async def where(self) -> Tuple[List[Any], bool]:
        expr = self.select.where
        if expr is None:
            return [], False
        self.owner.layer1(expr, _WHERE)
        trees: List[Any] = []
        aggregate = False
        for i, conjunct in enumerate(_conjuncts(expr.tree)):
            self.conjunct = i
            pair = await self.correlation(conjunct, expr)
            if pair is not None:
                self.correlations.append(pair)
                continue
            tree, use = await self.bind_tree(conjunct, expr, _WHERE, conjunct=conjunct)
            if use.outer:
                refuse_correlation(statement_text(conjunct), "a correlation that is not an equality of an inner value and a "
                                                      "column of the enclosing query")
            aggregate = aggregate or use.aggregate
            for part in _conjuncts(tree):
                trees.append(part)
                self.where_filters.append((part, i))
        self.conjunct = None
        if aggregate:
            self.owner.reading(expr.text, _WHERE, "an aggregate in WHERE filters groups only under the slayer "
                                                  "conformance", "HAVING")
        return trees, aggregate

    async def correlation(self, conjunct: Any, expr: SqlExpr) -> Optional[Tuple[Any, OuterRef]]:
        """``inner = outer``, ``outer`` a column of the enclosing query and ``inner`` reading none: the pair."""
        if self.outer is None or not (isinstance(conjunct, Cmp) and conjunct.op == "=="):
            return None
        left, left_use = await self.bind_tree(conjunct.left, expr, _WHERE)
        right, right_use = await self.bind_tree(conjunct.right, expr, _WHERE)
        for inner, inner_use, outer in ((left, left_use, right), (right, right_use, left)):
            if isinstance(outer, OuterRef) and not inner_use.outer and not inner_use.aggregate:
                return inner, outer
        return None

    async def group_by(self) -> Tuple[List[Any], bool]:
        group = self.group
        if group is None:
            return [], False
        if group.all:
            return [i.tree for i in self.items if i.kind == "value"], True
        return [await self.key(expr) for expr in group.items], True

    async def key(self, expr: SqlExpr) -> Any:
        tree = expr.tree
        number = _ordinal(tree)
        if number is not None:
            if not 1 <= number <= len(self.items):
                raise SlayerSqlColumnError(name=str(number), candidates=[i.name for i in self.items],
                                           reason=f"GROUP BY {number} names no select item")
            chosen = self.items[number - 1]
            if chosen.kind != "value":
                raise MeasureTypeError(construct=expr.text, clause=_GROUP_BY, reason="it names an aggregate or measure",
                                       hint="Group by fields")
            return chosen.tree
        if isinstance(tree, Ref) and not tree.evaluated:
            name = SqlName(name=tree.name, quoted=tree.quoted)
            if find_column(self.source, name, written=tree.name) is None:
                alias = next((i for i in self.items if same_name(name, i.name)), None)
                if alias is not None and alias.kind == "value":
                    return alias.tree
        bound, use = await self.bind(expr, _GROUP_BY)
        if use.aggregate:
            raise MeasureTypeError(construct=expr.text, clause=_GROUP_BY, reason="an aggregate is no grouping key",
                                   hint="Group by fields; aggregate in the select list")
        return bound

    async def having(self) -> Optional[List[Any]]:
        expr = self.select.having
        if expr is None:
            return None
        self.owner.layer1(expr, _HAVING)
        trees: List[Any] = []
        for conjunct in _conjuncts(expr.tree):
            tree, use = await self.bind_tree(conjunct, expr, _HAVING, conjunct=conjunct)
            if use.outer:
                refuse_correlation(expr.text, f"a correlation in {_HAVING}")
            trees.extend(_conjuncts(tree))
        return trees

    # ---- grouping sets -------------------------------------------------------------
    async def grouping_sets(self) -> Lowered:
        """``GROUP BY`` with grouping sets: the ``UNION ALL`` of the statement grouped by each set (SQL standard)."""
        assert self.group is not None
        sets = grouping_sets(self.group.elements)
        every: List[SqlExpr] = []
        for key in _grouping_exprs(self.group.elements):
            if not any(key.tree == e.tree for e in every):
                every.append(key)
        inputs: List[str] = []
        names: List[str] = []
        keys: List[str] = []
        planned, hidden = self.result_order()
        select = self.select.model_copy(update={"items": (*self.select.items, *hidden)})
        width = 0
        for in_set in sets:
            group = GroupBy(elements=tuple(GroupingElement(kind="key", expr=k) for k in in_set), start=self.group.start)
            branch = _SelectLowering(self.owner, SqlQuery(body=select), scope=self.scope, top=False,
                                     outer=self.outer, outermost=self.outermost, empty=self.empty, group_by=group,
                                     absent=every)
            source = (await branch.run())[1]
            stage, stage_keys = self.owner.materialized(source, operator="GROUP BY")
            inputs.append(stage)
            if not names:
                names, keys, width = [c.name for c in source.columns], stage_keys, len(branch.items)
                # The branches' rows: their select items (the hidden ones last), then their correlation keys.
                self.items, self.aggregates = branch.items[:width - len(hidden)], True
                self.correlated = [(names[width + i], outer) for i, (_, outer) in enumerate(branch.correlated)]
        order = self.union_order(planned)
        entry = ({"operation": "union", "all": not self.select.distinct, "inputs": inputs} if len(inputs) > 1
                 else self.owner.over(inputs[0], keys))
        if self.correlated and (self.query.limit is not None or self.query.offset is not None):
            # Limited per outer row: the union ranked within each correlation key.
            ranks = [self.owner.set_order(item, names=names, keys=keys) for item in order]
            positions = [*range(len(self.items)), *range(width, width + len(self.correlated))]
            return None, self.ranked(self.owner.entry_stage(entry), columns=[(names[i], keys[i]) for i in positions],
                                     partition=keys[width:width + len(self.correlated)],
                                     order=[(r["field"], r["direction"] == "desc", r["nulls"]) for r in ranks])
        query = self.query.model_copy(update={"order_by": order})
        out, columns = self.owner.combined(entry, names=names, keys=keys, query=query, top=self.top)
        dropped = set(keys[len(self.items):width])
        if out is not None:
            return out, [c for c in columns if c.key not in dropped]
        assert columns is not None
        return None, columns.model_copy(update={"columns": [c for c in columns.columns
                                                            if c.value.parts[-1] not in dropped]})

    def union_order(self, planned: List[Tuple[SqlOrderItem, Optional[int]]]) -> Tuple[SqlOrderItem, ...]:
        """``planned``'s ordering over the union: a hidden item by its position, after the visible select items, so no
        name of the expanded select list can shadow it; an ordinal past the visible ones is refused."""
        visible = len(self.items)
        order = []
        for item, h in planned:
            number = _ordinal(item.expr.tree) if h is None else None
            if number is not None and not 1 <= number <= visible:
                raise SlayerSqlColumnError(name=str(number), candidates=[i.name for i in self.items],
                                           reason=f"ORDER BY {number} names no select item")
            order.append(item if h is None else item.model_copy(update={"expr": SqlExpr(
                tree=Literal(value=Decimal(visible + h + 1)), text=str(visible + h + 1), start=item.expr.start)}))
        return tuple(order)

    def result_order(self) -> Tuple[List[Tuple[SqlOrderItem, Optional[int]]], List[SelectItem]]:
        """The ``ORDER BY`` over the grouping sets' union: an item naming a select item kept, any other expression
        paired with the index of the hidden select item every branch reads it as."""
        named = {(i.alias.name if i.alias is not None else self.default_name(i.expr)).lower()
                 for i in self.select.items if i.expr is not None}
        planned: List[Tuple[SqlOrderItem, Optional[int]]] = []
        hidden: List[SelectItem] = []
        for item in self.query.order_by:
            tree = item.expr.tree
            if _ordinal(tree) is not None or (isinstance(tree, Ref) and not tree.evaluated and tree.name.lower() in named):
                planned.append((item, None))
                continue
            planned.append((item, len(hidden)))
            name = next(n for n in (f"_order_{i}" for i in range(len(hidden) + 1, len(hidden) + len(named) + 2))
                        if n not in named)
            named.add(name)
            hidden.append(SelectItem(expr=item.expr, alias=SqlName(name=name), start=item.expr.start))
        return planned, hidden

    async def absent_keys(self, present: List[Any]) -> List[Any]:
        """The keys of the statement's other grouping sets, bound, that this set does not hold."""
        out: List[Any] = []
        for expr in self.absent:
            tree = await self.key(expr)
            if not any(tree == p for p in present) and not any(tree == o for o in out):
                out.append(tree)
        return out

    # ---- ORDER BY ------------------------------------------------------------------
    async def order(self) -> List[Dict[str, Any]]:
        return [await self.order_item(o) for o in self.query.order_by]

    async def order_item(self, item: SqlOrderItem) -> Dict[str, Any]:
        direction = "desc" if item.descending else "asc"
        nulls = item.nulls or ("first" if item.descending else "last")
        return {"field": await self.order_key(item.expr), "direction": direction, "nulls": nulls}

    def named_item(self, expr: SqlExpr) -> Optional[_Item]:
        """The select item ``expr`` names by ordinal or alias."""
        tree = expr.tree
        number = _ordinal(tree)
        if number is not None:
            if not 1 <= number <= len(self.items):
                raise SlayerSqlColumnError(name=str(number), candidates=[i.name for i in self.items],
                                           reason=f"ORDER BY {number} names no select item")
            return self.items[number - 1]
        if isinstance(tree, Ref) and not tree.evaluated:
            name = SqlName(name=tree.name, quoted=tree.quoted)
            return next((i for i in self.items if same_name(name, i.name) and i.kind != "measure"), None)
        return None

    async def order_key(self, expr: SqlExpr) -> str:
        named = self.named_item(expr)
        if named is not None:
            return named.key
        bound, _use = await self.bind(expr, _ORDER_BY)
        chosen = next((i for i in self.items if i.kind in ("value", "aggregate") and i.tree == bound), None)
        return chosen.key if chosen is not None else text_of(bound)

    async def order_trees(self) -> List[OrderItem]:
        """The ordering as window order items over this query's rows."""
        out = []
        for item in self.query.order_by:
            named = self.named_item(item.expr)
            tree = named.tree if named is not None and named.kind == "value" else (await self.bind(item.expr, _ORDER_BY))[0]
            nulls = item.nulls or ("first" if item.descending else "last")
            out.append(OrderItem(value=tree, descending=item.descending, nulls=nulls))
        return out

    # ---- lowering ------------------------------------------------------------------
    def native(self, *, filters: List[Any], distinct: bool = True) -> Native:
        return Native(population=self.source.population, filters=[text_of(f) for f in filters], distinct=distinct,
                      relationships=self.own_relationships())

    def own_relationships(self) -> List[Dict[str, Any]]:
        """The query-local relationships this query's population carries: its relation's and its subqueries'."""
        return [*self.source.relationships, *self.relationships]

    async def aggregated(self, *, keys: List[Any], explicit: bool, filters: List[Any], having: List[Any]) -> Lowered:
        measure = next((i for i in self.items if i.kind == "measure"), None)
        if measure is not None:
            raise MeasureTypeError(construct=measure.text, clause=_SELECT,
                                   reason="a measure is defined in a query that aggregates",
                                   hint="Define it in a subquery without GROUP BY, and aggregate where it is read")
        filters = await self.settle_grouping_set(keys=keys, filters=filters, having=having)
        keys = self.grouping_keys(keys, explicit=explicit)
        inner_keys = [inner for inner, _ in self.keyed]
        self.unique = all(any(k == i for i in inner_keys) for k in keys)
        keys = [*keys, *(i for i in inner_keys if not any(i == k for k in keys))]
        native = self.native(filters=filters)
        row_constants = [i for i in self.items if self.constant(i) and _reads_column(i.tree)]
        hidden = self.positions(native, keys=keys, row_constants=row_constants)
        self.correlated = [(self.key_alias(inner, hidden=hidden), outer) for inner, outer in self.keyed]
        if row_constants or (hidden and self.select.distinct and not self.keyed):
            native = self.projected(native, row_constants=row_constants)
        if self.keyed and (self.query.limit is not None or self.query.offset is not None):
            return None, await self.per_key_window(native)
        return await self.finish(native)

    async def settle_grouping_set(self, *, keys: List[Any], filters: List[Any], having: List[Any]) -> List[Any]:
        """Each key of another grouping set read as a typed NULL in the select list and ``having``, and each
        ``GROUPING(…)`` its integer; the row ``filters`` then ``having``."""
        absent = await self.absent_keys(keys) if self.absent else []
        every = [*keys, *absent]
        for item in self.items:
            nulled = _absent_nulls(item.tree, absent, dataset=self.source.dataset)
            if nulled != item.tree and item.kind == "value":
                fields = [(w, t) for w, t in item.fields if any(t == k for k in keys)]
                item.kind, item.fields = ("value" if not _reads_column(nulled) else "aggregate"), fields
            item.tree = _settled(nulled, present=keys, keys=every)
        having = [_absent_nulls(h, absent, dataset=self.source.dataset) for h in having]
        return [_settled(f, present=keys, keys=every) for f in (*filters, *having)]

    def positions(self, native: Native, *, keys: List[Any], row_constants: List[_Item]) -> List[Tuple[Any, str]]:
        """The select items and grouping keys as ``native``'s dimensions and metrics; the keys no item projects, with
        their result keys."""
        for item in self.items:
            if item.kind != "value" or (self.constant(item) and item not in row_constants):
                native.metrics.append({"metric": text_of(item.tree), "alias": item.key})
            elif item not in row_constants:
                self.dimension(native, item.tree, item.key)
        hidden: List[Tuple[Any, str]] = []
        for key in keys:
            if not any(i.kind == "value" and i.tree == key and i not in row_constants for i in self.items):
                hidden.append((key, self.owner.key()))
                self.dimension(native, key, hidden[-1][1])
        return hidden

    def projected(self, native: Native, *, row_constants: List[_Item]) -> Native:
        """``native`` as a stage, read back as the select items in order: a constant reading a singleton read in every
        row, and the correlation keys after them."""
        stage = self.owner.stage(native)
        out = Native(population=stage, distinct=self.select.distinct)
        for item in self.items:
            field = item.tree if item in row_constants else DottedRef(parts=(stage, item.key))
            out.dimensions.append({"field": text_of(field), "alias": item.key})
        for alias, _outer in self.correlated:
            out.dimensions.append({"field": text_of(DottedRef(parts=(stage, alias))), "alias": alias})
        return out

    def key_alias(self, inner: Any, *, hidden: List[Tuple[Any, str]]) -> str:
        """The result key carrying grouping key ``inner``: a select item's, or its hidden dimension's."""
        item = next((i for i in self.items if i.kind == "value" and i.tree == inner), None)
        return item.key if item is not None else next(alias for key, alias in hidden if key == inner)

    @staticmethod
    def constant(item: _Item) -> bool:
        """A select item reading no column of the relation: the same in every row of an aggregated statement."""
        return item.kind == "value" and not item.fields

    def grouping_keys(self, keys: List[Any], *, explicit: bool) -> List[Any]:
        """``keys`` plus each ungrouped value item (``slayer`` only); a field read outside an aggregate must be a key."""
        keys = list(keys)
        for item in self.items:
            if item.kind == "aggregate":
                loose = next((w for w, tree in item.fields if not any(k == tree for k in keys)), None)
                if loose is not None:
                    self.owner.reading(loose, _SELECT, "a field outside an aggregate must be a grouping key",
                                       _GROUP_HINT)
                continue
            if item.kind != "value" or self.constant(item) or any(k == item.tree for k in keys):
                continue
            if explicit and all(any(k == tree for k in keys) for _, tree in item.fields):
                continue
            self.owner.reading(item.text, _SELECT, "a select item outside GROUP BY is a grouping key only under the "
                                                   "slayer conformance", _GROUP_HINT)
            keys.append(item.tree)
        return keys

    @staticmethod
    def dimension(native: Native, tree: Any, key: str) -> None:
        if isinstance(tree, DateTrunc):
            native.time_dimensions.append({"field": text_of(tree.value), "granularity": tree.unit, "alias": key})
        else:
            native.dimensions.append({"field": text_of(tree), "alias": key})

    async def rows(self, *, filters: List[Any]) -> Lowered:
        measures = [i for i in self.items if i.kind == "measure"]
        limited = self.query.limit is not None or self.query.offset is not None
        windowed = any(i.window for i in self.items)
        if self.select.distinct and measures:
            raise MeasureTypeError(construct="DISTINCT", clause=_SELECT,
                                   reason=f"DISTINCT over the unevaluated measure {measures[0].name!r}",
                                   hint=f"Evaluate it first: AGG({measures[0].name})")
        if self.keyed and limited:
            return None, await self.limited_per_key(filters=filters)
        if self.keyed:
            self.correlated = [(self.owner.key(), outer) for _inner, outer in self.keyed]
        if self.top or self.select.distinct:
            native = self.native(filters=filters, distinct=self.select.distinct)
            for item in self.items:
                native.dimensions.append({"field": text_of(item.tree), "alias": item.key})
            for (alias, _outer), (inner, _) in zip(self.correlated, self.keyed):
                native.dimensions.append({"field": text_of(inner), "alias": alias})
            return await self.finish(native)
        if limited or windowed:
            return None, await self.raw_stage(filters=filters)
        columns = [Column(name=i.name, value=i.tree) if i.kind != "measure" else Column(name=i.name, measure=i.measure)
                   for i in self.items]
        columns += [Column(name=alias, value=inner) for (alias, _outer), (inner, _) in zip(self.correlated, self.keyed)]
        return None, Source(population=self.source.population, dataset=self.source.dataset, columns=columns,
                            filters=filters, relationships=self.own_relationships())

    async def limited_per_key(self, *, filters: List[Any]) -> Source:
        """A correlated subquery's ``ORDER BY`` / ``LIMIT`` / ``OFFSET`` applied per outer row: its rows numbered
        within each correlation key, kept within the window."""
        measure = next((i for i in self.items if i.measure is not None), None)
        if measure is not None:
            refuse_correlation(measure.text, "a row-limited correlated subquery returning a measure")
        native = self.native(filters=filters, distinct=self.select.distinct)
        for item in self.items:
            native.dimensions.append({"field": text_of(item.tree), "alias": item.key})
        self.correlated = [(self.owner.key(), outer) for _inner, outer in self.keyed]
        keys = [inner for inner, _ in self.keyed]
        if self.select.distinct:
            for (alias, _outer), inner in zip(self.correlated, keys):
                native.dimensions.append({"field": text_of(inner), "alias": alias})
            return await self.per_key_window(native)
        for (alias, _outer), inner in zip(self.correlated, keys):
            native.dimensions.append({"field": text_of(inner), "alias": alias})
        number = self.owner.key()
        window = WindowCall(function=ScalarCall(name="row_number", args=()), partition=tuple(keys),
                            order=tuple(await self.order_trees()))
        native.dimensions.append({"field": text_of(window), "alias": number})
        native.relationships = self.own_relationships()
        stage = self.owner.stage(native)
        rank = DottedRef(parts=(stage, number))
        first = self.query.offset or 0
        kept: List[Any] = [Cmp(op=">", left=rank, right=Literal(value=Decimal(first)))]
        if self.query.limit is not None:
            kept.append(Cmp(op="<=", left=rank, right=Literal(value=Decimal(first + self.query.limit))))
        self.unique = self.query.limit is not None and self.query.limit <= 1
        columns = [Column(name=i.name, value=DottedRef(parts=(stage, i.key))) for i in self.items]
        columns += [Column(name=alias, value=DottedRef(parts=(stage, alias))) for alias, _ in self.correlated]
        return Source(population=stage, columns=columns, filters=kept)

    async def per_key_window(self, native: Native) -> Source:
        """``native``'s rows (its select items, then its correlation keys) as a stage, its ``ORDER BY`` / ``LIMIT`` /
        ``OFFSET`` applied within each correlation key."""
        order = [(await self.window_order_key(native, item.expr), item.descending, item.nulls)
                 for item in self.query.order_by]
        columns = [*((i.name, i.key) for i in self.items), *((alias, alias) for alias, _ in self.correlated)]
        return self.ranked(self.owner.stage(native), columns=columns,
                           partition=[alias for alias, _ in self.correlated], order=order)

    def ranked(self, stage: str, *, columns: List[Tuple[str, str]], partition: List[str],
               order: List[Tuple[str, bool, Optional[str]]]) -> Source:
        """``stage``'s rows numbered within each ``partition`` key by ``order`` and kept within the query's ``LIMIT`` /
        ``OFFSET``, read as ``columns`` (name, key)."""
        ranked = Native(population=stage, distinct=False)
        for _name, key in columns:
            ranked.dimensions.append({"field": text_of(DottedRef(parts=(stage, key))), "alias": key})
        number = self.owner.key()
        window = WindowCall(function=ScalarCall(name="row_number", args=()),
                            partition=tuple(DottedRef(parts=(stage, k)) for k in partition),
                            order=tuple(OrderItem(value=DottedRef(parts=(stage, key)), descending=descending,
                                                  nulls=nulls or ("first" if descending else "last"))
                                        for key, descending, nulls in order))
        ranked.dimensions.append({"field": text_of(window), "alias": number})
        ranked_stage = self.owner.stage(ranked)
        rank = DottedRef(parts=(ranked_stage, number))
        first = self.query.offset or 0
        kept: List[Any] = [Cmp(op=">", left=rank, right=Literal(value=Decimal(first)))]
        if self.query.limit is not None:
            kept.append(Cmp(op="<=", left=rank, right=Literal(value=Decimal(first + self.query.limit))))
        self.unique = self.unique or (self.query.limit is not None and self.query.limit <= 1)
        return Source(population=ranked_stage, columns=[Column(name=n, value=DottedRef(parts=(ranked_stage, k)))
                                                        for n, k in columns], filters=kept)

    async def window_order_key(self, native: Native, expr: SqlExpr) -> str:
        """The key an ``ORDER BY`` item of ``native`` sorts by: a select item's, or a hidden one added."""
        named = self.named_item(expr)
        if named is not None:
            return named.key
        bound, use = await self.bind(expr, _ORDER_BY)
        chosen = next((i for i in self.items if i.kind in ("value", "aggregate") and i.tree == bound), None)
        if chosen is not None:
            return chosen.key
        if self.select.distinct:
            raise SlayerSqlColumnError(name=expr.text, candidates=[i.name for i in self.items],
                                       reason="the ORDER BY of a SELECT DISTINCT names its select items")
        key = self.owner.key()
        if use.aggregate:
            native.metrics.append({"metric": text_of(bound), "alias": key})
        else:
            self.dimension(native, bound, key)
        return key

    async def finish(self, native: Native) -> Lowered:
        """The query at the top; a stage of its fields otherwise."""
        if self.top or self.query.limit is not None or self.query.offset is not None:
            native.order = await self.order()
        native.limit, native.offset = self.query.limit, self.query.offset
        if native.population == self.source.population:
            native.relationships = self.own_relationships()
        if self.top:
            return native.dump(), [OutputColumn(name=i.name, key=i.key, metric=i.kind == "aggregate")
                                   for i in self.items]
        stage = self.owner.stage(native)
        columns = [Column(name=i.name, value=DottedRef(parts=(stage, i.key))) for i in self.items]
        columns += [Column(name=alias, value=DottedRef(parts=(stage, alias))) for alias, _ in self.correlated]
        return None, Source(population=stage, columns=columns)

    async def raw_stage(self, *, filters: List[Any]) -> Source:
        """Rows limited or windowed: a stage of the fields, each measure re-defined over its rows."""
        native = self.native(filters=filters, distinct=False)
        for item in self.items:
            if item.kind != "measure":
                native.dimensions.append({"field": text_of(item.tree), "alias": item.key})
        definitions = {id(i): self.definition_or_refusal(i.measure) for i in self.items if i.measure is not None}
        read = self.projected_reads(native, trees=[d for d in definitions.values() if not isinstance(d, Exception)])
        native.order = await self.order()
        native.limit, native.offset = self.query.limit, self.query.offset
        native.relationships = self.own_relationships()
        stage = self.owner.stage(native)

        def onto(ref: Ref | DottedRef) -> Any:
            key = read.get(ref.parts) if isinstance(ref, DottedRef) else None
            return DottedRef(parts=(stage, key)) if key is not None else ref

        columns = []
        for item in self.items:
            definition = definitions.get(id(item))
            if item.measure is None:
                columns.append(Column(name=item.name, value=DottedRef(parts=(stage, item.key))))
            elif isinstance(definition, Exception):
                columns.append(Column(name=item.name, measure=Measure(name=item.measure.name, refused=definition)))
            else:
                columns.append(Column(name=item.name, measure=Measure(name=item.measure.name,
                                                                      definition=map_refs(definition, onto))))
        return Source(population=stage, columns=columns)

    def definition_or_refusal(self, measure: Measure) -> Any:
        """``measure`` written out over its dataset's fields, or the refusal its use raises."""
        try:
            return self.expanded(measure)
        except MeasureTypeError as refusal:
            return refusal

    def projected_reads(self, native: Native, *, trees: List[Any]) -> Dict[Tuple[str, ...], str]:
        """The stage key of each population column ``trees`` read, projecting the ones no item does."""
        population = self.source.population
        read: Dict[Tuple[str, ...], str] = {
            i.tree.parts: i.key for i in reversed(self.items)
            if isinstance(i.tree, DottedRef) and not i.tree.evaluated and i.tree.parts[0] == population
        }
        nodes = (n for tree in trees for n in walk_parsed(tree))
        for node in nodes:
            if isinstance(node, DottedRef) and len(node.parts) == 2 and node.parts[0] == population and node.parts not in read:
                read[node.parts] = self.owner.key()
                native.dimensions.append({"field": text_of(node), "alias": read[node.parts]})
        return read

    def expanded(self, measure: Measure) -> Any:
        """``measure``'s definition with each dataset metric written out over its dataset's fields."""
        dataset = self.source.dataset
        if measure.refused is not None:
            raise measure.refused

        def expand(ref: Ref | DottedRef) -> Any:
            if not ref.evaluated:
                return ref
            if dataset is None or not isinstance(ref, DottedRef) or ref.parts[0] != dataset.name:
                raise MeasureTypeError(construct=measure.name, clause=_SELECT, reason="its rows cannot be limited here",
                                       hint=_LIMIT_LATER)
            return self.metric_tree(dataset, ref.parts[1], measure=measure.name)

        return map_refs(measure.definition, expand)

    def metric_tree(self, dataset: CatalogDataset, name: str, *, measure: str) -> Any:
        metric = next(m for m in dataset.measures if m.name == name)
        fields = set(dataset.fields)
        if metric.expression is None:
            raise MeasureTypeError(construct=measure, clause=_SELECT,
                                   reason=f"its metric {name!r} has no portable expression to evaluate over limited rows",
                                   hint=_LIMIT_LATER)

        def qualify(ref: Ref | DottedRef) -> Any:
            if isinstance(ref, Ref) and not ref.evaluated and ref.name in fields:
                return DottedRef(parts=(dataset.name, ref.name))
            raise MeasureTypeError(construct=measure, clause=_SELECT,
                                   reason=f"its metric {name!r} reads more than its dataset's fields, so its rows "
                                          "cannot be limited before it is evaluated",
                                   hint=_LIMIT_LATER)

        return map_refs(parse_expr(metric.expression), qualify)

    # ---- guards --------------------------------------------------------------------
    def emit_guards(self) -> None:
        """Each scalar subquery not unique by construction: a check that no row this query keeps reads two of its
        rows."""
        for pending in self.guards:
            filters = [*self.source.filters, *(f for f, i in self.where_filters if i != pending.conjunct)]
            native = self.native(filters=filters)
            native.metrics.append({"metric": text_of(AggCall(source=pending.count, agg="max")), "alias": "n"})
            self.owner.guards.append(Guard(queries=[*self.owner.stages, native.dump()], subquery=pending.subquery))


__all__ = ["Conversion", "Guard", "Lowering", "OutputColumn"]
