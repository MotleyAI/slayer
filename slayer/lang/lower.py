"""A statement lowered to native query objects: relations, the measure type, both conformances, and the stages."""

from __future__ import annotations

from decimal import Decimal
from typing import Any, Dict, FrozenSet, List, Optional, Sequence, Set, Tuple

from pydantic import BaseModel, ConfigDict

from slayer.core.deprecation import deprecated_input
from slayer.core.enums import SqlConformance
from slayer.core.errors import (
    GroupingSetError, MeasureTypeError, OssieL2RefusalError, SlayerSqlColumnError, SlayerSqlRelationError,
    UnsupportedSlayerSqlError,
)
from slayer.core.ossie_conformance import read_expression
from slayer.core.query import merged_key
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
from slayer.lang.refusals import CorrelationRefused, refuse_correlation
from slayer.lang.scope import (
    Column, Measure, OuterScope, Source, find_column, reference_names, resolve, same_name, unknown_column, written_name,
)
from slayer.lang.subqueries import Decorrelate, PendingGuard, SubqueryLowering, SubqueryRows

_SELECT, _WHERE, _GROUP_BY, _HAVING, _ORDER_BY = "SELECT", "WHERE", "GROUP BY", "HAVING", "ORDER BY"
_GROUP_HINT = "List it in GROUP BY"
_AGGREGATES = (AggCall, AggOf, TransformCall)
_ON = "ON"
_JOIN_KEY_HINT = "Join on fields; evaluate the measure with AGG in the select list"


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
        _source_problem(source.left)
        _source_problem(source.right)
        _expression_problem(source.condition)
    if isinstance(source, DerivedTable):
        _structural_problem(source.query)


#: A ``SELECT`` without ``FROM``'s population until its statement names the dataset it is pinned to.
_UNIT = "__slayer_unit"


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
        #: The first dataset the statement reads: a ``SELECT`` without ``FROM`` is pinned to it.
        self.anchor: Optional[str] = None

    def mark(self) -> Tuple[Any, ...]:
        """What lowering a query adds to the statement, to roll back to."""
        return len(self.stages), len(self.guards), len(self.warnings), set(self._warned), self.anchor, self.data_source

    def rollback(self, mark: Tuple[Any, ...]) -> None:
        stages, guards, warnings, warned, self.anchor, self.data_source = mark
        del self.stages[stages:], self.guards[guards:], self.warnings[warnings:]
        self._warned = warned

    def key(self) -> str:
        """A result key no other column of the statement has, a stage's included."""
        self._keys += 1
        return f"_{self._keys}"

    def relationship(self) -> str:
        """A query-local relationship name no other of the statement has."""
        self._relationships += 1
        return f"sql_rel_{self._relationships}"

    def tuple_alias(self) -> str:
        """A join alias no relation of the statement has: a decorrelated subquery's tuples, or a stage joined onto
        its enclosing query."""
        self._relationships += 1
        return f"_sql_{self._relationships}"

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
        try:
            final, outputs = await self.query(query, scope=(), top=True)
        except CorrelationRefused as refused:
            raise refused.error from None
        assert final is not None
        if self.anchor is None and any(e.get("population") == _UNIT for e in [*self.stages, final]):
            await self.unit_anchor()
        guards = [g.model_copy(update={"queries": self.pinned(g.queries)}) for g in self.guards]
        return Conversion(queries=self.pinned([*self.stages, final]), columns=outputs, data_source=self.data_source,
                          guards=guards, warnings=self.warnings)

    def pinned(self, entries: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """``entries`` with each ``SELECT`` without ``FROM`` pinned to the statement's first dataset: dimensionless,
        it is one row whatever that dataset holds."""
        if all(e.get("population") != _UNIT for e in entries):
            return entries
        return [{**e, "population": self.anchor} if e.get("population") == _UNIT else e for e in entries]

    async def unit_anchor(self) -> None:
        """A statement reading no dataset: any dataset of its one datasource anchors it."""
        models = [m for m in await self.models() if m.datasets]
        sources = sorted({m.data_source for m in models})
        if len(sources) != 1:
            reason = "a statement reading no dataset in an empty catalog" if not sources else (
                f"a statement reading no dataset in a catalog of several datasources ({', '.join(sources)})")
            raise UnsupportedSlayerSqlError(construct="FROM", reason=reason)
        dataset = await self.resolver.dataset(model=models[0], name=models[0].datasets[0])
        self.anchor, self.data_source = dataset.name, dataset.data_source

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
                            empty: bool = False, tuples: Optional["Tuples"] = None) -> SubqueryRows:
        """A subquery's result rows, one column per select item then one per correlation key; with ``empty`` its
        rows over no input (its correlations read as false). With ``tuples``, its enclosing query's columns it reads
        are those of the distinct outer tuples joined into its ``FROM``, each a key compared null-safely."""
        if isinstance(query.body, SqlSelect):
            for cte in query.ctes:
                scope = (*scope, _Cte(name=cte.name, query=cte.query, scope=scope))
            query = query.model_copy(update={"ctes": ()})
            if tuples is not None:
                body: SqlSelect = query.body
                operand = _Prebuilt(operand=tuples.operand)
                joined = operand if body.source is None else JoinedTable(kind="cross", left=body.source, right=operand)
                query = query.model_copy(update={"body": body.model_copy(update={"source": joined})})
            lowering = _SelectLowering(self, query, scope=scope, top=False, outer=outer, empty=empty,
                                       keyed=tuples.keys if tuples is not None else ())
            source = (await lowering.run())[1]
            return SubqueryRows(source=source, width=len(lowering.items), keys=lowering.correlated,
                                unique=lowering.unique, aggregated=lowering.aggregates,
                                null_safe=lowering.null_safe if lowering.keyed else 0)
        if tuples is not None:
            refuse_correlation(statement_text(query), "a correlated set operation")
        source = (await self.query(query, scope=scope, top=False))[1]
        return SubqueryRows(source=source, width=len(source.columns))

    async def relation(self, source: Any, *, scope: Tuple[_Cte, ...]) -> Source:
        if isinstance(source, (JoinedTable, _Prebuilt)):
            return await _Joining(self, scope=scope).source(source)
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
        self.claim(dataset, written=written_name(table.parts))
        columns = [Column(name=f, value=DottedRef(parts=(dataset.name, f))) for f in dataset.fields]
        columns += [Column(name=m.name, measure=Measure(name=m.name, definition=DottedRef(
            parts=(dataset.name, m.name), evaluated=True))) for m in dataset.measures]
        model, name = SqlName(name=dataset.model), SqlName(name=dataset.name)
        bound = Source(population=dataset.name, dataset=dataset, columns=columns)
        return bound.named(table.alias, names=[(name,), (model, name)])

    def claim(self, dataset: CatalogDataset, *, written: str) -> None:
        """The statement's datasource is ``dataset``'s; a statement over two is refused."""
        if self.data_source is not None and dataset.data_source != self.data_source:
            raise UnsupportedSlayerSqlError(
                construct=written,
                reason=f"a statement over two datasources, {self.data_source!r} and {dataset.data_source!r}")
        self.data_source = dataset.data_source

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
        dataset = await self.resolver.dataset(model=model, name=name)
        self.anchor = self.anchor or dataset.name
        return dataset

    def is_stage(self, population: Any) -> bool:
        """Whether ``population`` names a stage this statement emits."""
        return isinstance(population, str) and any(s["name"] == population for s in self.stages)

    def stage(self, native: Native) -> str:
        if not native.distinct and not native.dimensions and not native.time_dimensions:
            # Rows of only measures: a constant column keeps each row.
            native.dimensions = [{"field": "1", "alias": self.key()}]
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


class _SelectArgs(BaseModel):
    """What a ``SELECT``'s lowering starts from, to start it again."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    owner: Lowering
    query: SqlQuery
    scope: Tuple[Any, ...]
    top: bool
    outer: Optional[OuterScope] = None
    outermost: bool
    empty: bool
    group_by: Optional[GroupBy] = None
    absent: Sequence[SqlExpr]
    keyed: Sequence[Tuple[Any, OuterRef]]


class _SelectLowering:
    """One ``SELECT`` with its query's ordering and row limits. Inside a subquery, each correlation with ``outer`` (an
    equality with one of its columns) becomes a key of its rows, false over ``empty`` input; ``group_by`` is one
    grouping set of the statement, the keys of the others ``absent``."""

    def __init__(self, owner: Lowering, query: SqlQuery, *, scope: Tuple[Any, ...], top: bool,
                 outer: Optional[OuterScope] = None, outermost: bool = False, empty: bool = False,
                 group_by: Optional[GroupBy] = None, absent: Sequence[SqlExpr] = (),
                 keyed: Sequence[Tuple[Any, OuterRef]] = (), decorrelated: FrozenSet[str] = frozenset(),
                 joined: bool = False) -> None:
        self._args = _SelectArgs(owner=owner, query=query, scope=scope, top=top, outer=outer, outermost=outermost,
                                 empty=empty, group_by=group_by, absent=absent, keyed=keyed)
        #: The subqueries lowered over the distinct tuples of this query's columns they read (``SubqueryLowering``).
        self.decorrelated = decorrelated
        #: Its relation lowered as a joined population, each subquery's stage joined onto it.
        self.joined = joined or bool(decorrelated)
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
        #: Each correlation: the inner key tree and the enclosing query's column it equals; the leading ``null_safe``
        #: ones are the enclosing query's tuples, compared null-safely.
        self.correlations: List[Tuple[Any, OuterRef]] = list(keyed)
        self.null_safe = len(keyed)
        #: The population of ``FROM`` alone, as the distinct tuples of a decorrelated subquery read it.
        self.base: Any = None
        #: Its values outside ``WHERE`` read its enclosing query's tuples.
        self.tuples_read = False
        #: Each correlation key of the rows this query returns: its column, and the enclosing column it equals.
        self.correlated: List[Tuple[str, OuterRef]] = []
        self.unique = False
        self.aggregates = False

    def tuples(self, query: SqlQuery) -> Optional[Tuples]:
        """The distinct tuples of this query's columns ``query`` reads by name, a stage over ``FROM`` alone; ``None``
        when it reads none."""
        names = _names_read(query)
        columns = [c for c in self.source.columns if c.measure is None and c.name.casefold() in names]
        if not columns:
            return None
        keys = [self.owner.key() for _ in columns]
        native = Native(population=self.base, dimensions=[
            {"field": text_of(c.value), "alias": k} for c, k in zip(columns, keys)])
        stage = self.owner.stage(native)
        alias = self.owner.tuple_alias()
        operand = _Operand(name=stage, alias=alias, columns=[
            c.model_copy(update={"value": DottedRef(parts=(alias, k)), "alias": alias, "outer": True})
            for c, k in zip(columns, keys)])
        return Tuples(operand=operand, keys=[(DottedRef(parts=(alias, k)), OuterRef(value=c.value, written=c.name))
                                             for c, k in zip(columns, keys)])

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
        """The correlations that key this query's rows (over empty input, only the tuples its values read)."""
        return [] if self.empty and not self.tuples_read else self.correlations

    async def run(self) -> Lowered:
        """Lowered; a subquery whose correlation is not lowered where met is decorrelated and the query lowered
        again."""
        while True:
            mark = self.owner.mark()
            try:
                return await self.lowered()
            except Decorrelate as decorrelate:
                if decorrelate.host is not self:
                    raise
                self.owner.rollback(mark)
                tuples = {decorrelate.key} if decorrelate.tuples else set()
                a = self._args
                self.__init__(a.owner, a.query, scope=a.scope, top=a.top, outer=a.outer, outermost=a.outermost,
                              empty=a.empty, group_by=a.group_by, absent=a.absent, keyed=a.keyed,
                              decorrelated=self.decorrelated | tuples, joined=True)

    async def lowered(self) -> Lowered:
        if self.select.source is None:
            return await self.unit()
        if self.joined:
            # Read by a decorrelated subquery's stages: a joined population each joins onto.
            self.source = await _Joining(self.owner, scope=self.scope).source(self.select.source)
        else:
            self.source = await self.owner.relation(self.select.source, scope=self.scope)
        self.base = self.source.population
        if self.group is not None and not self.group.all and not self.group.plain:
            return await self.grouping_sets()
        await self.select_list()
        where = await self.where()
        keys, grouped = await self.group_by()
        having = await self.having()
        if self.null_safe:
            alias = self.correlations[0][0].parts[0]
            trees = [*(i.tree for i in self.items if i.tree is not None), *keys, *(having or [])]
            self.tuples_read = any(isinstance(n, DottedRef) and n.parts[0] == alias for t in trees
                                   for n in walk_parsed(t))
        aggregated = (grouped or having is not None or where[1]
                      or any(i.kind == "aggregate" for i in self.items))
        self.settle_pending(aggregated=aggregated)
        filters = [*self.source.filters, *where[0]]
        filters += [Cmp(op="is not", left=inner, right=Literal(value=None)) for inner, _ in self.keyed[self.null_safe:]]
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
        named = {q for c in self.source.columns if not c.outer for q in c.qualifiers} if self.source.joined else set(
            self.source.qualifiers)
        match = next((q for q in named if len(q) == len(qualifier)
                      and all(same_name(w, n.name) for w, n in zip(qualifier, q))), None)
        if qualifier and match is None:
            raise SlayerSqlColumnError(name=f"{written_name(qualifier)}.*", candidates=[
                written_name(q) for q in named], reason="the star names no relation of FROM")
        written = f"{written_name(qualifier)}.*" if qualifier else "*"
        for column in self._starred(match):
            if column.measure is None:
                self.items.append(_Item(name=column.name, text=column.name, tree=column.value, kind="value",
                                        fields=[(column.name, column.value)]))
            elif self.outermost:
                self.owner.reading(written, _SELECT, "a top-level star returns its relation's fields only under the "
                                                     "slayer conformance", "List the columns, evaluating each measure with AGG")
            else:
                self.items.append(_Item(name=column.name, text=column.name, kind="measure", measure=column.measure))

    def _starred(self, qualifier: Optional[Tuple[SqlName, ...]]) -> List[Column]:
        """The columns a star reads: one relation's, or every column no join key consumed (each join's keys lead it)."""
        columns = [c for c in self.source.columns if not c.outer]
        if not self.source.joined:
            return columns
        if qualifier is not None:
            return [c for c in columns if qualifier in c.qualifiers]
        return [c for c in columns if not c.consumed]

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
                                     absent=every, keyed=self._args.keyed, decorrelated=self.decorrelated,
                                     joined=self.joined)
            source = (await branch.run())[1]
            stage, stage_keys = self.owner.materialized(source, operator=_GROUP_BY)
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
        # The enclosing query's tuples are constant within it: keys before any loose field is judged.
        tuples = [inner for inner, _ in self.keyed[:self.null_safe] if not any(inner == k for k in keys)]
        keys = self.grouping_keys([*keys, *tuples], explicit=explicit)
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
        for (alias, _outer), (inner, _) in zip(self.correlated, self.keyed):
            native.dimensions.append({"field": text_of(inner), "alias": alias})
        # Numbered over the filtered rows: a window reads its population before field filters.
        return await self.per_key_window(native)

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

    async def unit(self) -> Lowered:
        """A ``SELECT`` without ``FROM``: its items, each reading no column, one row (lang/statements) — natively a
        dimensionless stage of them."""
        clause = next((c for c, x in ((_WHERE, self.select.where), (_GROUP_BY, self.group),
                                      ("HAVING", self.select.having)) if x is not None), None)
        if clause is not None:
            raise UnsupportedSlayerSqlError(construct=clause, reason=f"{clause} in a statement without FROM")
        self.source = Source(population=_UNIT, columns=[])
        await self.select_list()
        native = Native(population=_UNIT)
        for item in self.items:
            native.metrics.append({"metric": text_of(item.tree), "alias": item.key})
            item.kind = "aggregate"
        return await self.finish(native)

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
        """Rows limited or windowed: a stage of the fields, carrying the population's measures."""
        native = self.native(filters=filters, distinct=False)
        for item in self.items:
            if item.kind != "measure":
                native.dimensions.append({"field": text_of(item.tree), "alias": item.key})
        native.order = await self.order()
        native.limit, native.offset = self.query.limit, self.query.offset
        native.relationships = self.own_relationships()
        stage = self.owner.stage(native)
        population = self.source.population
        # A field the stage projects is read as its column there.
        held = {i.tree.parts[1]: i.key for i in reversed(self.items) if i.measure is None and isinstance(i.tree, DottedRef)
                and len(i.tree.parts) == 2 and i.tree.parts[0] == population and not i.tree.evaluated}
        columns = []
        for item in self.items:
            if item.measure is None:
                columns.append(Column(name=item.name, value=DottedRef(parts=(stage, item.key))))
            else:
                columns.append(Column(name=item.name, measure=carried(item.measure, population=population, onto=stage,
                                                                      held=held)))
        return Source(population=stage, columns=columns)

    # ---- guards --------------------------------------------------------------------
    def emit_guards(self) -> None:
        """Each scalar subquery not unique by construction: a check that no row this query keeps reads two of its
        rows."""
        for pending in self.guards:
            filters = [*self.source.filters, *(f for f, i in self.where_filters if i != pending.conjunct)]
            native = self.native(filters=filters)
            native.metrics.append({"metric": text_of(AggCall(source=pending.count, agg="max")), "alias": "n"})
            self.owner.guards.append(Guard(queries=[*self.owner.stages, native.dump()], subquery=pending.subquery))


def _population_aliases(population: Any) -> List[str]:
    """A joined population's aliases; empty for a dataset or stage."""
    if not isinstance(population, dict):
        return []
    out = [population.get("alias") or population["dataset"]]
    for step in population.get("joins", []):
        out.extend(_population_aliases(step["relation"]) if "relation" in step
                   else [step.get("alias") or step["dataset"]])
    return out


def carried(measure: Measure, *, population: Any, onto: str, held: Optional[Dict[str, str]] = None) -> Measure:
    """``measure`` read through ``onto``, a stage or join alias carrying ``population``'s rows; ``held`` maps a field
    ``onto`` projects to its column there."""
    if measure.refused is not None or measure.definition is None:
        return measure
    aliases = _population_aliases(population)
    held = held or {}

    def through(ref: Ref | DottedRef) -> Any:
        if not isinstance(ref, DottedRef):
            return ref
        if ref.parts[0] == population:
            rest = (held[ref.parts[1]],) if len(ref.parts) == 2 and ref.parts[1] in held else ref.parts[1:]
            return ref.model_copy(update={"parts": (onto, *rest)})
        if ref.parts[0] in aliases:
            return ref.model_copy(update={"parts": (onto, *ref.parts)})
        return ref

    return measure.model_copy(update={"definition": map_refs(measure.definition, through)})


class _Operand(BaseModel):
    """One relation of a join: its native operand (a dataset or a stage) and alias, and its columns."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    name: str
    alias: str
    columns: List[Column]


class _Prebuilt(BaseModel):
    """A ``FROM`` relation already lowered: a decorrelated subquery's distinct outer tuples."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    operand: _Operand


class Tuples(BaseModel):
    """A decorrelated subquery's distinct outer tuples: the operand its ``FROM`` joins, and each key — its column
    there and the enclosing query's value it equals."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    operand: _Operand
    keys: List[Tuple[Any, OuterRef]]


def _names_read(node: Any) -> Set[str]:
    """The last name of every reference in ``node``, its subqueries' included, folded."""
    if isinstance(node, Ref):
        return {node.name.casefold()}
    if isinstance(node, DottedRef):
        return {node.parts[-1].casefold()}
    if isinstance(node, (tuple, list)):
        return {n for item in node for n in _names_read(item)}
    if isinstance(node, BaseModel):
        return {n for f in type(node).model_fields for n in _names_read(getattr(node, f))}
    return set()


class _Joining:
    """``FROM`` relations joined, lowered onto a joined population (``queries/joined-relations``)."""

    def __init__(self, owner: Lowering, *, scope: Tuple[_Cte, ...]) -> None:
        self.owner = owner
        self.scope = scope
        self.columns: List[Column] = []
        self.aliases: List[str] = []

    async def source(self, node: JoinedTable | TableName | DerivedTable | _Prebuilt) -> Source:
        relation = await self.tree(node)
        return Source(population=relation, columns=self.columns, joined=True)

    async def tree(self, node: Any) -> Dict[str, Any]:
        if not isinstance(node, JoinedTable):
            first = await self.operand(node)
            return {"dataset": first.name, "alias": first.alias, "joins": []}
        start = len(self.columns)
        relation = await self.tree(node.left)
        boundary = len(self.columns)
        if isinstance(node.right, JoinedTable):
            step: Dict[str, Any] = {"type": node.kind, "relation": await self.tree(node.right)}
        else:
            right = await self.operand(node.right)
            step = {"type": node.kind, "dataset": right.name, "alias": right.alias}
        on = await self.condition(node, start=start, boundary=boundary)
        if on is not None:
            step["on"] = on
        elif step["type"] != "cross" and (node.natural or node.using):
            step["type"] = "cross" if node.kind == "inner" else node.kind
            if step["type"] != "cross":
                step["on"] = "1 = 1"
        relation["joins"].append(step)
        return relation

    async def condition(self, node: JoinedTable, *, start: int, boundary: int) -> Optional[str]:
        """The join's condition over its own operands' columns (``self.columns[start:]``, the left side's before
        ``boundary``). Each ``USING`` / ``NATURAL`` key consumes its two inputs and leads the join's columns."""
        if node.condition is not None:
            return await self.on(node.condition, columns=self.columns[start:])
        if not node.using and not node.natural:
            return None
        left, right = self.columns[start:boundary], self.columns[boundary:]
        names = list(node.using) if node.using else _shared(left, right)
        clause = "USING" if node.using else "NATURAL JOIN"
        pairs, merged, consumed = [], [], set()
        for name in names:
            lhs, rhs = self.key(name, side=left, clause=clause), self.key(name, side=right, clause=clause)
            pairs.append(f"{text_of(lhs.value)} = {text_of(rhs.value)}")
            merged.append(Column(name=lhs.name, value=_merged(lhs.value, rhs.value, kind=node.kind), merged=True))
            consumed |= {id(lhs), id(rhs)}
        rest = [c.model_copy(update={"consumed": True}) if id(c) in consumed else c for c in self.columns[start:]]
        self.columns[start:] = [*merged, *rest]
        return " AND ".join(pairs) or None

    def key(self, name: SqlName, *, side: List[Column], clause: str) -> Column:
        """``name``'s column on one side of a ``USING`` / ``NATURAL`` join; a measure is no join key."""
        found = [c for c in side if same_name(name, c.name) and not c.consumed]
        if any(c.measure is not None for c in found):
            raise MeasureTypeError(construct=name.name, clause=clause, reason="a measure is no join key",
                                   hint=_JOIN_KEY_HINT)
        if len(found) != 1:
            source = Source(population=None, columns=side, joined=True)
            if not found:
                raise unknown_column(source, name.name, reason=f"{clause} names a column one side lacks")
            raise SlayerSqlColumnError(name=name.name, candidates=[c.name for c in found],
                                       reason=f"{clause} names a column two relations of one side have")
        return found[0]

    async def on(self, expr: SqlExpr, *, columns: List[Column]) -> str:
        """An ``ON`` condition over its join's operands' ``columns``, in native terms; a measure is no join key."""
        source = Source(population=None, columns=columns, joined=True)
        for node in walk_parsed(expr.tree):
            if isinstance(node, (AggCall, AggOf)):
                written = text_of(node.argument if isinstance(node, AggOf) else node)
                raise MeasureTypeError(construct=written, clause=_ON, reason="a join condition reads fields",
                                       hint=_JOIN_KEY_HINT)
            if isinstance(node, (Ref, DottedRef)):
                column = resolve(source, node).column
                if column is not None and column.measure is not None:
                    raise MeasureTypeError(construct=written_name(reference_names(node)), clause=_ON,
                                           reason="a measure is no join key", hint=_JOIN_KEY_HINT)
        use = Use()
        tree = await Binder(source, clause=_ON, reading=self.owner.reading).bind(expr.tree, use)
        self.owner.layer1(expr, _ON)
        return text_of(tree)

    async def operand(self, node: Any) -> _Operand:
        if isinstance(node, _Prebuilt):
            self.alias(node.operand.alias)
            self.columns.extend(node.operand.columns)
            return node.operand
        if isinstance(node, DerivedTable):
            if node.alias is None:
                raise SlayerSqlRelationError(name="(SELECT …)", candidates=[], reason="a subquery in a join needs an "
                                                                                       "alias")
            inner = (await self.owner.query(node.query, scope=self.scope, top=False))[1]
            return self.staged(inner, alias=node.alias, names=[])
        table: TableName = node
        if len(table.parts) == 1:
            cte = next((c for c in reversed(self.scope) if same_name(table.parts[0], c.name.name)), None)
            if cte is not None:
                inner = (await self.owner.query(cte.query, scope=cte.scope, top=False))[1]
                return self.staged(inner, alias=table.alias or cte.name, names=[] if table.alias is None else
                                   [(cte.name,)])
        dataset = await self.owner.dataset(table.parts)
        self.owner.claim(dataset, written=written_name(table.parts))
        names = [(SqlName(name=dataset.name),), (SqlName(name=dataset.model), SqlName(name=dataset.name))]
        alias = self.alias(table.alias.name if table.alias is not None else dataset.name)
        qualifiers = [(table.alias,)] if table.alias is not None else names
        hidden = tuple(names) if table.alias is not None else ()
        columns = [Column(name=f, value=DottedRef(parts=(alias, f)), qualifiers=tuple(qualifiers), hidden=hidden,
                          alias=alias) for f in dataset.fields]
        columns += [Column(name=m.name, measure=Measure(name=m.name, definition=DottedRef(
            parts=(alias, m.name), evaluated=True)), qualifiers=tuple(qualifiers), hidden=hidden, alias=alias)
            for m in dataset.measures]
        self.columns.extend(columns)
        return _Operand(name=dataset.name, alias=alias, columns=columns)

    def alias(self, name: str) -> str:
        if any(a.casefold() == name.casefold() for a in self.aliases):
            raise SlayerSqlRelationError(name=name, candidates=list(self.aliases),
                                         reason="two relations of one FROM have this name; alias one of them")
        self.aliases.append(name)
        return name

    def staged(self, inner: Source, *, alias: SqlName, names: List[Tuple[SqlName, ...]]) -> _Operand:
        """A subquery or CTE as a stage, its fields that stage's columns and its measures carried by it."""
        native_alias = self.alias(alias.name)
        stage = inner.population if self.owner.is_stage(inner.population) and not inner.filters and all(
            c.measure is not None or (isinstance(c.value, DottedRef) and c.value.parts[:-1] == (inner.population,))
            for c in inner.columns) else None
        keys: Dict[int, str] = {}
        if stage is None:
            native = Native(population=inner.population, filters=[text_of(f) for f in inner.filters], distinct=False)
            for c in inner.columns:
                if c.measure is None:
                    keys[id(c)] = self.owner.key()
                    native.dimensions.append({"field": text_of(c.value), "alias": keys[id(c)]})
            stage = self.owner.stage(native)
        else:
            keys = {id(c): c.value.parts[-1] for c in inner.columns if c.measure is None}
        qualifiers = ((alias,),)
        columns = [
            Column(name=c.name, value=DottedRef(parts=(native_alias, keys[id(c)])), qualifiers=qualifiers,
                   hidden=tuple(names), alias=native_alias) if c.measure is None
            else Column(name=c.name, measure=carried(carried(c.measure, population=inner.population, onto=stage),
                                                     population=stage, onto=native_alias),
                        qualifiers=qualifiers, hidden=tuple(names), alias=native_alias)
            for c in inner.columns
        ]
        self.columns.extend(columns)
        return _Operand(name=stage, alias=native_alias, columns=columns)


def _shared(left: List[Column], right: List[Column]) -> List[SqlName]:
    """The column names both sides of a ``NATURAL`` join have unconsumed, in the left side's order."""
    out: List[SqlName] = []
    for c in (c for c in left if not c.consumed):
        if any(same_name(SqlName(name=c.name), r.name) for r in right if not r.consumed) and not any(
                same_name(SqlName(name=c.name), o.name) for o in out):
            out.append(SqlName(name=c.name))
    return out


def _merged(left: Any, right: Any, *, kind: str) -> Any:
    """A ``USING`` / ``NATURAL`` key's one column: the value SQL gives it under ``kind``."""
    text = merged_key(text_of(left), text_of(right), kind=kind)
    return next((side for side in (left, right) if text_of(side) == text), None) or parse_expr(text)


__all__ = ["Conversion", "Guard", "Lowering", "OutputColumn"]
