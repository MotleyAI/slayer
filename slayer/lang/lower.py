"""A statement lowered to native query objects: relations, the measure type, both conformances, and the stages."""

from __future__ import annotations

from decimal import Decimal
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

from pydantic import BaseModel, ConfigDict

from slayer.core.deprecation import deprecated_input
from slayer.core.enums import SqlConformance
from slayer.core.errors import (
    GroupingSetError, MeasureTypeError, OssieL2RefusalError, SlayerSqlColumnError, SlayerSqlOptionError,
    SlayerSqlRelationError, UnsupportedSlayerSqlError,
)
from slayer.core.ossie_conformance import read_expression
from slayer.core.spine_names import TIME_SPINE_DATASET, TIME_SPINE_FIELD
from slayer.core.syntax import (
    AggCall, AggOf, BoolOp, Cast, Cmp, DateTrunc, DerivedTable, DottedRef, GroupBy, GroupingElement, JoinedTable,
    Literal, OrderItem, Ref, ScalarCall, SelectItem, SetOperation, SqlExpr, SqlName, SqlOptions, SqlOrderItem, SqlQuery,
    SqlSelect, TableName, TransformCall, WindowCall, map_refs, parse_expr, statement_text, walk_parsed,
    written_conjuncts, written_date_trunc,
)
from slayer.lang.bind import Binder, GroupingCall, OuterRef, Use, partitioned, text_of
from slayer.lang.catalog import CatalogDataset, CatalogModel, CatalogResolver
from slayer.lang.grouping import grouping_sets
from slayer.lang.names import result_names
from slayer.lang.native import Native
from slayer.lang.options import ITEM_KEYS, read_extensions, read_options, read_settings
from slayer.lang.refusals import refuse_correlation
from slayer.lang.scope import Column, Measure, OuterScope, Source, find_column, resolve, same_name, written_name
from slayer.lang.subqueries import PendingGuard, SubqueryLowering, SubqueryRows

_SELECT, _WHERE, _GROUP_BY, _HAVING, _ORDER_BY = "SELECT", "WHERE", "GROUP BY", "HAVING", "ORDER BY"
_GROUP_HINT = "List it in GROUP BY"
_AGGREGATES = (AggCall, AggOf, TransformCall)
_LIMIT_LATER = "Limit the rows after evaluating the measure"
_SLAYER_ONLY = "is read only under the slayer conformance"
_ENTRY_LISTS = ("dimensions", "time_dimensions", "metrics")
_WITH_OPTIONS = "WITH (…)"


class OutputColumn(BaseModel):
    """A result column: its name, its position among the native response's columns, and whether it is an aggregate."""

    name: str
    position: int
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
    bare ``pending`` measure whose reading waits on whether its statement aggregates; ``entry`` and ``index`` place
    its native entry, ``key`` names it inside a subquery."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    name: str
    text: str
    alias: Optional[str] = None
    output: Optional[str] = None  # the output name written: the alias, else a column reference's name
    tree: Any = None
    kind: str
    measure: Optional[Measure] = None
    fields: List[Tuple[str, Any]] = []
    window: bool = False
    partitioned: bool = False
    options: Optional[SqlOptions] = None
    written: bool = False  # under native_names: its entry holds ``text``, as written
    key: str = ""
    entry: str = ""
    index: int = -1


class _Cte(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    name: SqlName
    source: Source


#: A lowered query: at the top, its final native entry and result columns; else ``None`` and the relation it returns.
Lowered = Tuple[Optional[Dict[str, Any]], Any]


def _position(native: Native, item: _Item) -> int:
    """``item``'s column among ``native``'s: dimensions, then time dimensions, then metrics, an unaliased entry
    repeating an earlier one of its list adding none."""
    seen: Set[Tuple[Any, ...]] = set()
    position = 0
    for listed in _ENTRY_LISTS:
        for index, entry in enumerate(getattr(native, listed)):
            if (listed, index) == (item.entry, item.index):
                return position
            key = (listed, entry.get("alias"), entry.get("field"), entry.get("granularity"), entry.get("metric"))
            if "alias" in entry or key not in seen:
                seen.add(key)
                position += 1
    raise AssertionError(f"{item.name} has no entry in its native query")


def _conjuncts(tree: Any) -> List[Any]:
    if isinstance(tree, BoolOp) and tree.op == "and":
        return [c for operand in tree.operands for c in _conjuncts(operand)]
    return [tree]


def _entries(expr: SqlExpr) -> List[Any]:
    """The filter entries of a ``WHERE`` or ``HAVING``: the operands of its outermost ``AND`` chain, unless one pair of
    parentheses wraps it whole."""
    tree = expr.tree
    if isinstance(tree, BoolOp) and tree.op == "and" and not expr.grouped:
        return list(tree.operands)
    return [tree]


def _parts(conjunct: Any, tree: Any) -> List[Any]:
    """The filter entries bound ``conjunct`` lowers to: one for a written conjunction, else each conjunct of ``tree``."""
    if isinstance(conjunct, BoolOp) and conjunct.op == "and":
        return [tree]
    return _conjuncts(tree)


def _nulls(item: SqlOrderItem) -> str:
    """A window's NULL placement for ``item``: as written, else (or for ``NULLS DEFAULT``) Layer 1's, NULL largest."""
    if item.nulls in ("first", "last"):
        return item.nulls
    return "first" if item.descending else "last"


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


def _structural_problem(query: SqlQuery, *, strict: bool) -> None:
    """Refuse a form a later change lowers, anywhere in ``query``, before anything is resolved."""
    for cte in query.ctes:
        _structural_problem(cte.query, strict=strict)
    if not isinstance(query.body, SqlSelect) and (query.settings is not None or query.extensions):
        raise UnsupportedSlayerSqlError(construct="WITH", reason="settings or EXTEND on a set operation")
    _body_problem(query.body, strict=strict)
    for item in query.order_by:
        _expression_problem(item.expr, strict=strict)


def _body_problem(body: Any, *, strict: bool) -> None:
    if isinstance(body, SetOperation):
        _body_problem(body.left, strict=strict)
        _body_problem(body.right, strict=strict)
        return
    if isinstance(body, SqlQuery):
        _structural_problem(body, strict=strict)
        return
    select: SqlSelect = body
    if select.source is None and strict:
        raise UnsupportedSlayerSqlError(construct="FROM", reason="a statement without FROM under ossie-l2")
    if select.source is not None:
        _source_problem(select.source, strict=strict)
    exprs = [i.expr for i in select.items if i.expr is not None] + [select.where, select.having]
    exprs += _grouping_exprs(select.group_by.elements if select.group_by is not None else ())
    for expr in exprs:
        _expression_problem(expr, strict=strict)


def _grouping_exprs(elements: Sequence[GroupingElement]) -> List[SqlExpr]:
    return [x for e in elements for x in ([e.expr] if e.expr is not None else _grouping_exprs(e.members))]


def _expression_problem(expr: Optional[SqlExpr], *, strict: bool) -> None:
    for query in expr.subqueries if expr is not None else ():
        _structural_problem(query, strict=strict)


def _source_problem(source: Any, *, strict: bool) -> None:
    if isinstance(source, JoinedTable):
        raise UnsupportedSlayerSqlError(construct="JOIN", reason="a join of relations")
    if isinstance(source, DerivedTable):
        _structural_problem(source.query, strict=strict)


def _stage_source(stage: str, *, names: Sequence[str], keys: Sequence[str]) -> Source:
    return Source(population=stage, columns=[Column(name=n, value=DottedRef(parts=(stage, k)))
                                             for n, k in zip(names, keys)])


def looks_aggregate(node: Any, *, model_metrics: Sequence[str]) -> bool:
    """Whether ``node`` aggregates as a native metric does, read from its syntax alone."""
    if isinstance(node, (AggOf, TransformCall)):
        return True
    if isinstance(node, (Ref, DottedRef)):
        return node.evaluated or (isinstance(node, Ref) and node.name in model_metrics)
    if isinstance(node, WindowCall) or (isinstance(node, AggCall) and partitioned(node)):
        return False
    if isinstance(node, AggCall):
        return True
    if isinstance(node, (tuple, list)):
        children = list(node)
    elif isinstance(node, BaseModel):
        children = [getattr(node, f) for f in type(node).model_fields]
    else:
        children = []
    return any(looks_aggregate(c, model_metrics=model_metrics) for c in children)


def _aggregates(expression: Optional[str]) -> bool:
    """Whether a metric defined as ``expression`` aggregates, as a native query reads a reference to it; one with no
    portable text, or none that reads, is taken to."""
    if expression is None:
        return True
    try:
        return looks_aggregate(parse_expr(expression), model_metrics=())
    except ValueError:
        return True


def _alias_from(name: str, *, taken: Set[str]) -> str:
    """A fresh alias read from result name ``name``."""
    base = "_".join("".join(c if c.isalnum() else " " for c in name).split()) or "column"
    n = 1
    while f"{base}_{n}".casefold() in taken:
        n += 1
    return f"{base}_{n}"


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
        self._ctes: Dict[int, Source] = {}
        self._datasets: Dict[Tuple[str, str], CatalogDataset] = {}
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

    def extension_reading(self, construct: str, clause: str) -> None:
        self.reading(construct, clause, f"a SLayer SQL extension {_SLAYER_ONLY}", None)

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
        _structural_problem(query, strict=self.strict)
        final, outputs = await self.query(query, scope=(), top=True)
        assert final is not None
        return Conversion(queries=[*self.stages, final], columns=outputs, data_source=self.data_source,
                          guards=self.guards, warnings=self.warnings)

    async def query(self, query: SqlQuery, *, scope: Tuple[_Cte, ...], top: bool, outer: Optional[OuterScope] = None,
                    outermost: bool = False, stage: Optional[str] = None) -> Lowered:
        """``query`` lowered; ``outermost`` reads its select list as the outermost statement's (an input of its set
        operation); a ``SELECT`` that is no composed subquery is a stage named ``stage``."""
        scope = await self.ctes(query, scope=scope)
        if isinstance(query.body, SqlSelect):
            return await _SelectLowering(self, query, scope=scope, top=top, outer=outer, outermost=outermost,
                                         stage=stage).run()
        return await self.compound(query, scope=scope, top=top)

    async def ctes(self, query: SqlQuery, *, scope: Tuple[_Cte, ...]) -> Tuple[_Cte, ...]:
        """``scope`` plus ``query``'s CTEs, each lowered once, in ``WITH`` order."""
        for cte in query.ctes:
            source = self._ctes.get(id(cte))
            if source is None:
                source = (await self.query(cte.query, scope=scope, top=False, stage=cte.name.name))[1]
                self._ctes[id(cte)] = source
            scope = (*scope, _Cte(name=cte.name, source=source))
        return scope

    async def subquery_rows(self, query: SqlQuery, *, scope: Tuple[Any, ...], outer: OuterScope,
                            empty: bool = False) -> SubqueryRows:
        """A subquery's result rows, one column per select item then one per correlation key; with ``empty`` its
        rows over no input (its correlations read as false)."""
        if isinstance(query.body, SqlSelect):
            scope = await self.ctes(query, scope=scope)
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
                return cte.source.named(table.alias, names=[(cte.name,)])
            if await self.names_spine(table.parts[0]):
                return (await self.spine_source()).named(table.alias, names=[(table.parts[0],)])
        dataset = await self.dataset(table.parts)
        if self.data_source is not None and dataset.data_source != self.data_source:
            raise UnsupportedSlayerSqlError(
                construct=written_name(table.parts),
                reason=f"a statement over two datasources, {self.data_source!r} and {dataset.data_source!r}")
        self.data_source = dataset.data_source
        model, name = SqlName(name=dataset.model), SqlName(name=dataset.name)
        return (await self.dataset_source(dataset)).named(table.alias, names=[(name,), (model, name)])

    async def dataset_source(self, dataset: CatalogDataset) -> Source:
        """``dataset`` as a relation: its fields and measures, and the names a native query reaches from it."""
        columns = [Column(name=f, value=DottedRef(parts=(dataset.name, f))) for f in dataset.fields]
        columns += [Column(name=m.name, measure=Measure(name=m.name, definition=DottedRef(
            parts=(dataset.name, m.name), evaluated=True))) for m in dataset.measures]
        siblings = next((m.datasets for m in await self.models()
                         if m.name == dataset.model and m.data_source == dataset.data_source), [])
        return Source(population=dataset.name, dataset=dataset, columns=columns,
                      reachable=[*dataset.paths, *siblings, TIME_SPINE_DATASET])

    async def names_spine(self, written: SqlName) -> bool:
        """Whether bare ``written`` names the built-in time spine: by its own spelling, or another spelling of it no
        dataset shares; one a dataset shares but does not spell exactly is ambiguous."""
        if not same_name(written, TIME_SPINE_DATASET):
            return False
        datasets = [d for m in await self.models() for d in m.datasets if same_name(written, d)]
        if written.name == TIME_SPINE_DATASET or not datasets:
            return True
        if written.name not in datasets:
            raise SlayerSqlRelationError(name=written.name, candidates=[TIME_SPINE_DATASET, *datasets], ambiguous=True)
        return False

    async def spine_source(self) -> Source:
        """The built-in time spine as a relation: its one field, and every dataset reached from it."""
        spine = CatalogDataset(model="", name=TIME_SPINE_DATASET, data_source="", fields=[TIME_SPINE_FIELD])
        column = Column(name=TIME_SPINE_FIELD, value=DottedRef(parts=(TIME_SPINE_DATASET, TIME_SPINE_FIELD)))
        return Source(population=TIME_SPINE_DATASET, dataset=spine, columns=[column],
                      reachable=[d for m in await self.models() for d in m.datasets])

    async def models(self) -> List[CatalogModel]:
        if self._models is None:
            models = await self.resolver.models()
            if self.prefer is not None:
                models = [m for m in models if m.data_source == self.prefer]
            self._models = models
        return self._models

    async def names_metric(self, parts: Tuple[str, ...]) -> bool:
        """Whether dotted ``parts`` end in an aggregating metric of the one dataset named just before it."""
        if len(parts) < 2:
            return False
        found = [(m, d) for m in await self.models() for d in m.datasets if d.casefold() == parts[-2].casefold()]
        found = [(m, d) for m, d in found if d == parts[-2]] or found  # the exact spelling wins
        if len(found) != 1:
            return False
        model, name = found[0]
        dataset = self._datasets.get((model.name, name))
        if dataset is None:
            dataset = self._datasets[(model.name, name)] = await self.resolver.dataset(model=model, name=name)
        return any(m.name.casefold() == parts[-1].casefold() and _aggregates(m.expression) for m in dataset.measures)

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
            if len({m.data_source for m, _ in found}) > 1:  # several datasources: the native rule chooses
                chosen = await self.resolver.bare_data_source(found[0][1])
                found = [(m, d) for m, d in found if m.data_source == chosen] or found
        else:
            found, candidates = [], []
        exact = [(m, d) for m, d in found if d == parts[-1].name]
        if len(found) > 1 and len({d for _, d in found}) > 1 and len(exact) == 1:
            found = exact  # the exact spelling wins over another spelling of it
        if len(found) > 1:
            raise SlayerSqlRelationError(name=written, candidates=candidates, ambiguous=True)
        if not found:
            raise SlayerSqlRelationError(name=written, candidates=candidates)
        model, name = found[0]
        return await self.resolver.dataset(model=model, name=name)

    def fresh_stage(self, name: Optional[str]) -> str:
        """A stage name no other stage has: ``name``, else ``sql_stage_<n>``, suffixed on a collision."""
        taken = {s["name"] for s in self.stages}
        chosen, n = name, len(self.stages) + 1
        while chosen is None or chosen in taken:
            chosen = f"{name}_{n}" if name is not None else f"sql_stage_{n}"
            n += 1
        return chosen

    def stage(self, native: Native, *, name: Optional[str] = None) -> str:
        """Emit ``native`` as a stage, named ``name`` or ``sql_stage_<n>``."""
        chosen = self.fresh_stage(name)
        self.stages.append(native.dump(chosen))
        return chosen

    def entry_stage(self, entry: Dict[str, Any]) -> str:
        """``entry``, a native query object, as a stage."""
        name = self.fresh_stage(None)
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
        if any(o.nulls == "default" for o in query.order_by):
            self.extension_reading("NULLS DEFAULT", _ORDER_BY)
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
            return entry, [OutputColumn(name=n, position=i) for i, n in enumerate(names)]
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
        entry: Dict[str, Any] = {"field": chosen, "direction": "desc" if item.descending else "asc"}
        if item.nulls != "default":
            entry["nulls"] = _nulls(item)
        return entry


def _operator(body: SetOperation) -> str:
    return f"{body.op}{' ALL' if body.all else ''}"


class _SelectLowering:
    """One ``SELECT`` with its query's ordering, row limits, settings and extensions; a stage named ``stage`` unless
    it is composed into its reader. Inside a subquery, each correlation with ``outer`` (an equality with one of its
    columns) becomes a key of its rows, false over ``empty`` input, and every column is named by its ``key``;
    ``group_by`` is one grouping set of the statement, the keys of the others ``absent``."""

    def __init__(self, owner: Lowering, query: SqlQuery, *, scope: Tuple[Any, ...], top: bool,
                 outer: Optional[OuterScope] = None, outermost: bool = False, empty: bool = False,
                 group_by: Optional[GroupBy] = None, absent: Sequence[SqlExpr] = (),
                 stage: Optional[str] = None) -> None:
        self.owner = owner
        self.query = query
        self.select: SqlSelect = query.body
        self.scope = scope
        self.top = top
        self.outermost = top or outermost
        self.outer = outer
        self.empty = empty
        self.stage_name = stage
        self.group = group_by if group_by is not None else self.select.group_by
        self.absent = list(absent)
        self.items: List[_Item] = []
        self.source: Source = Source(population=None, columns=[])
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
        self.aliases: Dict[str, bool] = {}
        self.settings: Dict[str, Any] = {}
        self.extensions: List[Dict[str, Any]] = []
        self.native_names = False
        self.named_keys: Set[int] = set()

    @property
    def keyed_entries(self) -> bool:
        """Whether every native entry is named by its ``key``: inside a subquery of an expression or a grouping set."""
        return self.outer is not None or bool(self.absent)

    @property
    def outer_scope(self) -> OuterScope:
        """This query's relation, as the enclosing scope of a subquery it holds."""
        return OuterScope(source=self.source, parent=self.outer)

    def binder(self, clause: str, *, conjunct: Any = None) -> Binder:
        return Binder(self.source, clause=clause, reading=self.owner.reading, outer=self.outer,
                      subqueries=self.subqueries.lower, conjunct=conjunct, aliases=self.aliases,
                      metrics=self.names_metric)

    async def names_metric(self, parts: Tuple[str, ...]) -> bool:
        """Whether dotted ``parts`` end in an aggregating metric of the dataset named before it: one this query's
        ``EXTEND`` adds, else a stored one."""
        added = [m for e in self.extensions if len(parts) > 1 and e["dataset"].casefold() == parts[-2].casefold()
                 for m in e.get("metrics") or [] if m["name"].casefold() == parts[-1].casefold()]
        if added:
            expression = added[0].get("expression")
            return _aggregates(expression.get("sql") if isinstance(expression, dict) else expression)
        return await self.owner.names_metric(parts)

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
        if self.select.source is not None:
            self.source = await self.owner.relation(self.select.source, scope=self.scope)
        self.native_names = await self.read_extras()
        if not self.plain_group():
            return await self.grouping_sets()
        if self.native_names:
            return await self.finish(self.native_query())
        await self.select_list()
        self.aliases = {i.alias: i.kind == "aggregate" for i in self.items if i.alias is not None}
        where = await self.where()
        keys, grouped = await self.group_by()
        having = await self.having()
        self.settle_literals()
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

    def plain_group(self) -> bool:
        """Whether ``GROUP BY`` is one grouping set, made a plain list of its keys; else it holds several."""
        if self.group is None or self.group.all or self.group.plain:
            return True
        sets = grouping_sets(self.group.elements)
        if len(sets) > 1:
            return False
        self.group = GroupBy(elements=tuple(GroupingElement(kind="key", expr=k) for k in sets[0]),
                             start=self.group.start)
        return True

    def settle_literals(self) -> None:
        """A root-less statement of literals only is the native literal-only query: each item a metric."""
        if self.source.population is None and all(i.kind == "value" and not _reads_column(i.tree) for i in self.items):
            for item in self.items:
                item.kind = "aggregate"

    async def read_extras(self) -> bool:
        """Read the query's settings and ``EXTEND`` entries, extending its relation; whether it reads names natively."""
        query = self.query
        if query.settings is not None:
            self.owner.extension_reading(_WITH_OPTIONS, "WITH")
        self.settings, native_names = read_settings(query.settings, top=self.top)
        if query.extensions:
            self.owner.extension_reading(f"EXTEND {query.extensions[0].dataset.name}", "WITH")
        if any(o.nulls == "default" for o in query.order_by):
            self.owner.extension_reading("NULLS DEFAULT", _ORDER_BY)
        self.extensions = read_extensions(query.extensions)
        dataset = self.source.dataset
        for extension in self.extensions:
            if dataset is not None and self.source.population == dataset.name and \
                    extension["dataset"].casefold() == dataset.name.casefold():
                dataset = await self.owner.resolver.extended(dataset=dataset, extension=extension)
                extended = await self.owner.dataset_source(dataset)
                self.source = extended.model_copy(update={"qualifiers": self.source.qualifiers,
                                                          "hidden": self.source.hidden,
                                                          "filters": self.source.filters,
                                                          "relationships": self.source.relationships})
        return native_names

    # ---- the select list ---------------------------------------------------------
    async def select_list(self) -> None:
        for item in self.select.items:
            if item.star is not None:
                self.star(item)
            else:
                if item.options is not None:
                    self.owner.extension_reading(_WITH_OPTIONS, _SELECT)
                self.items.append(await self.item(item))
        self.name_items()

    def name_items(self) -> None:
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
                self.items.append(_Item(name=column.name, text=column.name, output=column.name, tree=column.value,
                                        kind="value", fields=[(column.name, column.value)]))
            elif self.outermost:
                self.owner.reading(written, _SELECT, "a top-level star returns its relation's fields only under the "
                                                     "slayer conformance", "List the columns, evaluating each measure with AGG")
            else:
                self.items.append(_Item(name=column.name, text=column.name, kind="measure", measure=column.measure))

    async def item(self, item: SelectItem) -> _Item:
        expr = item.expr
        assert expr is not None
        alias = item.alias.name if item.alias is not None else None
        name = alias if alias is not None else self.default_name(expr)
        if item.metric or item.to_measure:
            return await self.metric(item, expr, name=name, alias=alias)
        tree = expr.tree
        if isinstance(tree, (Ref, DottedRef)) and not tree.evaluated and not self.outermost \
                and self.source.population is not None:
            found = resolve(self.source, tree).column
            if found is not None and found.measure is not None:
                self.owner.layer1(expr, _SELECT)
                return _Item(name=name, text=expr.text, alias=alias, kind="pending", measure=found.measure,
                             options=item.options)
        bound, use = await self.bind(expr, _SELECT)
        kind = "aggregate" if use.aggregate else "value"
        output = alias
        if output is None and isinstance(tree, (Ref, DottedRef)):
            output = name
        return _Item(name=name, text=expr.text, alias=alias, output=output, tree=bound, kind=kind, fields=use.fields,
                     window=use.window, partitioned=use.partitioned, options=item.options)

    @staticmethod
    def default_name(expr: SqlExpr) -> str:
        tree = expr.tree
        if isinstance(tree, Ref):
            return tree.name
        if isinstance(tree, DottedRef):
            return tree.parts[-1]
        return expr.text

    async def metric(self, item: SelectItem, expr: SqlExpr, *, name: str, alias: Optional[str]) -> _Item:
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
            return _Item(name=name, text=written, alias=alias, output=alias, tree=bound, kind="aggregate")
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
    def conjuncts(self, expr: SqlExpr) -> List[Any]:
        """``expr``'s conditions: every conjunct inside a subquery (each may be a correlation), else its filter
        entries."""
        return _conjuncts(expr.tree) if self.outer is not None else _entries(expr)

    async def where(self) -> Tuple[List[Any], bool]:
        expr = self.select.where
        if expr is None:
            return [], False
        self.owner.layer1(expr, _WHERE)
        trees: List[Any] = []
        aggregate = False
        for i, conjunct in enumerate(self.conjuncts(expr)):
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
            for part in _parts(conjunct, tree):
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
            values = [i for i in self.items if i.kind == "value"]
            self.named_keys.update(id(i) for i in values)
            return [i.tree for i in values], True
        return [await self.key(expr) for expr in group.items], True

    async def key(self, expr: SqlExpr) -> Any:
        tree = expr.tree
        number = _ordinal(tree)
        if number is not None:
            chosen = self.ordinal(number, clause=_GROUP_BY)
            if chosen.kind != "value":
                raise MeasureTypeError(construct=expr.text, clause=_GROUP_BY, reason="it names an aggregate or measure",
                                       hint="Group by fields")
            self.named_keys.add(id(chosen))
            return chosen.tree
        if isinstance(tree, Ref) and not tree.evaluated:
            name = SqlName(name=tree.name, quoted=tree.quoted)
            if find_column(self.source, name, written=tree.name) is None:
                alias = next((i for i in self.items if same_name(name, i.name)), None)
                if alias is not None and alias.kind == "value":
                    self.named_keys.add(id(alias))
                    return alias.tree
        bound, use = await self.bind(expr, _GROUP_BY)
        if use.aggregate:
            raise MeasureTypeError(construct=expr.text, clause=_GROUP_BY, reason="an aggregate is no grouping key",
                                   hint="Group by fields; aggregate in the select list")
        self.named_keys.update(id(i) for i in self.items if i.tree == bound)
        return bound

    def ordinal(self, number: int, *, clause: str) -> _Item:
        if not 1 <= number <= len(self.items):
            raise SlayerSqlColumnError(name=str(number), candidates=[i.name for i in self.items],
                                       reason=f"{clause} {number} names no select item")
        return self.items[number - 1]

    async def having(self) -> Optional[List[Any]]:
        expr = self.select.having
        if expr is None:
            return None
        self.owner.layer1(expr, _HAVING)
        trees: List[Any] = []
        for conjunct in self.conjuncts(expr):
            tree, use = await self.bind_tree(conjunct, expr, _HAVING, conjunct=conjunct)
            if use.outer:
                refuse_correlation(expr.text, f"a correlation in {_HAVING}")
            trees.extend(_parts(conjunct, tree))
        return trees

    # ---- grouping sets -------------------------------------------------------------
    async def grouping_sets(self) -> Lowered:
        """``GROUP BY`` with grouping sets: the ``UNION ALL`` of the statement grouped by each set (SQL standard)."""
        assert self.group is not None
        if self.query.settings is not None or self.query.extensions:
            raise UnsupportedSlayerSqlError(construct="WITH", reason="settings or EXTEND on a grouping-set query")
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
                                     order=[(r["field"], r["direction"] == "desc", r.get("nulls")) for r in ranks])
        query = self.query.model_copy(update={"order_by": order})
        out, columns = self.owner.combined(entry, names=names, keys=keys, query=query, top=self.top)
        visible = len(self.items)
        if out is not None:
            return out, [c for c in columns if not visible <= c.position < width]
        assert columns is not None
        dropped = set(keys[visible:width])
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
        return [self.order_item(o, field=await self.order_key(o.expr)) for o in self.query.order_by]

    @staticmethod
    def order_item(item: SqlOrderItem, *, field: str) -> Dict[str, Any]:
        entry: Dict[str, Any] = {"field": field, "direction": "desc" if item.descending else "asc"}
        if item.nulls != "default":
            entry["nulls"] = _nulls(item)
        return entry

    def item_field(self, item: _Item) -> str:
        """How an order entry names ``item``: its key inside a subquery; else its alias, else (or when a native query
        reads the alias as a field) its native text."""
        if self.keyed_entries:
            return item.key
        dataset = self.source.dataset
        misread = dataset is not None and item.alias is not None and any(
            f.casefold() == item.alias.casefold() for f in dataset.fields)
        return item.alias if item.alias is not None and not misread else text_of(item.tree)

    async def order_key(self, expr: SqlExpr) -> str:
        tree = expr.tree
        number = _ordinal(tree)
        if number is not None:
            return self.item_field(self.ordinal(number, clause=_ORDER_BY))
        if isinstance(tree, Ref) and not tree.evaluated:
            name = SqlName(name=tree.name, quoted=tree.quoted)
            items = [i for i in self.items if i.kind != "measure"]
            named = [i for i in items if i.output is not None and same_name(name, i.output)]
            if any(i.tree != named[0].tree for i in named[1:]):
                raise SlayerSqlColumnError(name=tree.name, candidates=[i.name for i in named],
                                           reason=f"ORDER BY {tree.name} names more than one select item")
            chosen = named[0] if named else next((i for i in items if same_name(name, i.name)), None)
            if chosen is not None:
                return self.item_field(chosen)
        bound, _use = await self.bind(expr, _ORDER_BY)
        chosen = next((i for i in self.items if i.kind in ("value", "aggregate") and i.tree == bound), None)
        return self.item_field(chosen) if chosen is not None else text_of(bound)

    def named_item(self, expr: SqlExpr) -> Optional[_Item]:
        """The select item ``expr`` names by ordinal or alias."""
        tree = expr.tree
        number = _ordinal(tree)
        if number is not None:
            return self.ordinal(number, clause=_ORDER_BY)
        if isinstance(tree, Ref) and not tree.evaluated:
            name = SqlName(name=tree.name, quoted=tree.quoted)
            return next((i for i in self.items if same_name(name, i.name) and i.kind != "measure"), None)
        return None

    async def order_trees(self) -> List[OrderItem]:
        """The ordering as window order items over this query's rows."""
        out = []
        for item in self.query.order_by:
            named = self.named_item(item.expr)
            tree = named.tree if named is not None and named.kind == "value" else (await self.bind(item.expr, _ORDER_BY))[0]
            out.append(OrderItem(value=tree, descending=item.descending, nulls=_nulls(item)))
        return out

    # ---- native entries ------------------------------------------------------------
    def add_entry(self, native: Native, item: _Item, *, metric: Optional[bool] = None) -> None:
        """``item``'s native entry: a dimension, a time dimension or a metric (an aggregate unless ``metric`` says),
        named by its key inside a subquery, else by its alias, one synthesised on a collision; with its metadata."""
        tree = item.tree
        listed, entry, options = self.entry_of(item, metric=metric)
        entries: List[Dict[str, Any]] = getattr(native, listed)
        identity = dict(entry)
        if self.keyed_entries:
            item.key = item.key or self.owner.key()
            entry["alias"] = item.key
        elif item.alias is not None:
            entry["alias"] = item.alias
        entry.update(options)
        same = next((i for i, e in enumerate(entries) if self.merges(e, entry, tree=tree)), None) \
            if self.top and item.alias is None else None
        if same is not None:
            # A repeated entry: the native query reads it as one column of the response.
            item.entry, item.index = listed, same
            entries.append(entry)
            return
        if not self.keyed_entries:
            self.settle_alias(native, item, entry=entry, listed=listed, identity=identity)
        item.entry, item.index = listed, len(entries)
        entries.append(entry)

    @staticmethod
    def entry_of(item: _Item, *, metric: Optional[bool]) -> Tuple[str, Dict[str, Any], Dict[str, Any]]:
        """``item``'s native list, its entry without alias or metadata, and its metadata; under ``native_names`` the
        entry holds its written text."""
        tree = item.tree
        text = item.text if item.written else text_of(tree)
        bucket = written_date_trunc(item.text) if item.written else None
        if metric if metric is not None else item.kind == "aggregate":
            kind, listed, entry = "metric", "metrics", {"metric": text}
        elif isinstance(tree, DateTrunc):
            kind, listed = "time dimension", "time_dimensions"
            entry = {"field": bucket[1], "granularity": bucket[0]} if bucket is not None else {
                "field": text_of(tree.value), "granularity": tree.unit}
        else:
            kind, listed, entry = "dimension", "dimensions", {"field": text}
        options = read_options(item.options, keys=ITEM_KEYS[kind], owner=f"the {kind} {item.text}")
        if options.pop("dimension", False):  # a date_trunc kept a dimension, as an object-form native entry is
            if "date_range" in options:
                raise SlayerSqlOptionError(key="date_range", owner=f"the dimension {item.text}",
                                           reason="is a time dimension's key; a dimension takes label")
            listed, entry = "dimensions", {"field": text}
        return listed, entry, options

    def merges(self, prior: Dict[str, Any], entry: Dict[str, Any], *, tree: Any) -> bool:
        """Whether unaliased ``entry`` repeats ``prior``, one column of the response: the same entry, a saved metric's
        label, description and datatype standing in where an entry sets none, as natively."""
        if "alias" in prior:
            return False
        dataset = self.source.dataset
        saved = next((m for m in dataset.measures if m.name == tree.parts[-1]), None) if dataset is not None and \
            isinstance(tree, DottedRef) and tree.evaluated and tree.parts[:-1] == (dataset.name,) else None
        if saved is None:
            return prior == entry
        defaults = {"label": saved.label, "description": saved.description, "datatype": saved.datatype}

        def effective(e: Dict[str, Any]) -> Dict[str, Any]:
            return {**defaults, **{k: v for k, v in e.items() if v is not None}}

        return effective(prior) == effective(entry)

    def settle_alias(self, native: Native, item: _Item, *, entry: Dict[str, Any], listed: str,
                     identity: Dict[str, Any]) -> None:
        """Synthesise an alias for ``item`` when its entry would share a result key with one already in ``native``."""
        entries: List[Dict[str, Any]] = getattr(native, listed)
        taken = {str(e["alias"]).casefold() for lst in (native.dimensions, native.time_dimensions, native.metrics)
                 for e in lst if "alias" in e}
        if self.top:  # a result key: the alias, else the entry's identity (metadata never names it)
            clash = (item.alias is not None and item.alias.casefold() in taken) or (item.alias is None and any(
                "alias" not in e and {k: e.get(k) for k in identity} == identity for e in entries))
        else:  # a stage column: named as the engine flattens it
            before = self.stage_names(native)
            clash = len(self.stage_names(native, extra=(listed, entry))) == len(before)
            taken |= before
        if clash:
            item.alias = entry["alias"] = _alias_from(item.name, taken=taken)

    def stage_names(self, native: Native, *, extra: Optional[Tuple[str, Dict[str, Any]]] = None) -> Set[str]:
        """The casefolded stage column names of ``native``'s entries, plus ``extra`` (its list and entry)."""
        lists = {"dimensions": list(native.dimensions), "time_dimensions": list(native.time_dimensions),
                 "metrics": list(native.metrics)}
        if extra is not None:
            lists[extra[0]].append(extra[1])
        if not any(lists.values()):
            return set()
        return {n.casefold() for n in self.owner.resolver.stage_columns({"population": native.population, **lists})}

    def staged(self, native: Native, *, name: Optional[str] = None) -> Tuple[str, List[str]]:
        """``native`` as a stage, and its column names in order."""
        stage = self.owner.stage(native, name=name)
        return stage, self.owner.resolver.stage_columns(native.dump(stage))

    # ---- lowering ------------------------------------------------------------------
    def native(self, *, filters: List[Any], distinct: bool = True) -> Native:
        """A native query over this query's relation, with its ``EXTEND`` entries and query-local relationships."""
        return Native(population=self.source.population, filters=[text_of(f) for f in filters], distinct=distinct,
                      extensions=list(self.extensions), relationships=self.own_relationships())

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

    def positions(self, native: Native, *, keys: List[Any], row_constants: List[_Item]) -> List[Tuple[Any, _Item]]:
        """The select items and grouping keys as ``native``'s dimensions and metrics; the keys no item projects, with
        the items placing them."""
        for item in self.items:
            if item not in row_constants:
                # A value no key names is one value per group: a metric.
                self.add_entry(native, item, metric=item.kind != "value" or not any(k == item.tree for k in keys))
        hidden: List[Tuple[Any, _Item]] = []
        for key in keys:
            if not any(i.kind == "value" and i.tree == key and i not in row_constants for i in self.items):
                placed = _Item(name=text_of(key), text=text_of(key), tree=key, kind="value")
                self.add_entry(native, placed, metric=False)
                hidden.append((key, placed))
        return hidden

    def projected(self, native: Native, *, row_constants: List[_Item]) -> Native:
        """``native`` as a stage, read back as the select items in order: a constant reading a singleton read in every
        row, and the correlation keys after them."""
        self.extensions = []
        stage, names = self.staged(native)
        out = Native(population=stage, distinct=self.select.distinct)
        for item in self.items:
            field = item.tree if item in row_constants else DottedRef(parts=(stage, names[_position(native, item)]))
            carried = _Item(name=item.name, text=item.text, alias=item.alias, tree=field, kind="value", key=item.key)
            self.add_entry(out, carried, metric=False)
            item.tree, item.entry, item.index = field, carried.entry, carried.index
        for alias, _outer in self.correlated:
            out.dimensions.append({"field": text_of(DottedRef(parts=(stage, alias))), "alias": alias})
        return out

    def key_alias(self, inner: Any, *, hidden: List[Tuple[Any, _Item]]) -> str:
        """The result key carrying grouping key ``inner``: a select item's, or its hidden dimension's."""
        item = next((i for i in self.items if i.kind == "value" and i.tree == inner), None)
        return item.key if item is not None else next(placed.key for key, placed in hidden if key == inner)

    @staticmethod
    def constant(item: _Item) -> bool:
        """A select item reading no column of the relation: the same in every row of an aggregated statement."""
        return item.kind == "value" and not item.fields

    def grouping_keys(self, keys: List[Any], *, explicit: bool) -> List[Any]:
        """``keys`` plus each ungrouped value item (``slayer`` only); a field read outside an aggregate must be a key.
        A per-partition aggregate no ``GROUP BY`` key names is one value per group."""
        keys = list(keys)
        for item in self.items:
            if item.kind == "value" and item.partitioned and id(item) not in self.named_keys:
                item.kind = "aggregate"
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
        if self.rows_native(measures=bool(measures)):
            native = self.native(filters=filters, distinct=self.select.distinct)
            for item in self.items:
                self.add_entry(native, item)
            for (alias, _outer), (inner, _) in zip(self.correlated, self.keyed):
                native.dimensions.append({"field": text_of(inner), "alias": alias})
            return await self.finish(native)
        if limited or windowed:
            return None, await self.raw_stage(filters=filters)
        return None, self.composed(filters=filters)

    def composed(self, *, filters: List[Any]) -> Source:
        """The rows as a relation read in place by the query reading them, measures carried."""
        if self.query.settings is not None or self.extensions:
            raise UnsupportedSlayerSqlError(construct="WITH", reason="settings or EXTEND on a query carrying a measure")
        columns = [Column(name=i.name, value=i.tree) if i.kind != "measure" else Column(name=i.name, measure=i.measure)
                   for i in self.items]
        columns += [Column(name=alias, value=inner) for (alias, _outer), (inner, _) in zip(self.correlated, self.keyed)]
        return self.source.model_copy(update={"columns": columns, "native": [], "filters": filters,
                                              "relationships": self.own_relationships(), "qualifiers": [],
                                              "hidden": [], "composed": True})

    def rows_native(self, *, measures: bool) -> bool:
        """Whether the rows are a native query of their own: the statement's, a ``DISTINCT``'s, a root-less query's
        (no relation to be composed into) or a CTE stage of fields."""
        return (self.top or self.select.distinct or self.source.population is None
                or (self.stage_name is not None and not measures))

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
        native.settings = self.settings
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
        order = [(await self.window_order_key(native, item.expr), item.descending, _nulls(item))
                 for item in self.query.order_by]
        columns = [*((i.name, i.key) for i in self.items), *((alias, alias) for alias, _ in self.correlated)]
        native.settings = self.settings
        return self.ranked(self.owner.stage(native), columns=columns,
                           partition=[alias for alias, _ in self.correlated], order=order)

    def ranked(self, stage: str, *, columns: List[Tuple[str, str]], partition: List[str],
               order: Sequence[Tuple[str, bool, Optional[str]]]) -> Source:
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
        if self.top or self.stage_name is not None or self.query.limit is not None or self.query.offset is not None:
            native.order = native.order or await self.order()
        native.limit, native.offset = self.query.limit, self.query.offset
        if native.population == self.source.population:
            native.relationships = self.own_relationships()
        native.settings = self.settings
        if self.top:
            return native.dump(), [OutputColumn(name=i.name, position=_position(native, i),
                                                metric=i.kind == "aggregate") for i in self.items]
        stage, names = self.staged(native, name=self.stage_name)
        own = [Column(name=n, value=DottedRef(parts=(stage, n))) for n in names]
        if self.native_names:
            return None, Source(population=stage, columns=own)
        columns = [Column(name=i.name, value=DottedRef(parts=(stage, names[_position(native, i)]))) for i in self.items]
        columns += [Column(name=alias, value=DottedRef(parts=(stage, alias))) for alias, _ in self.correlated]
        return None, Source(population=stage, columns=columns, native=own)

    async def raw_stage(self, *, filters: List[Any]) -> Source:
        """Rows limited or windowed: a stage of the fields, each measure re-defined over its rows."""
        native = self.native(filters=filters, distinct=False)
        for item in self.items:
            if item.measure is None:
                self.add_entry(native, item)
        definitions = {id(i): self.definition_or_refusal(i.measure) for i in self.items if i.measure is not None}
        read = self.projected_reads(native, trees=[d for d in definitions.values() if not isinstance(d, Exception)])
        native.order = await self.order()
        native.limit, native.offset = self.query.limit, self.query.offset
        native.settings = self.settings
        stage, names = self.staged(native, name=self.stage_name)

        def onto(ref: Ref | DottedRef) -> Any:
            position = read.get(ref.parts) if isinstance(ref, DottedRef) else None
            return DottedRef(parts=(stage, names[position])) if position is not None else ref

        columns = []
        for item in self.items:
            definition = definitions.get(id(item))
            if item.measure is None:
                columns.append(Column(name=item.name, value=DottedRef(parts=(stage, names[_position(native, item)]))))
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

    def projected_reads(self, native: Native, *, trees: List[Any]) -> Dict[Tuple[str, ...], int]:
        """The stage position of each population column ``trees`` read, projecting the ones no item does."""
        population = self.source.population
        read: Dict[Tuple[str, ...], int] = {
            i.tree.parts: _position(native, i) for i in reversed(self.items)
            if i.measure is None and isinstance(i.tree, DottedRef) and not i.tree.evaluated
            and i.tree.parts[0] == population
        }
        for node in (n for tree in trees for n in walk_parsed(tree)):
            if isinstance(node, DottedRef) and len(node.parts) == 2 and node.parts[0] == population and node.parts not in read:
                projected = _Item(name=node.parts[1], text=text_of(node), tree=node, kind="value")
                self.add_entry(native, projected)
                read[node.parts] = _position(native, projected)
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

    # ---- native names ----------------------------------------------------------------
    def native_query(self) -> Native:
        """The query read as a native query reads it: every expression as written, the relation as the population."""
        self.refuse_unnamed_forms()
        metrics = self.source.dataset.model_metrics if self.source.dataset is not None else []
        self.items = [self.native_item(item, model_metrics=metrics) for item in self.select.items]
        self.name_items()
        group = self.select.group_by
        if group is not None:
            keys = {id(self.native_key(e)) for e in group.items}
            for item in self.items:
                grouped = id(item) in keys or (group.all and item.kind == "value")
                item.kind = "value" if grouped else "aggregate"
        native = self.native(filters=list(self.source.filters), distinct=self.select.distinct)
        native.filters += [c for clause in (self.select.where, self.select.having) if clause is not None
                           for c in self.written_filters(clause)]
        for item in self.items:
            self.add_entry(native, item)
        native.order = [self.order_item(o, field=self.native_order_key(o.expr)) for o in self.query.order_by]
        return native

    def refuse_unnamed_forms(self) -> None:
        """Refuse what has no native name: a measure carried through a CTE, and a subquery."""
        carried = next((c for c in self.source.columns if c.measure is not None), None)
        if carried is not None and self.source.composed:
            raise MeasureTypeError(construct=carried.name, clause=_SELECT,
                                   reason="a measure carried through a CTE has no native name under native_names",
                                   hint=f"Evaluate it inside the CTE, e.g. AGG({carried.name})")
        exprs = [*(i.expr for i in self.select.items), self.select.where, self.select.having,
                 *(self.select.group_by.items if self.select.group_by is not None else ()),
                 *(o.expr for o in self.query.order_by)]
        if any(e is not None and e.subqueries for e in exprs):
            raise UnsupportedSlayerSqlError(construct="(SELECT …)", reason="a subquery under native_names")

    @staticmethod
    def written_filters(clause: SqlExpr) -> List[str]:
        """``clause``'s filter entries as written; as read when the written split disagrees with the reading."""
        written = written_conjuncts(clause)
        parsed = _entries(clause)
        return written if len(written) == len(parsed) else [text_of(c) for c in parsed]

    def native_item(self, item: SelectItem, *, model_metrics: Sequence[str]) -> _Item:
        """A select item as written; a metric when its syntax aggregates (``GROUP BY`` settles it)."""
        if item.expr is None or item.to_measure or item.metric:
            construct = "METRIC" if item.metric else "TO MEASURE"
            if item.expr is None:
                construct = "*"
            raise UnsupportedSlayerSqlError(construct=construct,
                                            reason="a star, METRIC or TO MEASURE under native_names")
        if item.options is not None:
            self.owner.extension_reading(_WITH_OPTIONS, _SELECT)
        alias = item.alias.name if item.alias is not None else None
        aggregate = looks_aggregate(item.expr.tree, model_metrics=model_metrics)
        return _Item(name=alias or self.default_name(item.expr), text=item.expr.text, alias=alias,
                     tree=item.expr.tree, kind="aggregate" if aggregate else "value", options=item.options,
                     written=True)

    def native_key(self, expr: SqlExpr) -> _Item:
        """The select item ``GROUP BY`` key ``expr`` names: by ordinal, alias or text."""
        number = _ordinal(expr.tree)
        if number is not None:
            return self.ordinal(number, clause=_GROUP_BY)
        text = text_of(expr.tree)
        chosen = next((i for i in self.items if (i.alias is not None and isinstance(expr.tree, Ref)
                                                 and same_name(SqlName(name=expr.tree.name), i.alias))
                       or text_of(i.tree) == text), None)
        if chosen is None:
            raise SlayerSqlColumnError(name=expr.text, candidates=[i.name for i in self.items],
                                       reason=f"under native_names, GROUP BY {expr.text} names no select item")
        return chosen

    def native_order_key(self, expr: SqlExpr) -> str:
        number = _ordinal(expr.tree)
        if number is not None:
            return self.item_field(self.ordinal(number, clause=_ORDER_BY))
        return expr.text

    # ---- guards --------------------------------------------------------------------
    def emit_guards(self) -> None:
        """Each scalar subquery not unique by construction: a check that no row this query keeps reads two of its
        rows."""
        for pending in self.guards:
            filters = [*self.source.filters, *(f for f, i in self.where_filters if i != pending.conjunct)]
            native = self.native(filters=filters)
            native.metrics.append({"metric": text_of(AggCall(source=pending.count, agg="max")), "alias": "n"})
            self.owner.guards.append(Guard(queries=[*self.owner.stages, native.dump()], subquery=pending.subquery))


__all__ = ["Conversion", "Guard", "Lowering", "OutputColumn", "looks_aggregate"]
