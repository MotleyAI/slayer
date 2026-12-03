"""A statement lowered to native query objects: relations, the measure type, both conformances, and the stages."""

from __future__ import annotations

from decimal import Decimal
from typing import Any, Dict, List, Optional, Sequence, Tuple

from pydantic import BaseModel, ConfigDict

from slayer.core.deprecation import deprecated_input
from slayer.core.enums import SqlConformance
from slayer.core.errors import (
    MeasureTypeError, OssieL2RefusalError, SlayerSqlColumnError, SlayerSqlRelationError, UnsupportedSlayerSqlError,
)
from slayer.core.warnings import DeprecatedInputWarning
from slayer.core.ossie_conformance import read_expression
from slayer.core.syntax import (
    AggCall, AggOf, BoolOp, DateTrunc, DerivedTable, DottedRef, JoinedTable, Literal, Ref, SelectItem, SetOperation,
    SqlExpr, SqlName, SqlOrderItem, SqlQuery, SqlSelect, TableName, map_refs, parse_expr, walk_parsed,
)
from slayer.lang.bind import Binder, Use, text_of
from slayer.lang.catalog import CatalogDataset, CatalogModel, CatalogResolver
from slayer.lang.names import result_names
from slayer.lang.scope import (
    Column, Measure, Source, find_column, reference_names, resolve, same_name, unknown_column, written_name,
)

_SELECT, _WHERE, _GROUP_BY, _HAVING, _ORDER_BY = "SELECT", "WHERE", "GROUP BY", "HAVING", "ORDER BY"
_GROUP_HINT = "List it in GROUP BY"
_ON = "ON"
_JOIN_KEY_HINT = "Join on fields; evaluate the measure with AGG in the select list"


class OutputColumn(BaseModel):
    """A result column: its name, the key of the native response carrying it, and whether it is an aggregate."""

    name: str
    key: str
    metric: bool = False


class Conversion(BaseModel):
    """A statement as native query objects (stages first, the final query last), its result columns in order, and the
    datasource its relations live in."""

    queries: List[Dict[str, Any]]
    columns: List[OutputColumn]
    data_source: Optional[str] = None
    warnings: List[DeprecatedInputWarning] = []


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


class _Native(BaseModel):
    """One native query object under construction; ``population`` a dataset or stage name, or a joined relation."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    population: Any
    dimensions: List[Dict[str, Any]] = []
    time_dimensions: List[Dict[str, Any]] = []
    metrics: List[Dict[str, Any]] = []
    filters: List[str] = []
    order: List[Dict[str, Any]] = []
    limit: Optional[int] = None
    offset: Optional[int] = None
    distinct: bool = True

    def dump(self, name: Optional[str] = None) -> Dict[str, Any]:
        out: Dict[str, Any] = {"population": self.population}
        for key, value in (("name", name), ("dimensions", self.dimensions), ("time_dimensions", self.time_dimensions),
                           ("metrics", self.metrics), ("filter", self.filters), ("order", self.order),
                           ("limit", self.limit), ("offset", self.offset)):
            if value or (key == "limit" and value is not None):
                out[key] = value
        if not self.distinct:
            out["distinct_dimension_values"] = False
        return out


def _conjuncts(tree: Any) -> List[Any]:
    if isinstance(tree, BoolOp) and tree.op == "and":
        return [c for operand in tree.operands for c in _conjuncts(operand)]
    return [tree]


def _ordinal(tree: Any) -> Optional[int]:
    if isinstance(tree, Literal) and isinstance(tree.value, Decimal) and tree.value == tree.value.to_integral_value():
        return int(tree.value)
    return None


def _structural_problem(query: SqlQuery) -> None:
    """Refuse a form a later change lowers, anywhere in ``query``, before anything is resolved."""
    for cte in query.ctes:
        _structural_problem(cte.query)
    _body_problem(query.body)
    if any(item.expr.subqueries for item in query.order_by):
        raise UnsupportedSlayerSqlError(construct="ORDER BY", reason="a subquery inside an expression")


def _body_problem(body: Any) -> None:
    if isinstance(body, SetOperation):
        raise UnsupportedSlayerSqlError(construct=body.op, reason=f"{body.op} of two queries")
    if isinstance(body, SqlQuery):
        raise UnsupportedSlayerSqlError(construct="(SELECT …)", reason="a parenthesised query body")
    select: SqlSelect = body
    if select.source is None:
        raise UnsupportedSlayerSqlError(construct="FROM", reason="a statement without FROM")
    _source_problem(select.source)
    if select.group_by is not None and select.group_by.sets is not None:
        raise UnsupportedSlayerSqlError(construct=select.group_by.sets, reason="a grouping-set construct")
    exprs = [i.expr for i in select.items if i.expr is not None] + [select.where, select.having]
    exprs += list(select.group_by.items if select.group_by is not None else ())
    if any(e is not None and e.subqueries for e in exprs):
        raise UnsupportedSlayerSqlError(construct="SELECT", reason="a subquery inside an expression")


def _source_problem(source: Any) -> None:
    if isinstance(source, JoinedTable):
        _source_problem(source.left)
        _source_problem(source.right)
        if source.condition is not None and source.condition.subqueries:
            raise UnsupportedSlayerSqlError(construct="ON", reason="a subquery inside an expression")
    if isinstance(source, DerivedTable):
        _structural_problem(source.query)


class Lowering:
    """Lowers one statement; holds the stages it emits and the datasource its relations live in."""

    def __init__(self, resolver: CatalogResolver, *, conformance: SqlConformance, data_source: Optional[str]) -> None:
        self.resolver = resolver
        self.strict = conformance is SqlConformance.OSSIE_L2
        self.prefer = data_source
        self.data_source: Optional[str] = None
        self.stages: List[Dict[str, Any]] = []
        self.warnings: List[DeprecatedInputWarning] = []
        self._models: Optional[List[CatalogModel]] = None
        self._keys = 0

    def key(self) -> str:
        """A result key no other column of the statement has, a stage's included."""
        self._keys += 1
        return f"_{self._keys}"

    # ---- the conformance -------------------------------------------------------
    def reading(self, construct: str, clause: str, reason: str, hint: Optional[str]) -> None:
        """A form only ``slayer`` reads: refused under ``ossie-l2``."""
        if self.strict:
            raise OssieL2RefusalError(construct=construct, clause=clause, reason=reason, hint=hint)

    def layer1(self, expr: Optional[SqlExpr], clause: str) -> None:
        """Under ``ossie-l2``, every expression is Ossie Layer 1."""
        if self.strict and expr is not None:
            problem = read_expression(expr.text)
            if problem is not None:
                raise OssieL2RefusalError(construct=expr.text, clause=clause, reason=problem,
                                          hint="Write it in Ossie Layer 1, or run it under the slayer conformance")

    # ---- statements --------------------------------------------------------------
    async def statement(self, query: SqlQuery) -> Conversion:
        _structural_problem(query)
        native, outputs = await self.query(query, scope=(), top=True)
        assert native is not None
        return Conversion(queries=[*self.stages, native.dump()], columns=outputs, data_source=self.data_source,
                          warnings=self.warnings)

    def to_measure(self, expr: SqlExpr, *, name: str) -> None:
        """``expr TO MEASURE AS name``: ``METRIC``'s deprecated spelling, refused under ``ossie-l2``."""
        metric = f"METRIC({expr.text}) AS {name}"
        if self.strict:
            raise OssieL2RefusalError(construct=f"{expr.text} TO MEASURE AS {name}", clause=_SELECT,
                                      reason="Ossie Layer 2 defines a measure with METRIC", hint=metric)
        self.warnings.append(deprecated_input(f"{expr.text} TO MEASURE AS {name}", metric, removal="3.0"))

    async def query(self, query: SqlQuery, *, scope: Tuple[_Cte, ...], top: bool) -> Tuple[Optional[_Native], Any]:
        """``query`` lowered: at the top, its native query and result columns; else the relation it returns."""
        for cte in query.ctes:
            scope = (*scope, _Cte(name=cte.name, query=cte.query, scope=scope))
        return await _SelectLowering(self, query, scope=scope, top=top).run()

    async def relation(self, source: Any, *, scope: Tuple[_Cte, ...]) -> Source:
        if isinstance(source, JoinedTable):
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

    def is_stage(self, population: Any) -> bool:
        """Whether ``population`` names a stage this statement emits."""
        return isinstance(population, str) and any(s["name"] == population for s in self.stages)

    def stage(self, native: _Native) -> str:
        name = f"sql_stage_{len(self.stages) + 1}"
        self.stages.append(native.dump(name))
        return name


class _SelectLowering:
    """One ``SELECT`` with its query's ordering and row limits."""

    def __init__(self, owner: Lowering, query: SqlQuery, *, scope: Tuple[_Cte, ...], top: bool) -> None:
        self.owner = owner
        self.query = query
        self.select: SqlSelect = query.body
        self.scope = scope
        self.top = top
        self.items: List[_Item] = []
        self.source: Source = Source(population="", columns=[])

    def binder(self, clause: str) -> Binder:
        return Binder(self.source, clause=clause, reading=self.owner.reading)

    def bind(self, expr: SqlExpr, clause: str) -> Tuple[Any, Use]:
        use = Use()
        tree = self.binder(clause).bind(expr.tree, use)
        self.owner.layer1(expr, clause)
        return tree, use

    async def run(self) -> Tuple[Optional[_Native], Any]:
        self.source = await self.owner.relation(self.select.source, scope=self.scope)
        self.select_list()
        where = self.where()
        keys, grouped = self.group_by()
        having = self.having()
        aggregated = (grouped or having is not None or where[1]
                      or any(i.kind == "aggregate" for i in self.items))
        self.settle_pending(aggregated=aggregated)
        filters = [*self.source.filters, *where[0]]
        if aggregated:
            return self.aggregated(keys=keys, explicit=grouped, filters=[*filters, *(having or [])])
        return self.rows(filters=filters)

    # ---- the select list ---------------------------------------------------------
    def select_list(self) -> None:
        for item in self.select.items:
            if item.star is not None:
                self.star(item)
            else:
                self.items.append(self.item(item))
        names = result_names([i.name for i in self.items]) if self.top else [i.name for i in self.items]
        for item, name in zip(self.items, names):
            item.name, item.key = name, self.owner.key()

    def star(self, item: SelectItem) -> None:
        qualifier = item.star or ()
        named = {q for c in self.source.columns for q in c.qualifiers} if self.source.joined else set(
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
            elif self.top:
                self.owner.reading(written, _SELECT, "a top-level star returns its relation's fields only under the "
                                                     "slayer conformance", "List the columns, evaluating each measure with AGG")
            else:
                self.items.append(_Item(name=column.name, text=column.name, kind="measure", measure=column.measure))

    def _starred(self, qualifier: Optional[Tuple[SqlName, ...]]) -> List[Column]:
        """The columns a star reads: one relation's, or every relation's with each join key once and first."""
        columns = self.source.columns
        if not self.source.joined:
            return columns
        if qualifier is not None:
            return [c for c in columns if qualifier in c.qualifiers]
        merged: List[Column] = []
        for c in columns:
            if c.merged:
                merged = [m for m in merged if not same_name(SqlName(name=c.name), m.name)] + [c]
        keys = {m.name.casefold() for m in merged}
        return [*merged, *(c for c in columns if not c.merged and c.name.casefold() not in keys)]

    def item(self, item: SelectItem) -> _Item:
        expr = item.expr
        assert expr is not None
        name = item.alias.name if item.alias is not None else self.default_name(expr)
        if item.to_measure:
            if not item.metric:
                self.owner.to_measure(expr, name=name)
            return self.to_measure(expr, name=name, metric=item.metric)
        _refuse_metric_call(expr.tree, clause=_SELECT)
        tree = expr.tree
        if isinstance(tree, (Ref, DottedRef)) and not tree.evaluated and not self.top:
            found = resolve(self.source, tree).column
            if found is not None and found.measure is not None:
                self.owner.layer1(expr, _SELECT)
                return _Item(name=name, text=expr.text, kind="pending", measure=found.measure)
        bound, use = self.bind(expr, _SELECT)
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

    def to_measure(self, expr: SqlExpr, *, name: str, metric: bool) -> _Item:
        written = f"METRIC({expr.text})" if metric else f"{expr.text} TO MEASURE"
        if self.top:
            raise MeasureTypeError(construct=written, clause=_SELECT,
                                   reason="a statement cannot return an unevaluated measure",
                                   hint="Define the measure in a subquery and evaluate it with AGG")
        _refuse_metric_call(expr.tree, clause=_SELECT)
        bound, use = self.bind(expr, _SELECT)
        if use.fields or not use.aggregate:
            construct = use.fields[0][0] if use.fields else expr.text
            raise MeasureTypeError(construct=construct, clause=_SELECT,
                                   reason="TO MEASURE defines a measure from an aggregate; this reads a field outside "
                                          "one", hint="Aggregate every field the definition reads, e.g. SUM(sal)")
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
    def where(self) -> Tuple[List[Any], bool]:
        expr = self.select.where
        if expr is None:
            return [], False
        tree, use = self.bind(expr, _WHERE)
        if use.aggregate:
            self.owner.reading(expr.text, _WHERE, "an aggregate in WHERE filters groups only under the slayer "
                                                  "conformance", "HAVING")
        return _conjuncts(tree), use.aggregate

    def group_by(self) -> Tuple[List[Any], bool]:
        group = self.select.group_by
        if group is None:
            return [], False
        if group.all:
            return [i.tree for i in self.items if i.kind == "value"], True
        return [self.key(expr) for expr in group.items], True

    def key(self, expr: SqlExpr) -> Any:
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
        bound, use = self.bind(expr, _GROUP_BY)
        if use.aggregate:
            raise MeasureTypeError(construct=expr.text, clause=_GROUP_BY, reason="an aggregate is no grouping key",
                                   hint="Group by fields; aggregate in the select list")
        return bound

    def having(self) -> Optional[List[Any]]:
        expr = self.select.having
        if expr is None:
            return None
        return _conjuncts(self.bind(expr, _HAVING)[0])

    # ---- ORDER BY ------------------------------------------------------------------
    def order(self) -> List[Dict[str, Any]]:
        return [self.order_item(o) for o in self.query.order_by]

    def order_item(self, item: SqlOrderItem) -> Dict[str, Any]:
        direction = "desc" if item.descending else "asc"
        nulls = item.nulls or ("first" if item.descending else "last")
        return {"field": self.order_key(item.expr), "direction": direction, "nulls": nulls}

    def order_key(self, expr: SqlExpr) -> str:
        tree = expr.tree
        number = _ordinal(tree)
        if number is not None:
            if not 1 <= number <= len(self.items):
                raise SlayerSqlColumnError(name=str(number), candidates=[i.name for i in self.items],
                                           reason=f"ORDER BY {number} names no select item")
            return self.items[number - 1].key
        if isinstance(tree, Ref) and not tree.evaluated:
            name = SqlName(name=tree.name, quoted=tree.quoted)
            chosen = next((i for i in self.items if same_name(name, i.name) and i.kind != "measure"), None)
            if chosen is not None:
                return chosen.key
        bound, _use = self.bind(expr, _ORDER_BY)
        chosen = next((i for i in self.items if i.kind in ("value", "aggregate") and i.tree == bound), None)
        return chosen.key if chosen is not None else text_of(bound)

    # ---- lowering ------------------------------------------------------------------
    def aggregated(self, *, keys: List[Any], explicit: bool, filters: List[Any]) -> Tuple[Optional[_Native], Any]:
        defined = next((i for i in self.items if i.kind == "measure"), None)
        if defined is not None:
            raise MeasureTypeError(construct=defined.text, clause=_SELECT, reason="a grouped query defines no measure",
                                   hint="Define the measure in a subquery without GROUP BY")
        keys = self.grouping_keys(keys, explicit=explicit)
        native = _Native(population=self.source.population, filters=[text_of(f) for f in filters])
        for item in self.items:
            if item.kind == "value":
                self.dimension(native, item.tree, item.key)
            else:
                native.metrics.append({"metric": text_of(item.tree), "alias": item.key})
        hidden = [k for k in keys if not any(i.kind == "value" and i.tree == k for i in self.items)]
        for key in hidden:
            self.dimension(native, key, self.owner.key())
        if hidden and self.select.distinct:
            stage = self.owner.stage(native)
            native = _Native(population=stage, dimensions=[
                {"field": text_of(DottedRef(parts=(stage, i.key))), "alias": i.key} for i in self.items])
        return self.finish(native)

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
            if item.kind != "value" or any(k == item.tree for k in keys):
                continue
            if explicit and all(any(k == tree for k in keys) for _, tree in item.fields):
                continue
            self.owner.reading(item.text, _SELECT, "a select item outside GROUP BY is a grouping key only under the "
                                                   "slayer conformance", _GROUP_HINT)
            keys.append(item.tree)
        return keys

    @staticmethod
    def dimension(native: _Native, tree: Any, key: str) -> None:
        if isinstance(tree, DateTrunc):
            native.time_dimensions.append({"field": text_of(tree.value), "granularity": tree.unit, "alias": key})
        else:
            native.dimensions.append({"field": text_of(tree), "alias": key})

    def rows(self, *, filters: List[Any]) -> Tuple[Optional[_Native], Any]:
        measures = [i for i in self.items if i.kind == "measure"]
        limited = self.query.limit is not None or self.query.offset is not None
        windowed = any(i.window for i in self.items)
        if self.select.distinct and measures:
            raise MeasureTypeError(construct="DISTINCT", clause=_SELECT,
                                   reason=f"DISTINCT over the unevaluated measure {measures[0].name!r}",
                                   hint=f"Evaluate it first: AGG({measures[0].name}) with GROUP BY")
        if self.top or self.select.distinct:
            native = _Native(population=self.source.population, filters=[text_of(f) for f in filters],
                             distinct=self.select.distinct)
            for item in self.items:
                native.dimensions.append({"field": text_of(item.tree), "alias": item.key})
            return self.finish(native)
        if limited or windowed:
            return None, self.raw_stage(filters=filters)
        columns = [Column(name=i.name, value=i.tree) if i.kind != "measure" else Column(name=i.name, measure=i.measure)
                   for i in self.items]
        return None, Source(population=self.source.population, dataset=self.source.dataset, columns=columns,
                            filters=filters)

    def finish(self, native: _Native) -> Tuple[Optional[_Native], Any]:
        """The query at the top; a stage of its fields otherwise."""
        if self.top or self.query.limit is not None or self.query.offset is not None:
            native.order = self.order()
        native.limit, native.offset = self.query.limit, self.query.offset
        if self.top:
            return native, [OutputColumn(name=i.name, key=i.key, metric=i.kind == "aggregate") for i in self.items]
        stage = self.owner.stage(native)
        columns = [Column(name=i.name, value=DottedRef(parts=(stage, i.key))) for i in self.items]
        return None, Source(population=stage, columns=columns)

    def raw_stage(self, *, filters: List[Any]) -> Source:
        """Rows limited or windowed: a stage of the fields, carrying the population's measures."""
        native = _Native(population=self.source.population, filters=[text_of(f) for f in filters], distinct=False)
        for item in self.items:
            if item.kind != "measure":
                native.dimensions.append({"field": text_of(item.tree), "alias": item.key})
        native.order = self.order()
        native.limit, native.offset = self.query.limit, self.query.offset
        stage = self.owner.stage(native)
        columns = []
        for item in self.items:
            if item.measure is None:
                columns.append(Column(name=item.name, value=DottedRef(parts=(stage, item.key))))
            else:
                columns.append(Column(name=item.name, measure=carried(item.measure, population=self.source.population,
                                                                      onto=stage)))
        return Source(population=stage, columns=columns)


def _refuse_metric_call(tree: Any, *, clause: str) -> None:
    """``METRIC`` defines a measure as a whole select item, never inside an expression."""
    if any(isinstance(n, AggCall) and n.agg.casefold() == "metric" for n in walk_parsed(tree)):
        raise MeasureTypeError(construct="METRIC", clause=clause, reason="METRIC defines a whole select item",
                               hint="Write METRIC(<aggregate>) AS name as its own item of a subquery")


def _population_aliases(population: Any) -> List[str]:
    """A joined population's aliases; empty for a dataset or stage."""
    if not isinstance(population, dict):
        return []
    out = [population.get("alias") or population["dataset"]]
    for step in population.get("joins", []):
        out.extend(_population_aliases(step["relation"]) if "relation" in step
                   else [step.get("alias") or step["dataset"]])
    return out


def carried(measure: Measure, *, population: Any, onto: str) -> Measure:
    """``measure`` read through ``onto``, a stage or join alias carrying ``population``'s rows."""
    if measure.refused is not None or measure.definition is None:
        return measure
    aliases = _population_aliases(population)

    def through(ref: Ref | DottedRef) -> Any:
        if not isinstance(ref, DottedRef):
            return ref
        if ref.parts[0] == population:
            return ref.model_copy(update={"parts": (onto, *ref.parts[1:])})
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


class _Joining:
    """``FROM`` relations joined, lowered onto a joined population (``queries/joined-relations``)."""

    def __init__(self, owner: Lowering, *, scope: Tuple[_Cte, ...]) -> None:
        self.owner = owner
        self.scope = scope
        self.columns: List[Column] = []
        self.aliases: List[str] = []

    async def source(self, node: JoinedTable) -> Source:
        relation = await self.tree(node)
        return Source(population=relation, columns=self.columns, joined=True)

    async def tree(self, node: Any) -> Dict[str, Any]:
        if not isinstance(node, JoinedTable):
            first = await self.operand(node)
            return {"dataset": first.name, "alias": first.alias, "joins": []}
        relation = await self.tree(node.left)
        boundary = len(self.columns)
        if isinstance(node.right, JoinedTable):
            step: Dict[str, Any] = {"type": node.kind, "relation": await self.tree(node.right)}
        else:
            right = await self.operand(node.right)
            step = {"type": node.kind, "dataset": right.name, "alias": right.alias}
        left, right_columns = self.columns[:boundary], self.columns[boundary:]
        on = self.condition(node, left=left, right=right_columns)
        if on is not None:
            step["on"] = on
        elif step["type"] != "cross" and (node.natural or node.using):
            step["type"] = "cross" if node.kind == "inner" else node.kind
            if step["type"] != "cross":
                step["on"] = "1 = 1"
        relation["joins"].append(step)
        return relation

    def condition(self, node: JoinedTable, *, left: List[Column], right: List[Column]) -> Optional[str]:
        if node.condition is not None:
            return self.on(node.condition)
        if not node.using and not node.natural:
            return None
        names = list(node.using) if node.using else _shared(left, right)
        pairs = []
        for name in names:
            lhs, rhs = self.key(name, side=left, clause="USING" if node.using else "NATURAL JOIN"), \
                self.key(name, side=right, clause="USING" if node.using else "NATURAL JOIN")
            pairs.append(f"{text_of(lhs.value)} = {text_of(rhs.value)}")
            self.columns.append(Column(name=lhs.name, value=_merged(lhs.value, rhs.value, kind=node.kind),
                                       merged=True))
        return " AND ".join(pairs) or None

    def key(self, name: SqlName, *, side: List[Column], clause: str) -> Column:
        """``name``'s column on one side of a ``USING`` / ``NATURAL`` join; a measure is no join key."""
        found = [c for c in side if same_name(name, c.name) and not (c.merged and any(
            same_name(name, o.name) and o.merged for o in side if o is not c))]
        merged = [c for c in found if c.merged]
        found = merged[-1:] or found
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

    def on(self, expr: SqlExpr) -> str:
        """An ``ON`` condition over the relations joined so far, in native terms; a measure is no join key."""
        source = Source(population=None, columns=self.columns, joined=True)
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
        tree = Binder(source, clause=_ON, reading=self.owner.reading).bind(expr.tree, use)
        self.owner.layer1(expr, _ON)
        return text_of(tree)

    async def operand(self, node: Any) -> _Operand:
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
        self.owner.data_source = dataset.data_source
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
        stage = inner.population if self.owner.is_stage(inner.population) and not inner.filters else None
        keys: Dict[int, str] = {}
        if stage is None:
            native = _Native(population=inner.population, filters=[text_of(f) for f in inner.filters], distinct=False)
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
    """The column names both sides of a ``NATURAL`` join have, in the left side's order."""
    out: List[SqlName] = []
    for c in left:
        if any(same_name(SqlName(name=c.name), r.name) for r in right) and not any(
                same_name(SqlName(name=c.name), o.name) for o in out):
            out.append(SqlName(name=c.name))
    return out


def _merged(left: Any, right: Any, *, kind: str) -> Any:
    """A ``USING`` / ``NATURAL`` key's one column: the value SQL gives it under ``kind``."""
    if kind == "right":
        return right
    if kind == "full":
        return parse_expr(f"coalesce({text_of(left)}, {text_of(right)})")
    return left
