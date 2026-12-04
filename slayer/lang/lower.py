"""A statement lowered to native query objects: relations, the measure type, both conformances, and the stages."""

from __future__ import annotations

from decimal import Decimal
from typing import Any, Dict, List, Optional, Sequence, Tuple

from pydantic import BaseModel, ConfigDict

from slayer.core.enums import SqlConformance
from slayer.core.errors import (
    MeasureTypeError, OssieL2RefusalError, SlayerSqlColumnError, SlayerSqlRelationError, UnsupportedSlayerSqlError,
)
from slayer.core.ossie_conformance import read_expression
from slayer.core.spine_names import TIME_SPINE_DATASET, TIME_SPINE_FIELD
from slayer.core.syntax import (
    AggCall, AggOf, BoolOp, DateTrunc, DerivedTable, DottedRef, JoinedTable, Literal, Ref, SelectItem, SetOperation,
    SqlExpr, SqlName, SqlOptions, SqlOrderItem, SqlQuery, SqlSelect, TableName, TransformCall, WindowCall, map_refs,
    parse_expr, walk_parsed,
)
from slayer.lang.bind import Binder, Use, partitioned, text_of
from slayer.lang.catalog import CatalogDataset, CatalogModel, CatalogResolver
from slayer.lang.names import result_names
from slayer.lang.options import ITEM_KEYS, read_extensions, read_options, read_settings
from slayer.lang.scope import Column, Measure, Source, find_column, resolve, same_name, written_name

_SELECT, _WHERE, _GROUP_BY, _HAVING, _ORDER_BY = "SELECT", "WHERE", "GROUP BY", "HAVING", "ORDER BY"
_GROUP_HINT = "List it in GROUP BY"
_LIMIT_LATER = "Limit the rows after evaluating the measure"
_SLAYER_ONLY = "is read only under the slayer conformance"
_ENTRY_LISTS = ("dimensions", "time_dimensions", "metrics")
_WITH_OPTIONS = "WITH (…)"


class OutputColumn(BaseModel):
    """A result column: its name, its position among the final query's results (dimensions, then time dimensions,
    then metrics), and whether it is an aggregate."""

    name: str
    position: int
    metric: bool = False


class Conversion(BaseModel):
    """A statement as native query objects (stages first, the final query last), its result columns in order, and the
    datasource its relations live in."""

    queries: List[Dict[str, Any]]
    columns: List[OutputColumn]
    data_source: Optional[str] = None


class _Item(BaseModel):
    """A select-list item after binding: ``value`` (row-level or grouped), ``aggregate``, a carried ``measure``, or a
    bare ``pending`` measure whose reading waits on whether its statement aggregates; ``entry`` and ``index`` place
    its native entry."""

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
    entry: str = ""
    index: int = -1


class _Cte(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    name: SqlName
    source: Source


class _Native(BaseModel):
    """One native query object under construction."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    population: Optional[str] = None
    dimensions: List[Dict[str, Any]] = []
    time_dimensions: List[Dict[str, Any]] = []
    metrics: List[Dict[str, Any]] = []
    filters: List[str] = []
    order: List[Dict[str, Any]] = []
    limit: Optional[int] = None
    offset: Optional[int] = None
    distinct: bool = True
    extensions: List[Dict[str, Any]] = []
    settings: Dict[str, Any] = {}

    def dump(self, name: Optional[str] = None) -> Dict[str, Any]:
        out: Dict[str, Any] = {"population": self.population} if self.population is not None else {}
        for key, value in (("name", name), ("extensions", self.extensions), ("dimensions", self.dimensions),
                           ("time_dimensions", self.time_dimensions), ("metrics", self.metrics),
                           ("filter", self.filters), ("order", self.order), ("limit", self.limit),
                           ("offset", self.offset)):
            if value or (key == "limit" and value is not None):
                out[key] = value
        if not self.distinct and not self.metrics:
            out["distinct_dimension_values"] = False
        return {**out, **self.settings}

    def position(self, item: _Item) -> int:
        lists = [self.dimensions, self.time_dimensions, self.metrics]
        return sum(len(entries) for entries in lists[:_ENTRY_LISTS.index(item.entry)]) + item.index


def _conjuncts(expr: SqlExpr, tree: Any) -> List[Any]:
    """The filter entries of a ``WHERE`` or ``HAVING``: the operands of its outermost ``AND`` chain, unless one pair of
    parentheses wraps it whole."""
    if isinstance(tree, BoolOp) and tree.op == "and" and not expr.grouped:
        return list(tree.operands)
    return [tree]


def _ordinal(tree: Any) -> Optional[int]:
    if isinstance(tree, Literal) and isinstance(tree.value, Decimal) and tree.value == tree.value.to_integral_value():
        return int(tree.value)
    return None


def _structural_problem(query: SqlQuery, *, strict: bool) -> None:
    """Refuse a form a later change lowers, anywhere in ``query``, before anything is resolved."""
    for cte in query.ctes:
        _structural_problem(cte.query, strict=strict)
    _body_problem(query.body, strict=strict)
    if any(item.expr.subqueries for item in query.order_by):
        raise UnsupportedSlayerSqlError(construct="ORDER BY", reason="a subquery inside an expression")


def _body_problem(body: Any, *, strict: bool) -> None:
    if isinstance(body, SetOperation):
        raise UnsupportedSlayerSqlError(construct=body.op, reason=f"{body.op} of two queries")
    if isinstance(body, SqlQuery):
        raise UnsupportedSlayerSqlError(construct="(SELECT …)", reason="a parenthesised query body")
    select: SqlSelect = body
    if select.source is None and strict:
        raise UnsupportedSlayerSqlError(construct="FROM", reason="a statement without FROM under ossie-l2")
    if select.source is not None:
        _source_problem(select.source, strict=strict)
    if select.group_by is not None and select.group_by.sets is not None:
        raise UnsupportedSlayerSqlError(construct=select.group_by.sets, reason="a grouping-set construct")
    exprs = [i.expr for i in select.items if i.expr is not None] + [select.where, select.having]
    exprs += list(select.group_by.items if select.group_by is not None else ())
    if any(e is not None and e.subqueries for e in exprs):
        raise UnsupportedSlayerSqlError(construct="SELECT", reason="a subquery inside an expression")


def _source_problem(source: Any, *, strict: bool) -> None:
    if isinstance(source, JoinedTable):
        raise UnsupportedSlayerSqlError(construct="JOIN", reason="a join of relations")
    if isinstance(source, DerivedTable):
        _structural_problem(source.query, strict=strict)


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


def _alias_from(name: str, *, taken: set[str]) -> str:
    """A fresh alias read from result name ``name``."""
    base = "_".join("".join(c if c.isalnum() else " " for c in name).split()) or "column"
    n = 1
    while f"{base}_{n}".casefold() in taken:
        n += 1
    return f"{base}_{n}"


class Lowering:
    """Lowers one statement; holds the stages it emits and the datasource its relations live in."""

    def __init__(self, resolver: CatalogResolver, *, conformance: SqlConformance, data_source: Optional[str]) -> None:
        self.resolver = resolver
        self.strict = conformance is SqlConformance.OSSIE_L2
        self.prefer = data_source
        self.data_source: Optional[str] = None
        self.stages: List[Dict[str, Any]] = []
        self._models: Optional[List[CatalogModel]] = None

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

    def extension_reading(self, construct: str, clause: str) -> None:
        self.reading(construct, clause, f"a SLayer SQL extension {_SLAYER_ONLY}", None)

    # ---- statements --------------------------------------------------------------
    async def statement(self, query: SqlQuery) -> Conversion:
        _structural_problem(query, strict=self.strict)
        native, outputs = await self.query(query, scope=(), top=True)
        assert native is not None
        settings = native.settings
        return Conversion(queries=[*self.stages, native.dump(settings.pop("name", None))], columns=outputs,
                          data_source=self.data_source)

    async def query(self, query: SqlQuery, *, scope: Tuple[_Cte, ...], top: bool,
                    stage: Optional[str] = None) -> Tuple[Optional[_Native], Any]:
        """``query`` lowered: at the top, its native query and result columns; else the relation it returns (a
        stage named ``stage`` unless it carries a measure)."""
        for cte in query.ctes:
            source = (await self.query(cte.query, scope=scope, top=False, stage=cte.name.name))[1]
            scope = (*scope, _Cte(name=cte.name, source=source))
        return await _SelectLowering(self, query, scope=scope, top=top, stage=stage).run()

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
            if same_name(table.parts[0], TIME_SPINE_DATASET):
                return (await self.spine_source()).named(table.alias, names=[(table.parts[0],)])
        dataset = await self.dataset(table.parts)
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

    def stage(self, native: _Native, *, name: Optional[str]) -> str:
        """Emit ``native`` as a stage, named ``name`` or ``sql_stage_<n>``."""
        taken = {s["name"] for s in self.stages}
        chosen, n = name, len(self.stages) + 1
        while chosen is None or chosen in taken:
            chosen = f"{name}_{n}" if name is not None else f"sql_stage_{n}"
            n += 1
        self.stages.append(native.dump(chosen))
        return chosen


class _SelectLowering:
    """One ``SELECT`` with its query's ordering, row limits, settings and extensions."""

    def __init__(self, owner: Lowering, query: SqlQuery, *, scope: Tuple[_Cte, ...], top: bool,
                 stage: Optional[str]) -> None:
        self.owner = owner
        self.query = query
        self.select: SqlSelect = query.body
        self.scope = scope
        self.top = top
        self.stage_name = stage
        self.items: List[_Item] = []
        self.source: Source = Source(population=None, columns=[])
        self.aliases: Dict[str, bool] = {}
        self.settings: Dict[str, Any] = {}
        self.extensions: List[Dict[str, Any]] = []
        self.native_names = False
        self.named_keys: set[int] = set()

    def binder(self, clause: str) -> Binder:
        return Binder(self.source, clause=clause, reading=self.owner.reading, aliases=self.aliases)

    def bind(self, expr: SqlExpr, clause: str) -> Tuple[Any, Use]:
        use = Use()
        tree = self.binder(clause).bind(expr.tree, use)
        self.owner.layer1(expr, clause)
        return tree, use

    async def run(self) -> Tuple[Optional[_Native], Any]:
        if self.select.source is not None:
            self.source = await self.owner.relation(self.select.source, scope=self.scope)
        self.native_names = await self.read_extras()
        if self.native_names:
            return self.finish(self.native_query())
        self.select_list()
        self.aliases = {i.alias: i.kind == "aggregate" for i in self.items if i.alias is not None}
        where = self.where()
        keys, grouped = self.group_by()
        having = self.having()
        if self.source.population is None and all(i.kind == "value" and not i.fields for i in self.items):
            for item in self.items:
                item.kind = "aggregate"  # literals only: the native literal-only query
        aggregated = (grouped or having is not None or where[1]
                      or any(i.kind == "aggregate" for i in self.items))
        self.settle_pending(aggregated=aggregated)
        filters = [*self.source.filters, *where[0]]
        if aggregated:
            return self.aggregated(keys=keys, explicit=grouped, filters=[*filters, *(having or [])])
        return self.rows(filters=filters)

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
                                                          "filters": self.source.filters})
        return native_names

    # ---- the select list ---------------------------------------------------------
    def select_list(self) -> None:
        for item in self.select.items:
            if item.star is not None:
                self.star(item)
            else:
                if item.options is not None:
                    self.owner.extension_reading(_WITH_OPTIONS, _SELECT)
                self.items.append(self.item(item))
        self.name_items()

    def name_items(self) -> None:
        names = result_names([i.name for i in self.items]) if self.top else [i.name for i in self.items]
        for item, name in zip(self.items, names):
            item.name = name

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
            elif self.top:
                self.owner.reading(written, _SELECT, "a top-level star returns its relation's fields only under the "
                                                     "slayer conformance", "List the columns, evaluating each measure with AGG")
            else:
                self.items.append(_Item(name=column.name, text=column.name, kind="measure", measure=column.measure))

    def item(self, item: SelectItem) -> _Item:
        expr = item.expr
        assert expr is not None
        alias = item.alias.name if item.alias is not None else None
        name = alias if alias is not None else self.default_name(expr)
        if item.to_measure:
            return self.to_measure(expr, name=name)
        tree = expr.tree
        if isinstance(tree, (Ref, DottedRef)) and not tree.evaluated and not self.top \
                and self.source.population is not None:
            found = resolve(self.source, tree).column
            if found is not None and found.measure is not None:
                self.owner.layer1(expr, _SELECT)
                return _Item(name=name, text=expr.text, alias=alias, kind="pending", measure=found.measure,
                             options=item.options)
        bound, use = self.bind(expr, _SELECT)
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

    def to_measure(self, expr: SqlExpr, *, name: str) -> _Item:
        if self.top:
            raise MeasureTypeError(construct=f"{expr.text} TO MEASURE", clause=_SELECT,
                                   reason="a statement cannot return an unevaluated measure",
                                   hint="Define the measure in a subquery and evaluate it with AGG")
        bound, use = self.bind(expr, _SELECT)
        if use.fields or not use.aggregate:
            construct = use.fields[0][0] if use.fields else expr.text
            raise MeasureTypeError(construct=construct, clause=_SELECT,
                                   reason="TO MEASURE defines a measure from an aggregate; this reads a field outside "
                                          "one", hint="Aggregate every field the definition reads, e.g. SUM(sal)")
        return _Item(name=name, text=expr.text, kind="measure", measure=Measure(name=name, definition=bound))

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
        return _conjuncts(expr, tree), use.aggregate

    def group_by(self) -> Tuple[List[Any], bool]:
        group = self.select.group_by
        if group is None:
            return [], False
        if group.all:
            values = [i for i in self.items if i.kind == "value"]
            self.named_keys.update(id(i) for i in values)
            return [i.tree for i in values], True
        return [self.key(expr) for expr in group.items], True

    def key(self, expr: SqlExpr) -> Any:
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
        bound, use = self.bind(expr, _GROUP_BY)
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

    def having(self) -> Optional[List[Any]]:
        expr = self.select.having
        if expr is None:
            return None
        return _conjuncts(expr, self.bind(expr, _HAVING)[0])

    # ---- ORDER BY ------------------------------------------------------------------
    def order(self) -> List[Dict[str, Any]]:
        return [self.order_item(o, field=self.order_key(o.expr)) for o in self.query.order_by]

    def order_item(self, item: SqlOrderItem, *, field: str) -> Dict[str, Any]:
        entry: Dict[str, Any] = {"field": field, "direction": "desc" if item.descending else "asc"}
        if item.nulls != "default":
            entry["nulls"] = item.nulls or ("first" if item.descending else "last")
        return entry

    def item_field(self, item: _Item) -> str:
        """How an order entry names ``item``: its alias, else (or when a native query reads the alias as a field) its
        native text."""
        dataset = self.source.dataset
        misread = dataset is not None and item.alias is not None and any(
            f.casefold() == item.alias.casefold() for f in dataset.fields)
        return item.alias if item.alias is not None and not misread else text_of(item.tree)

    def order_key(self, expr: SqlExpr) -> str:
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
        bound, _use = self.bind(expr, _ORDER_BY)
        chosen = next((i for i in self.items if i.kind in ("value", "aggregate") and i.tree == bound), None)
        return self.item_field(chosen) if chosen is not None else text_of(bound)

    # ---- native entries ------------------------------------------------------------
    def add_entry(self, native: _Native, item: _Item) -> None:
        """``item``'s native entry: a dimension, a time dimension or a metric, with its alias and metadata."""
        tree = item.tree
        if item.kind == "aggregate":
            kind, listed, entry = "metric", "metrics", {"metric": text_of(tree)}
        elif isinstance(tree, DateTrunc):
            kind, listed = "time dimension", "time_dimensions"
            entry = {"field": text_of(tree.value), "granularity": tree.unit}
        else:
            kind, listed, entry = "dimension", "dimensions", {"field": text_of(tree)}
        entries: List[Dict[str, Any]] = getattr(native, listed)
        identity = dict(entry)
        if item.alias is not None:
            entry["alias"] = item.alias
        entry.update(read_options(item.options, keys=ITEM_KEYS[kind], owner=f"the {kind} {item.text}"))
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
        item.entry, item.index = listed, len(entries)
        entries.append(entry)

    def stage_names(self, native: _Native, *, extra: Optional[Tuple[str, Dict[str, Any]]] = None) -> set[str]:
        """The casefolded stage column names of ``native``'s entries, plus ``extra`` (its list and entry)."""
        lists = {"dimensions": list(native.dimensions), "time_dimensions": list(native.time_dimensions),
                 "metrics": list(native.metrics)}
        if extra is not None:
            lists[extra[0]].append(extra[1])
        if not any(lists.values()):
            return set()
        return {n.casefold() for n in self.owner.resolver.stage_columns({"population": native.population, **lists})}

    def native(self, filters: List[Any], *, distinct: bool = True) -> _Native:
        return _Native(population=self.source.population, filters=[text_of(f) for f in filters], distinct=distinct)

    # ---- lowering ------------------------------------------------------------------
    def aggregated(self, *, keys: List[Any], explicit: bool, filters: List[Any]) -> Tuple[Optional[_Native], Any]:
        if any(i.kind == "measure" for i in self.items):
            raise UnsupportedSlayerSqlError(construct="TO MEASURE", reason="a measure defined in a grouped query")
        keys = self.grouping_keys(keys, explicit=explicit)
        native = self.native(filters)
        for item in self.items:
            self.add_entry(native, item)
        hidden = [k for k in keys if not any(i.kind == "value" and i.tree == k for i in self.items)]
        for key in hidden:
            self.add_entry(native, _Item(name=text_of(key), text=text_of(key), tree=key, kind="value"))
        if hidden and self.select.distinct:
            native.extensions = self.extensions
            stage = self.owner.stage(native, name=None)
            columns = self.owner.resolver.stage_columns(native.dump(stage))
            outer = _Native(population=stage)
            for item in self.items:
                field = DottedRef(parts=(stage, columns[native.position(item)]))
                self.add_entry(outer, _Item(name=item.name, text=item.text, alias=item.alias, tree=field,
                                            kind="value"))
                item.tree, item.entry, item.index = field, "dimensions", len(outer.dimensions) - 1
            self.extensions = []
            native = outer
        return self.finish(native)

    def grouping_keys(self, keys: List[Any], *, explicit: bool) -> List[Any]:
        """``keys`` plus each ungrouped value item (``slayer`` only); a field read outside an aggregate must be a key."""
        keys = list(keys)
        for item in self.items:
            if self.ungrouped_value(item, keys=keys, explicit=explicit):
                self.owner.reading(item.text, _SELECT, "a select item outside GROUP BY is a grouping key only under "
                                                       "the slayer conformance", _GROUP_HINT)
                keys.append(item.tree)
        return keys

    def ungrouped_value(self, item: _Item, *, keys: List[Any], explicit: bool) -> bool:
        """Whether value ``item`` becomes a grouping key; settles a constant or an ungrouped per-partition aggregate
        as one value per group, and checks an aggregate reads no field outside it but a key."""
        grouped = any(k == item.tree for k in keys)
        if item.kind == "value" and ((not item.fields and not grouped)
                                     or (item.partitioned and id(item) not in self.named_keys)):
            item.kind = "aggregate"
        if item.kind == "aggregate":
            loose = next((w for w, tree in item.fields if not any(k == tree for k in keys)), None)
            if loose is not None:
                self.owner.reading(loose, _SELECT, "a field outside an aggregate must be a grouping key", _GROUP_HINT)
            return False
        if item.kind != "value" or grouped:
            return False
        return not (explicit and all(any(k == tree for k in keys) for _, tree in item.fields))

    def rows(self, *, filters: List[Any]) -> Tuple[Optional[_Native], Any]:
        measures = [i for i in self.items if i.kind == "measure"]
        limited = self.query.limit is not None or self.query.offset is not None
        windowed = any(i.window for i in self.items)
        if self.select.distinct and measures:
            raise MeasureTypeError(construct="DISTINCT", clause=_SELECT,
                                   reason=f"DISTINCT over the unevaluated measure {measures[0].name!r}",
                                   hint=f"Evaluate it first: AGG({measures[0].name}) with GROUP BY")
        if self.top or self.select.distinct or (self.stage_name is not None and not measures):
            native = self.native(filters, distinct=self.select.distinct)
            for item in self.items:
                self.add_entry(native, item)
            return self.finish(native)
        if limited or windowed:
            return None, self.raw_stage(filters=filters)
        if self.query.settings is not None or self.extensions:
            raise UnsupportedSlayerSqlError(construct="WITH", reason="settings or EXTEND on a query carrying a measure")
        columns = [Column(name=i.name, value=i.tree) if i.kind != "measure" else Column(name=i.name, measure=i.measure)
                   for i in self.items]
        return None, self.source.model_copy(update={"columns": columns, "native": [], "filters": filters,
                                                    "qualifiers": [], "hidden": [], "composed": True})

    def finish(self, native: _Native) -> Tuple[Optional[_Native], Any]:
        """The query at the top; a stage of its fields otherwise."""
        if self.top or self.stage_name is not None or self.query.limit is not None or self.query.offset is not None:
            native.order = native.order or self.order()
        native.limit, native.offset = self.query.limit, self.query.offset
        native.extensions = native.extensions or self.extensions
        native.settings = self.settings
        if self.top:
            return native, [OutputColumn(name=i.name, position=native.position(i), metric=i.kind == "aggregate")
                            for i in self.items]
        stage = self.owner.stage(native, name=self.stage_name)
        names = self.owner.resolver.stage_columns(native.dump(stage))
        own = [Column(name=n, value=DottedRef(parts=(stage, n))) for n in names]
        if self.native_names:
            return None, Source(population=stage, columns=own)
        columns = [Column(name=i.name, value=DottedRef(parts=(stage, names[native.position(i)]))) for i in self.items]
        return None, Source(population=stage, columns=columns, native=own)

    def raw_stage(self, *, filters: List[Any]) -> Source:
        """Rows limited or windowed: a stage of the fields, each measure re-defined over its rows."""
        native = self.native(filters, distinct=False)
        for item in self.items:
            if item.measure is None:
                self.add_entry(native, item)
        definitions = {id(i): self.definition_or_refusal(i.measure) for i in self.items if i.measure is not None}
        read = self.projected_reads(native, trees=[d for d in definitions.values() if not isinstance(d, Exception)])
        native.order = self.order()
        native.limit, native.offset = self.query.limit, self.query.offset
        native.extensions = self.extensions
        stage = self.owner.stage(native, name=self.stage_name)
        names = self.owner.resolver.stage_columns(native.dump(stage))

        def onto(ref: Ref | DottedRef) -> Any:
            position = read.get(ref.parts) if isinstance(ref, DottedRef) else None
            return DottedRef(parts=(stage, names[position])) if position is not None else ref

        columns = []
        for item in self.items:
            definition = definitions.get(id(item))
            if item.measure is None:
                columns.append(Column(name=item.name, value=DottedRef(parts=(stage, names[native.position(item)]))))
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

    def projected_reads(self, native: _Native, *, trees: List[Any]) -> Dict[Tuple[str, ...], int]:
        """The stage position of each population column ``trees`` read, projecting the ones no item does."""
        population = self.source.population
        read: Dict[Tuple[str, ...], int] = {
            i.tree.parts: native.position(i) for i in reversed(self.items)
            if i.measure is None and isinstance(i.tree, DottedRef) and not i.tree.evaluated
            and i.tree.parts[0] == population
        }
        for node in (n for tree in trees for n in walk_parsed(tree)):
            if isinstance(node, DottedRef) and len(node.parts) == 2 and node.parts[0] == population and node.parts not in read:
                projected = _Item(name=node.parts[1], text=text_of(node), tree=node, kind="value")
                self.add_entry(native, projected)
                read[node.parts] = native.position(projected)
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
    def native_query(self) -> _Native:
        """The query read as a native query reads it: every expression as written, the relation as the population."""
        carried = next((c for c in self.source.columns if c.measure is not None), None)
        if carried is not None and self.source.composed:
            raise MeasureTypeError(construct=carried.name, clause=_SELECT,
                                   reason="a measure carried through a CTE has no native name under native_names",
                                   hint=f"Evaluate it inside the CTE, e.g. AGG({carried.name})")
        metrics = self.source.dataset.model_metrics if self.source.dataset is not None else []
        self.items = [self.native_item(item, model_metrics=metrics) for item in self.select.items]
        self.name_items()
        group = self.select.group_by
        if group is not None:
            keys = {id(self.native_key(e)) for e in group.items}
            for item in self.items:
                grouped = id(item) in keys or (group.all and item.kind == "value")
                item.kind = "value" if grouped else "aggregate"
        conditions = [c for e in (self.select.where, self.select.having) if e is not None for c in _conjuncts(e, e.tree)]
        native = self.native([*self.source.filters, *conditions], distinct=self.select.distinct)
        for item in self.items:
            self.add_entry(native, item)
        native.order = [self.order_item(o, field=self.native_order_key(o.expr)) for o in self.query.order_by]
        return native

    def native_item(self, item: SelectItem, *, model_metrics: Sequence[str]) -> _Item:
        """A select item as written; a metric when its syntax aggregates (``GROUP BY`` settles it)."""
        if item.expr is None or item.to_measure:
            raise UnsupportedSlayerSqlError(construct="*" if item.expr is None else "TO MEASURE",
                                            reason="a star or TO MEASURE under native_names")
        if item.options is not None:
            self.owner.extension_reading(_WITH_OPTIONS, _SELECT)
        alias = item.alias.name if item.alias is not None else None
        aggregate = looks_aggregate(item.expr.tree, model_metrics=model_metrics)
        return _Item(name=alias or self.default_name(item.expr), text=item.expr.text, alias=alias,
                     tree=item.expr.tree, kind="aggregate" if aggregate else "value", options=item.options)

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
        return text_of(expr.tree)
