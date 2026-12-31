"""Binding one expression of a statement: each name to its column, each measure to its definition, in native terms."""

from __future__ import annotations

from typing import Any, Awaitable, Callable, Dict, List, Optional, Sequence, Tuple

from pydantic import BaseModel, ConfigDict

from slayer.core.enums import DataType
from slayer.core.errors import MeasureTypeError, MisplacedConstructError, SlayerSqlColumnError, UnknownFunctionError, UnsupportedSlayerSqlError
from slayer.core.spine_names import TIME_SPINE_DATASET, TIME_SPINE_FIELD
from slayer.core.syntax import (
    SUBQUERY_NODES, AggCall, AggOf, DateTrunc, DottedRef, FillKey, Literal, NamedArg, PerKey, Ref, RelativeGrain, SqlName,
    StarSource, TransformCall, WindowCall, canonical_metric_text, column_ref, map_refs, unreadable_unit, walk_parsed,
    wildcard_ref,
)
from slayer.lang.per import EXCLUDING, PER, WITH_FILL, metric_definition, with_grain
from slayer.lang.refusals import refuse_correlation
from slayer.lang.scope import (
    Column, Datasets, Measure, OuterScope, Resolved, Source, field_member, qualifier_of, reference_names, refuse_hidden,
    resolve, resolve_outer, resolve_path, same_name, unknown_column, written_name,
)

#: ``(construct, clause, reason, hint)`` of a form only the ``slayer`` conformance reads.
Reading = Callable[[str, str, str, Optional[str]], None]
_GROUP_BY = "GROUP BY"
_WHERE = "WHERE"
_HAVING = "HAVING"
_NESTED = "an aggregate over aggregates is read only under the slayer conformance"
_EXTENSION = "a SLayer SQL extension is read only under the slayer conformance"
_PATH_READING = "a relationship path is read only under the slayer conformance"
_SLAYER_READ = "is read only under the slayer conformance"
#: The member of a list field naming its elements.
_ELEMENTS = "value"
#: Calls that aggregate nothing of their own.
_NOT_AGGREGATIONS = frozenset({"METRIC", "GROUPING"})


class Use(BaseModel):
    """What binding found in an expression: an aggregate outside any window, a window, an aggregate per partition (a
    per-row value), the field values read outside aggregates (written text, native tree), the bare measures evaluated
    and the enclosing queries' columns read."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    aggregate: bool = False
    window: bool = False
    partitioned: bool = False
    fields: List[Tuple[str, Any]] = []
    measures: List[str] = []
    outer: List[str] = []


class OuterRef(BaseModel):
    """A column of the enclosing query, read by a subquery: its native ``value`` there."""

    model_config = ConfigDict(arbitrary_types_allowed=True, frozen=True)

    value: Any
    written: str


class GroupingCall(BaseModel):
    """``GROUPING(…)`` bound: its arguments, settled to an integer once the grouping keys are known."""

    model_config = ConfigDict(arbitrary_types_allowed=True, frozen=True)

    args: Tuple[Any, ...]
    text: str


#: Lowers a subquery node met while binding: ``(node, binder, use)`` → its native tree.
SubqueryHook = Callable[[Any, "Binder", Use], Awaitable[Any]]
#: Whether dotted reference parts name a dataset metric, as a native query reads them.
MetricHook = Callable[[Tuple[str, ...]], Awaitable[bool]]
#: A ``WITH FILL FROM (query)``'s subquery node → the native reference to its one column's values.
FillHook = Callable[[Any], Awaitable[Any]]
#: Raises the unplaced unknown-function error when no callable has the name.
CallHook = Callable[[str], Awaitable[None]]
#: Refuses a ``date_trunc`` unit that names no granularity: ``(unit, call as written)``.
UnitHook = Callable[[str, str], Awaitable[None]]


def text_of(node: Any) -> str:
    return canonical_metric_text(node)


def _agg_text(node: Any) -> str:
    """``node`` as written, an ``AGG`` call included."""
    return f"AGG({_agg_text(node.argument)})" if isinstance(node, AggOf) else text_of(node)


def measure_hint(argument: Any) -> str:
    """``argument`` with each reference evaluated: how ``AGG`` of an expression over measures is written."""
    return text_of(map_refs(argument, lambda ref: ref.model_copy(update={"evaluated": True})))


def _rebuilt(*, heads: Tuple[str, ...], names: Sequence[SqlName], evaluated: bool = False) -> DottedRef:
    """``heads`` (unquoted) then ``names``, each name's quoted flag kept."""
    flags = (*(False,) * len(heads), *(n.quoted for n in names))
    return DottedRef(parts=(*heads, *(n.name for n in names)), quoted=any(flags), quoted_parts=flags,
                     evaluated=evaluated)


def _call(node: Any, name: str) -> bool:
    return isinstance(node, AggCall) and node.agg.upper() == name


def _inner(definition: Any) -> Any:
    """A measure's definition read inside an aggregate: a dataset metric as the native ``<aggregate>(<metric>)`` reads
    it, any other definition as the nested aggregate it is."""
    if isinstance(definition, (Ref, DottedRef)) and definition.evaluated:
        return definition.model_copy(update={"evaluated": False})
    return definition


def aggregate_expression(node: Any) -> bool:
    """Whether ``node`` is an aggregate expression: an aggregation call, or scalar operators over such calls."""
    calls, loose = _aggregate_parts(node)
    return calls and not loose


def _aggregate_parts(node: Any) -> Tuple[bool, bool]:
    """Whether ``node`` holds an aggregation call, and whether it holds anything else read per row."""
    if isinstance(node, AggCall):
        return node.agg.upper() not in _NOT_AGGREGATIONS, node.agg.upper() in _NOT_AGGREGATIONS
    if isinstance(node, (Ref, DottedRef, AggOf, WindowCall, TransformCall, *SUBQUERY_NODES)):
        return False, True
    if isinstance(node, (tuple, list)):
        children = node
    elif isinstance(node, BaseModel):
        children = [getattr(node, f) for f in type(node).model_fields]
    else:
        children = []
    calls = loose = False
    for child in children:
        c, n = _aggregate_parts(child)
        calls, loose = calls or c, loose or n
    return calls, loose


def partitioned(node: AggCall) -> bool:
    """Whether ``node`` aggregates per partition (``partition_by=``): a per-row value."""
    named = [*(name for name, _ in node.kwargs), *(a.name for a in node.args if isinstance(a, NamedArg))]
    return "partition_by" in named


class Binder:
    """Binds expressions against one relation, the enclosing queries' relations ``outer`` behind it; ``reading`` notes
    a form only the ``slayer`` conformance accepts, ``subqueries`` lowers each subquery node, a row value ``IN`` is
    accepted only as ``conjunct``, a top-level condition of ``WHERE`` or ``HAVING``, ``aliases`` maps each select
    alias a bare name may read natively to whether its item aggregates, and ``calls`` refuses an unknown call name."""

    def __init__(self, source: Source, *, clause: str, reading: Reading, outer: Optional[OuterScope] = None,
                 subqueries: Optional[SubqueryHook] = None, conjunct: Any = None,
                 aliases: Optional[Dict[str, Tuple[str, bool]]] = None, metrics: Optional[MetricHook] = None,
                 fills: Optional[FillHook] = None, strings: Optional[Callable[[str], None]] = None,
                 strict: bool = False, calls: Optional[CallHook] = None, element: str = "e") -> None:
        self.source = source
        #: Each select alias of the query with its expression as written.
        self.items: Sequence[Tuple[SqlName, str]] = ()
        #: Refuses a ``date_trunc`` unit naming no granularity, when set.
        self.units: Optional[UnitHook] = None
        #: Set by its owner: reads the datasets a path of a joined relation is headed by.
        self.datasets: Optional[Datasets] = None
        #: A list's element in a fix.
        self.element = element
        #: Under the ``ossie`` conformance.
        self.strict = strict
        self.clause = clause
        self.reading = reading
        self.outer = outer
        self.subqueries = subqueries
        self.conjunct = conjunct
        self.aliases = aliases or {}
        self.metrics = metrics
        self.fills = fills
        self.calls = calls
        #: Handed each string literal's text as written.
        self.strings = strings
        #: The ordinary aggregate whose arguments are being bound, as written.
        self.aggregate: Optional[str] = None
        #: Inside a ``PER``'s expression: each measure there is written out as its aggregates.
        self.per = 0

    async def bind(self, node: Any, use: Use) -> Any:
        return await self._node(node, use=use, enclosing=None, window=False)

    async def _node(self, node: Any, *, use: Use, enclosing: Optional[str], window: bool) -> Any:
        if isinstance(node, SUBQUERY_NODES):
            return await self._subquery(node, use=use)
        if isinstance(node, AggOf) or _call(node, "METRIC") or _call(node, "GROUPING"):
            return await self._measure_form(node, use=use, enclosing=enclosing, window=window)
        if isinstance(node, (Ref, DottedRef)):
            return await self._reference(node, use=use, enclosing=enclosing, window=window)
        if isinstance(node, (AggCall, TransformCall, WindowCall)):
            return await self._call(node, use=use, enclosing=enclosing, window=window)
        if isinstance(node, Literal) and isinstance(node.value, str):
            if self.strings is not None:
                self.strings(node.value)
            # Native text binds ``{name}`` in strings; a statement's string is verbatim.
            return node.model_copy(update={"value": node.value.replace("{", "{{").replace("}", "}}")})
        if isinstance(node, DateTrunc) and self.units is not None and unreadable_unit(node.unit):
            await self.units(node.unit, text_of(node))
        return await self._children(node, use=use, enclosing=enclosing, window=window)

    async def _measure_form(self, node: Any, *, use: Use, enclosing: Optional[str], window: bool) -> Any:
        """``GROUPING(…)``, or the refusal of ``METRIC`` out of place or ``AGG`` of anything but a measure."""
        if _call(node, "GROUPING"):
            return await self._grouping(node, use=use)
        if _call(node, "METRIC"):
            raise MeasureTypeError(construct=text_of(node), clause=self.clause,
                                   reason="METRIC defines a measure as a whole select item of a subquery",
                                   hint="Write METRIC(<aggregate>) AS name as a select item of a subquery")
        metric = next((n for n in _walk(node.argument) if _call(n, "METRIC")), None)
        if metric is not None:
            await self._node(metric, use=use, enclosing=enclosing, window=window)
        if aggregate_expression(node.argument):
            return await self._aggregate_measure(node, use=use, enclosing=enclosing, window=window)
        raise MeasureTypeError(construct=_agg_text(node.argument), clause=self.clause, reason="AGG takes one measure",
                               hint=f"Write {measure_hint(node.argument)}")

    async def _aggregate_measure(self, node: AggOf, *, use: Use, enclosing: Optional[str], window: bool) -> Any:
        """``AGG(<aggregate expression>)``, under ``slayer``: the measure it defines on the relations it reads, which a
        native aggregation over them is (lang/measures)."""
        if self.strict:
            raise MeasureTypeError(construct=text_of(node.argument), clause=self.clause,
                                   reason=f"AGG of an aggregate expression {_SLAYER_READ}",
                                   hint="Define it with METRIC(<aggregate>) AS name in a subquery on the relation it "
                                        "reads, and read it with AGG(name)")
        return await self._node(node.argument, use=use, enclosing=enclosing, window=window)

    async def _call(self, node: Any, *, use: Use, enclosing: Optional[str], window: bool) -> Any:
        """An aggregate, transform or window call and its arguments."""
        if isinstance(node, AggCall):
            await self.known_call(node)
            if node.per:
                return await self._per(node, use=use, enclosing=enclosing, window=window)
            if partitioned(node):
                use.partitioned = True
                return await self._children(node, use=use, enclosing=node.agg, window=True)
            if enclosing is not None and not window:
                self.nested(enclosing)
            if not window:
                use.aggregate = True
            outer, self.aggregate = self.aggregate, text_of(node)
            try:
                return self._counted(await self._children(node, use=use, enclosing=node.agg, window=window))
            finally:
                self.aggregate = outer
        if isinstance(node, TransformCall):
            return await self._transform(node, use=use, window=window)
        use.window = True
        return await self._window(node, use=use, enclosing=enclosing)

    async def _per(self, node: AggCall, *, use: Use, enclosing: Optional[str], window: bool) -> Any:
        """``<aggregate>(<expr> PER (<key>, …))``: each aggregate of ``<expr>`` grouped by the context grain plus the
        keys."""
        filled = any(k.fill for k in node.per)
        self.reading(WITH_FILL if filled else PER, self.clause, _EXTENSION, None)
        bound_keys = []
        for key in node.per:
            bound_keys.append(await self._per_key(key))
        keys = tuple(bound_keys)
        self.per += 1
        try:
            bound = await self._call(node.model_copy(update={"per": ()}), use=use, enclosing=enclosing, window=window)
        finally:
            self.per -= 1
        source, held = with_grain(bound.source, RelativeGrain(op="plus", keys=keys))
        if not held:
            raise MeasureTypeError(construct=f"{PER} in {text_of(node)}", clause=self.clause,
                                   reason=f"{PER} groups the aggregates of its expression, and it holds none",
                                   hint=f"Aggregate inside it, e.g. AVG(SUM(x) {PER} (k))")
        return bound.model_copy(update={"source": source})

    async def _per_key(self, key: PerKey) -> Any:
        """A ``PER`` key bound as a grouping key; a filled one as its native ``fill(k, V)``."""
        inner = Use()
        bound = await self._node(key.key, use=inner, enclosing=None, window=False)
        written = text_of(key.key)
        if inner.aggregate:
            raise MeasureTypeError(construct=f"{PER} ({written})", clause=self.clause,
                                   reason=f"a {PER} key is a grouping key, and an aggregate is none",
                                   hint="Group by fields")
        if inner.outer:
            refuse_correlation(written, f"a correlated {PER} key")
        if not key.fill:
            return bound
        if key.values is not None and not isinstance(key.values, SUBQUERY_NODES):
            field_use = Use()
            values = await self._node(key.values, use=field_use, enclosing=None, window=False)
            if field_use.aggregate or field_use.outer or not isinstance(values, (Ref, DottedRef)):
                raise MeasureTypeError(construct=f"{written} {WITH_FILL} FROM {text_of(key.values)}", clause=self.clause,
                                       reason="a fill field is a column the statement reads",
                                       hint=f"Write {WITH_FILL} FROM (<query>) for any other values")
            return FillKey(key=bound, values=values)
        if key.values is not None:
            if self.fills is None:
                raise UnsupportedSlayerSqlError(construct=f"{written} {WITH_FILL} FROM", reason=f"a fill in {self.clause}")
            return FillKey(key=bound, values=await self.fills(key.values))
        field = bound.value if isinstance(bound, DateTrunc) else bound
        if field == column_ref(TIME_SPINE_DATASET, name=TIME_SPINE_FIELD):
            return bound  # a spine bucket: natively filled within the spine's bounds
        if any(isinstance(n, DottedRef) and not n.evaluated for n in walk_parsed(bound)):
            return FillKey(key=bound)
        raise MeasureTypeError(construct=f"{written} {WITH_FILL}", clause=self.clause,
                               reason=f"{WITH_FILL} without FROM fills a key from its own values, and {written} reads "
                                      "no column",
                               hint=f"Write {written} {WITH_FILL} FROM (<query>)")

    def _inside(self, measure: Optional[Measure], definition: Any) -> Any:
        """A measure read inside an aggregate; inside ``PER``, a dataset metric written out as its aggregates."""
        if self.per and measure is not None and measure.dataset is not None and isinstance(definition, DottedRef) \
                and definition.evaluated:
            return metric_definition(definition, dataset=measure.dataset, clause=self.clause)
        return _inner(definition)

    async def known_call(self, node: AggCall) -> None:
        """Refuse a call no callable names, placed at this clause, before any check of it; ``UNNEST`` naming none as a
        ``FROM`` item."""
        unnest = node.agg.casefold() == "unnest"
        if self.calls is not None:
            try:
                await self.calls(node.agg)
                return
            except UnknownFunctionError as unknown:
                if not unnest:
                    raise unknown.placed(self.clause) from None
        if unnest:
            argument = ", ".join(text_of(a) for a in (node.source, *node.args) if a is not None)
            raise MisplacedConstructError(construct=f"UNNEST({argument})", clause=self.clause,
                                          reason="UNNEST is a FROM item, not a function",
                                          hint=f"Add CROSS JOIN UNNEST({argument}) AS {self.element} to FROM and read "
                                          f"{self.element}")

    def nested(self, enclosing: str) -> None:
        """An aggregate over aggregates: the native nested aggregation, under ``slayer`` only."""
        self.reading(self.aggregate or enclosing, self.clause, _NESTED, None)

    def _counted(self, node: AggCall) -> AggCall:
        """SQL's ``COUNT(*)`` counts the relation's rows: natively, those of the population it names."""
        population = self.source.population
        if isinstance(node.source, StarSource) and isinstance(population, str) and not self.source.joined:
            return node.model_copy(update={"source": DottedRef(parts=(population, "*"))})
        return node

    async def _window(self, node: WindowCall, *, use: Use, enclosing: Optional[str]) -> Any:
        """``function OVER (…)``: an aggregate as the window function aggregates the rows it frames, so it is no group
        aggregate; its arguments, partition keys and order keys bind as plain expressions."""
        if node.excluding:
            self.reading(EXCLUDING, self.clause, _EXTENSION, None)
        inner = Use()
        function = node.function
        if isinstance(function, AggCall):
            await self.known_call(function)
            function = await self._children(function, use=inner, enclosing=enclosing, window=False)
        else:
            function = await self._node(function, use=inner, enclosing=enclosing, window=False)
        partition, order = [], []
        for key in node.partition:
            partition.append(await self._partition_key(key, use=inner, enclosing=enclosing))
        for item in node.order:
            value = await self._node(item.value, use=inner, enclosing=enclosing, window=False)
            order.append(item.model_copy(update={"value": value}))
        _merge(use, inner)
        if node.excluding:
            if not inner.aggregate:
                raise MeasureTypeError(construct=EXCLUDING, clause=self.clause,
                                       reason="EXCLUDING leaves keys out of the grain of a window over aggregates; a "
                                              "row-level window has none", hint="Write PARTITION BY <keys>")
            partition = [RelativeGrain(op="except", keys=tuple(partition))]
        return node.model_copy(update={"function": function, "partition": tuple(partition), "order": tuple(order),
                                       "excluding": False})

    async def _partition_key(self, key: Any, *, use: Use, enclosing: Optional[str]) -> Any:
        """A window's partition key; a select alias naming no column is refused with its expression to write."""
        try:
            return await self._node(key, use=use, enclosing=enclosing, window=False)
        except SlayerSqlColumnError as unknown:
            name = reference_names(key)[0] if isinstance(key, Ref) else None
            written = next((text for alias, text in self.items if name is not None and same_name(name, alias.name)), None)
            if written is None:
                raise
            raise SlayerSqlColumnError(
                name=unknown.name, candidates=unknown.candidates,
                reason=f"{unknown.name!r} is a select alias, which a window's PARTITION BY does not read",
                suggestion=f"Write its expression in its place: {written}.") from None

    async def _transform(self, node: TransformCall, *, use: Use, window: bool) -> Any:
        """A transform aggregates, save over per-partition aggregates only: then it is a per-row value too."""
        inner = Use()
        bound = await self._children(node, use=inner, enclosing=None, window=window)
        _merge(use, inner)
        use.aggregate = use.aggregate or not inner.partitioned
        return bound

    async def _children(self, node: Any, *, use: Use, enclosing: Optional[str], window: bool) -> Any:
        if isinstance(node, (tuple, list)):
            return type(node)([await self._children(n, use=use, enclosing=enclosing, window=window) for n in node])
        if not isinstance(node, BaseModel):
            return node
        update = {
            f: await self._value(getattr(node, f), use=use, enclosing=enclosing, window=window)
            for f in type(node).model_fields if f != "written_args"
        }
        return node.model_copy(update=update)

    async def _value(self, value: Any, *, use: Use, enclosing: Optional[str], window: bool) -> Any:
        if isinstance(value, (tuple, list)):
            return type(value)([await self._value(v, use=use, enclosing=enclosing, window=window) for v in value])
        if isinstance(value, BaseModel):
            return await self._node(value, use=use, enclosing=enclosing, window=window)
        return value

    @property
    def top_level(self) -> Any:
        """The node that is a non-negated top-level condition of ``WHERE`` or ``HAVING``, if any."""
        return self.conjunct if self.clause in (_WHERE, _HAVING) else None

    async def _subquery(self, node: Any, *, use: Use) -> Any:
        if self.subqueries is None:
            raise UnsupportedSlayerSqlError(construct=text_of(node), reason=f"a subquery in {self.clause}")
        return await self.subqueries(node, self, use)

    async def _grouping(self, node: AggCall, *, use: Use) -> Any:
        if node.kwargs or node.filter is not None:
            raise MeasureTypeError(construct=text_of(node), clause=self.clause, reason="GROUPING takes grouping keys",
                                   hint="Write GROUPING(key, …)")
        args = [await self._node(a, use=Use(), enclosing=None, window=False) for a in (node.source, *node.args)]
        use.aggregate = True
        return GroupingCall(args=tuple(args), text=text_of(node))

    async def _reference(self, node: Ref | DottedRef, *, use: Use, enclosing: Optional[str], window: bool) -> Any:
        written = text_of(node.model_copy(update={"evaluated": False}))
        if wildcard_ref(node):
            return self._row(node)
        if self.source.population is None and not self.source.joined:
            return await self._native(node, written=written, use=use, enclosing=enclosing, window=window)
        found = resolve(self.source, node, outer=None if node.evaluated else self.outer)
        if found.depth:
            assert found.column is not None
            return self._outer(found.column, depth=found.depth, written=written, use=use)
        if found.native:
            self.reading(written, self.clause, "a stage column by its native name is read only under the slayer "
                                               "conformance", None)
        column = found.column
        if column is None:
            return await self._unbound(node, found, written=written, use=use, enclosing=enclosing, window=window)
        if node.evaluated:
            return self._evaluated(column, written=written, use=use, enclosing=enclosing, window=window)
        if column.measure is not None:
            return self._bare_measure(column.measure.evaluated(), written=written, use=use, enclosing=enclosing,
                                      window=window, measure=column.measure)
        if enclosing is None or window:
            use.fields.append((written, column.value))
        return column.value

    async def _unbound(self, node: Ref | DottedRef, found: Resolved, *, written: str, use: Use,
                       enclosing: Optional[str], window: bool) -> Any:
        """A reference the relation does not bind: an enclosing query's, a native read, a path beyond a joined alias
        or headed by a dataset a joined relation reaches, else what ``_unresolved`` reads it as."""
        if not node.evaluated:
            hit = resolve_outer(self.outer, node)
            if hit is not None:
                return self._outer(hit[0], depth=hit[1], written=written, use=use)
        if self._reached(found):
            return await self._native(self._through_composite(node, rest=found.rest), written=written, use=use,
                                      enclosing=enclosing, window=window)
        path = self._relationship_path(found.rest) if node.evaluated and found.qualified else None
        if path is not None:
            self.reading(written, self.clause, _PATH_READING, None)
            return await self._native(path, written=written, use=use, enclosing=enclosing, window=window)
        if node.evaluated:
            return self._evaluated(None, written=written, use=use, enclosing=enclosing, window=window,
                                   name=reference_names(node)[-1].name)
        if found.alias is not None:
            member = field_member(source=self.source, names=reference_names(node), element=self.element, lists=False)
            if member is not None:
                raise member
            return self._joined_path(alias=found.alias, rest=found.rest, written=written, use=use, enclosing=enclosing)
        if self.source.joined and self.datasets is not None and len(found.rest) > 1:
            return await self._headed(node, qualified=found.qualified, datasets=self.datasets, written=written,
                                      use=use, enclosing=enclosing)
        return self._unresolved(node, rest=found.rest, qualified=found.qualified, written=written, use=use,
                                enclosing=enclosing)

    async def _headed(self, node: Ref | DottedRef, *, qualified: bool, datasets: Datasets, written: str, use: Use,
                      enclosing: Optional[str]) -> Any:
        """On a joined source, ``<list>.value``, else a path headed by a dataset one joined relation reaches: the same
        path from that relation's alias."""
        elements = None if qualified else self._list_elements(reference_names(node), written=written, use=use,
                                                              enclosing=enclosing)
        if elements is not None:
            return elements
        dataset = self.source.dataset
        also = [*self.aliases, *(dataset.model_metrics if dataset is not None else [])]
        path = await resolve_path(source=self.source, names=reference_names(node), datasets=datasets,
                                  element=self.element, also=also)
        assert path.relation is not None and path.relation.alias is not None
        return self._joined_path(alias=path.relation.alias, rest=path.rest, written=written, use=use,
                                 enclosing=enclosing)

    @staticmethod
    def _outer(column: Column, *, depth: int, written: str, use: Use) -> OuterRef:
        if depth > 1:
            refuse_correlation(written, "a reference to a query more than one level out", depth=depth)
        if column.measure is not None:
            refuse_correlation(written, "a correlation on a measure of the enclosing query", depth=depth)
        use.outer.append(written)
        return OuterRef(value=column.value, written=written)

    def _evaluated(self, column: Optional[Column], *, written: str, use: Use, enclosing: Optional[str],
                   window: bool, name: Optional[str] = None) -> Any:
        """``AGG(<written>)``: the measure's definition; ``name`` is the last segment of a ``written`` naming none."""
        if column is None:
            raise self.unknown(written, name=name)
        if column.measure is None:
            raise MeasureTypeError(construct=written, clause=self.clause, reason="AGG takes a measure, not a field",
                                   hint=f"Aggregate the field instead, e.g. SUM({written})")
        if enclosing is not None and not window:
            self.nested(enclosing)
            return self._inside(column.measure, column.measure.evaluated())
        if not window:
            use.aggregate = True
        return column.measure.evaluated()

    def _bare_measure(self, definition: Any, *, written: str, use: Use, enclosing: Optional[str], window: bool,
                      measure: Optional[Measure] = None) -> Any:
        if self.clause == _GROUP_BY:
            raise MeasureTypeError(construct=written, clause=self.clause, reason="a measure is no grouping key",
                                   hint="Group by fields; evaluate the measure with AGG in the select list")
        if enclosing is not None and not window:
            self.reading(self.aggregate or f"{enclosing}({written})", self.clause,
                         "an ordinary aggregate over a measure is read only under the slayer conformance",
                         f"AGG({written})")
            return self._inside(measure, definition)
        hint = "HAVING" if self.clause == _WHERE else f"AGG({written})"
        self.reading(written, self.clause, "a bare measure is evaluated as AGG of it only under the slayer conformance",
                     hint)
        if not window:
            use.aggregate = True
        use.measures.append(written)
        return definition

    def _joined_path(self, *, alias: str, rest: Tuple[SqlName, ...], written: str, use: Use,
                     enclosing: Optional[str]) -> Any:
        """A relationship path beyond a joined relation's alias."""
        self.reading(written, self.clause, _PATH_READING, None)
        path = _rebuilt(heads=(alias,), names=rest)
        if enclosing is None:
            use.fields.append((written, path))
        return path

    def _relationship_path(self, rest: Tuple[SqlName, ...]) -> Optional[DottedRef]:
        """``AGG`` of a metric reached by a relationship path of the relation's dataset, as a native query reads it."""
        dataset = self.source.dataset
        if dataset is None or self.source.population != dataset.name or len(rest) < 2:
            return None
        head = next((n for n in dataset.paths if same_name(rest[0], n)), None)
        if head is None:
            return None
        return _rebuilt(heads=(dataset.name, head), names=rest[1:], evaluated=True)

    def _through_composite(self, node: Ref | DottedRef, *, rest: Tuple[SqlName, ...]) -> Ref | DottedRef:
        """``node`` spelled from the composite it is read from when its head names one of the composite's members or
        shared relationships, which a native query reaches only through it."""
        dataset = self.source.dataset
        if dataset is None or self.source.population != dataset.name or not isinstance(node, DottedRef):
            return node
        if not any(same_name(rest[0], n) for n in dataset.members):
            return node
        return node.model_copy(update={"parts": (dataset.name, *node.parts),
                                       "quoted_parts": (False, *node.quoted_parts) if node.quoted_parts else ()})

    def _reached(self, found: Resolved) -> bool:
        """An unqualified dotted name whose head a native query reaches from the relation."""
        rest = found.rest
        return not found.qualified and len(rest) > 1 and any(same_name(rest[0], n) for n in self.source.reachable)

    async def _native(self, node: Ref | DottedRef, *, written: str, use: Use, enclosing: Optional[str],
                      window: bool) -> Any:
        """``node`` as written, read as a native query reads it: a dataset metric outside an aggregate evaluated."""
        if self.source.population is not None:
            self.reading(written, self.clause, "a dataset reached from the relation is read only under the slayer "
                                               "conformance", None)
        if node.evaluated:
            if enclosing is not None and not window:
                self.nested(enclosing)
                return _inner(node)
            if not window:
                use.aggregate = True
        elif (enclosing is None or window) and isinstance(node, DottedRef) and self.metrics is not None \
                and await self.metrics(node.parts):
            return self._bare_measure(node, written=written, use=use, enclosing=enclosing, window=window)
        elif enclosing is None or window:
            use.fields.append((written, node))
        return node

    def _row(self, node: DottedRef) -> Any:
        """``<relation>.*``, a row of the relation or of a dataset reached from it."""
        names = reference_names(node)
        written = f"{written_name(names[:-1])}.*"
        self.reading(written, self.clause, "a row reference is read only under the slayer conformance", None)
        if self.source.population is None:
            return node
        qualifier = qualifier_of(self.source, names)
        dataset = self.source.dataset
        heads = [*self.source.reachable, *(dataset.fields if dataset is not None else [])]
        if qualifier is not None and (len(names) == len(qualifier) + 1
                                      or any(same_name(names[len(qualifier)], n) for n in heads)):
            return _rebuilt(heads=(self.source.population,), names=names[len(qualifier):])
        if qualifier is None:
            refuse_hidden(self.source, names, written=written)
        if qualifier is None and any(same_name(names[0], n) for n in self.source.reachable):
            return node
        raise self.unknown(written)

    def _alias(self, name: SqlName, *, written: str, use: Use, enclosing: Optional[str]) -> Optional[str]:
        """The native name of the select alias bare ``name`` reads, as a native query reads it; else ``None``."""
        found = next((held for alias, held in self.aliases.items() if same_name(name, alias)), None)
        if found is None:
            return None
        native, aggregate = found
        self.reading(written, self.clause, "a select alias is read here only under the slayer conformance", None)
        if aggregate and enclosing is None:
            use.aggregate = True
        return native

    def _field_path(self, name: SqlName, *, written: str) -> Optional[str]:
        """The relation's field ``name`` heads a path into, as a native query reads it (a list's elements)."""
        dataset = self.source.dataset
        listed = next((f for f in dataset.listed if same_name(name, f.name)), None) if dataset is not None else None
        if listed is not None and listed.datatype not in (None, DataType.ARRAY.value):
            return None
        field = next((f for f in dataset.fields if same_name(name, f)), None) if dataset is not None else None
        if field is not None:
            self.reading(written, self.clause, "a path into a field is read only under the slayer conformance", None)
        return field

    def _unresolved(self, node: Ref | DottedRef, *, rest: Tuple[SqlName, ...], qualified: bool, written: str,
                    use: Use, enclosing: Optional[str]) -> Any:
        native = self._alias(rest[0], written=written, use=use, enclosing=enclosing) if isinstance(node, Ref) else None
        if native is not None:
            return Ref(name=native)
        names = reference_names(node)
        elements = self._list_elements(() if qualified else names, written=written, use=use, enclosing=enclosing)
        if elements is not None:
            return elements
        dataset = self.source.dataset
        if dataset is None or self.source.population != dataset.name or not rest:
            raise self.unknown(written, name=rest[-1].name if rest else None, names=names)
        if len(rest) == 1:
            return self._scoped_metric(rest[0], written=written, use=use, enclosing=enclosing)
        head = next((n for n in dataset.paths if same_name(rest[0], n)), None)
        if head is None and qualified:
            head = self._field_path(rest[0], written=written)
        if head is None:
            raise self.unknown(written, name=rest[-1].name, names=names)
        self.reading(written, self.clause, _PATH_READING, None)
        path = _rebuilt(heads=(dataset.name, head), names=rest[1:])
        if enclosing is None:
            use.fields.append((written, path))
        return path

    def _scoped_metric(self, name: SqlName, *, written: str, use: Use, enclosing: Optional[str]) -> Ref:
        """The relation's model-scoped metric bare ``name`` reads, outside an aggregate."""
        dataset = self.source.dataset
        head = next((n for n in dataset.model_metrics if same_name(name, n)), None) if dataset is not None else None
        if head is None or enclosing is not None:
            raise self.unknown(written, name=name.name)
        self.reading(written, self.clause, "a model-scoped metric is read only under the slayer conformance", None)
        use.aggregate = True
        return Ref(name=head)

    def _list_elements(self, names: Tuple[SqlName, ...], *, written: str, use: Use,
                       enclosing: Optional[str]) -> Optional[DottedRef]:
        """``<list>.value``, the list an unqualified column of the relation: the native path to its elements, as the
        relation-qualified name reads it."""
        if len(names) != 2 or not same_name(names[1], _ELEMENTS) or any(same_name(names[0], a) for a in self.aliases):
            return None
        try:
            column = resolve(self.source, Ref(name=names[0].name, quoted=names[0].quoted)).column
        except SlayerSqlColumnError:
            return None
        if column is None or column.measure is not None or column.datatype != DataType.ARRAY.value:
            return None
        dataset = self.source.dataset
        if self.source.joined:
            reading = _PATH_READING if column.alias is not None else None
        else:
            owned = dataset is not None and self.source.population == dataset.name
            reading = "a path into a field is read only under the slayer conformance" if owned else None
        if reading is None or not isinstance(column.value, DottedRef):
            return None
        self.reading(written, self.clause, reading, None)
        path = DottedRef(parts=(*column.value.parts, _ELEMENTS))
        if enclosing is None:
            use.fields.append((written, path))
        return path

    def unknown(self, written: str, *, name: Optional[str] = None,
                names: Tuple[SqlName, ...] = ()) -> SlayerSqlColumnError:
        """``written`` naming nothing here: a member of the field ``names`` leads with, else guessed among the columns,
        the select aliases this clause reads and the relation's model-scoped metrics."""
        member = field_member(source=self.source, names=names, element=self.element)
        if member is not None:
            return member
        dataset = self.source.dataset
        also = [*self.aliases, *(dataset.model_metrics if dataset is not None else [])]
        return unknown_column(self.source, written, name=name, also=also)


def _merge(use: Use, inner: Use) -> None:
    use.aggregate = use.aggregate or inner.aggregate
    use.window = use.window or inner.window
    use.partitioned = use.partitioned or inner.partitioned
    use.fields += inner.fields
    use.measures += inner.measures
    use.outer += inner.outer


def _walk(node: Any) -> List[Any]:
    """Every node under ``node`` (itself included)."""
    out = [node]
    if isinstance(node, (tuple, list)):
        return [n for item in node for n in _walk(item)]
    if isinstance(node, BaseModel):
        for f in type(node).model_fields:
            out += _walk(getattr(node, f))
    return out
