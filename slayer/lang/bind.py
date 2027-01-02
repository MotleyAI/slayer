"""Binding one expression of a statement: each name to its column, each measure to its definition, in native terms."""

from __future__ import annotations

from typing import Any, Awaitable, Callable, Dict, List, Optional, Sequence, Tuple

from pydantic import BaseModel, ConfigDict

from slayer.core.direction import SORT_ITEMS
from slayer.core.enums import DataType
from slayer.core.keys import DATE_UNIT_ARGS
from slayer.core.errors import (
    MeasureTypeError, MisplacedConstructError, OssieL2RefusalError, SlayerSqlColumnError, UnknownFunctionError, UnknownReferenceError,
    UnresolvableDimensionRelationshipError, UnsupportedSlayerSqlError,
)
from slayer.core.names import is_regular_name
from slayer.core.spine_names import TIME_SPINE_DATASET, TIME_SPINE_FIELD
from slayer.core.syntax import (
    SUBQUERY_NODES, AggCall, AggOf, Cast, DateTrunc, DottedRef, FillKey, Literal, NamedArg, PerKey, Placeholder, Ref,
    RelativeGrain, ScalarCall, SqlName, StarSource, TransformCall, WindowCall, aggregation_reading, canonical_metric_text,
    column_ref, map_refs, unreadable_unit, walk_parsed, wildcard_ref,
)
from slayer.lang.per import EXCLUDING, PER, WITH_FILL, metric_definition, with_grain
from slayer.lang.refusals import refuse_correlation
from slayer.lang.scope import (
    Column, Datasets, Measure, OuterScope, Resolved, Source, field_member, own_columns, qualifier_of, reference_names,
    refuse_hidden, relation_qualifier, resolve, resolve_outer, resolve_path, same_name, unknown_column, written_name,
)

#: ``(construct, clause, reason, hint)`` of a form only the ``slayer`` conformance reads.
Reading = Callable[[str, str, str, Optional[str]], None]
_WHERE = "WHERE"
_HAVING = "HAVING"
_NESTED = "an aggregate over aggregates is read only under the slayer conformance"
_EXTENSION = "a SLayer SQL extension is read only under the slayer conformance"
_PATH_READING = "a relationship path is read only under the slayer conformance"
_SLAYER_READ = "is read only under the slayer conformance"
_SCOPED_READING = "a model-scoped metric is read only under the slayer conformance"
#: The member of a list field naming its elements.
_ELEMENTS = "value"
#: Calls that aggregate nothing of their own.
_NOT_AGGREGATIONS = frozenset({"METRIC", "GROUPING"})


class Asked(BaseModel):
    """A name or call whose reading the engine decides: its ``text`` as the native query holds it and as ``written``,
    its bound ``node``; whether it stands ``outside`` any aggregate, in a ``window``; the ``fields`` a call reads when
    it is a row value. A ``reference`` names ``names``, its head a relation of ``FROM`` when ``qualified``."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    text: str
    written: str
    node: Any
    outside: bool
    window: bool = False
    fields: List[Tuple[str, Any]] = []
    reference: bool = True
    alias: bool = False
    names: Tuple[SqlName, ...] = ()
    qualified: bool = False
    #: Inside an aggregate: the outermost bound call, which the engine is asked about in its place.
    context: Any = None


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
    #: The names and calls the engine is asked about, until ``settle``.
    asked: List[Asked] = []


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
#: Whether a dataset of the statement's datasource declares an aggregation of this name.
DeclaresHook = Callable[[str], Awaitable[bool]]
#: A ``WITH FILL FROM (query)``'s subquery node → the native reference to its one column's values.
FillHook = Callable[[Any], Awaitable[Any]]
#: Raises the unplaced unknown-function error when no callable has the name.
CallHook = Callable[[str], Awaitable[None]]
#: Refuses a ``date_trunc`` unit that names no granularity: ``(unit, call as written)``.
UnitHook = Callable[[str, str], Awaitable[None]]
#: Refuses a placeholder's value where a date scalar takes a unit: ``(placeholder, scalar)``.
UnitValueHook = Callable[[str, str], None]


def text_of(node: Any) -> str:
    return canonical_metric_text(node)


def _agg_text(node: Any) -> str:
    """``node`` as written, an ``AGG`` call included."""
    return f"AGG({_agg_text(node.argument)})" if isinstance(node, AggOf) else text_of(node)


def measure_hint(argument: Any) -> str:
    """``argument`` with each reference evaluated: how ``AGG`` of an expression over measures is written."""
    return text_of(map_refs(argument, lambda ref: ref.model_copy(update={"evaluated": True})))


def names_ref(*, heads: Tuple[str, ...] = (), names: Sequence[SqlName], evaluated: bool = False) -> DottedRef:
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


def fill_field(*, values: Any, use: Use, key: str, written: str, clause: str) -> Any:
    """``values``, bound from ``written`` as key ``key``'s ``WITH FILL FROM``, refused unless a column the statement
    reads."""
    if use.aggregate or use.outer or not isinstance(values, (Ref, DottedRef)):
        raise MeasureTypeError(construct=f"{key} {WITH_FILL} FROM {written}", clause=clause,
                               reason="a fill field is a column the statement reads",
                               hint=f"Write {WITH_FILL} FROM (<query>) for any other values")
    return values


def partitioned(node: AggCall) -> bool:
    """Whether ``node`` aggregates per partition (``partition_by=``): a per-row value."""
    named = [*(name for name, _ in node.kwargs), *(a.name for a in node.args if isinstance(a, NamedArg))]
    return "partition_by" in named


class Binder:
    """Binds expressions against one relation, the enclosing queries' relations ``outer`` behind it; ``reading`` notes
    a form only the ``slayer`` conformance accepts, ``subqueries`` lowers each subquery node, a row value ``IN`` is
    accepted only as ``conjunct``, a top-level condition of ``WHERE`` or ``HAVING``, ``aliases`` maps each select
    alias a bare name may read to its native entry's name and whether its item aggregates (``None``: the engine is
    asked), ``own`` is the alias of the item being bound, ``declares`` says whether a dataset declares an aggregation
    of a name, and ``calls`` refuses an unknown call name."""

    def __init__(self, source: Source, *, clause: str, reading: Reading, outer: Optional[OuterScope] = None,
                 subqueries: Optional[SubqueryHook] = None, conjunct: Any = None,
                 aliases: Optional[Dict[str, Tuple[str, Optional[bool]]]] = None, own: Optional[str] = None,
                 fills: Optional[FillHook] = None, strings: Optional[Callable[[str], None]] = None,
                 strict: bool = False, calls: Optional[CallHook] = None, element: str = "e") -> None:
        self.source = source
        self.own = own
        #: Binding a grouping key, which no measure is; set by the lowering.
        self.grouping = False
        #: Whether a dataset declares an aggregation of a name; set by the lowering.
        self.declares: Optional[DeclaresHook] = None
        #: Refuses a ``date_trunc`` unit naming no granularity, when set.
        self.units: Optional[UnitHook] = None
        #: Refuses a placeholder's value that is no unit, when set.
        self.unit_values: Optional[UnitValueHook] = None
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
        if isinstance(node, (ScalarCall, Cast)):
            read = await self._scalar(node, use=use, enclosing=enclosing, window=window)
            if read is not None:
                return read
        if isinstance(node, DateTrunc) and self.units is not None and unreadable_unit(node.unit):
            await self.units(node.unit, text_of(node))
        return await self._children(node, use=use, enclosing=enclosing, window=window)

    async def _scalar(self, node: ScalarCall | Cast, *, use: Use, enclosing: Optional[str], window: bool) -> Any:
        """A library call or cast read as a declared aggregation, a folded concatenation, or a call with a
        placeholder date unit; ``None`` when it is none of these."""
        named = await self._library_named(node, use=use, enclosing=enclosing, window=window)
        if named is not None or not isinstance(node, ScalarCall):
            return named
        return self._folded(node) or await self._placeholder_unit(node, use=use, enclosing=enclosing, window=window)

    async def _placeholder_unit(self, node: ScalarCall, *, use: Use, enclosing: Optional[str],
                                window: bool) -> Optional[ScalarCall]:
        """``node`` with a ``{name}`` where its date unit stands, that placeholder read inside a string; ``None`` when
        no placeholder stands there."""
        unit = DATE_UNIT_ARGS.get(node.name)
        if unit is None or unit[0] >= len(node.args) or not isinstance(node.args[unit[0]], Placeholder):
            return None
        bound = await self._children(node, use=use, enclosing=enclosing, window=window)
        args = list(bound.args)
        placeholder = node.args[unit[0]]
        if self.unit_values is not None:
            self.unit_values(placeholder.name, node.name)
        args[unit[0]] = _in_string(placeholder)
        return bound.model_copy(update={"args": tuple(args)})

    def _folded(self, node: ScalarCall) -> Optional[Literal]:
        """A concatenation of string literals and placeholders, one placeholder at least: one string literal, each
        placeholder read inside it as a native query reads one there (lang/statements)."""
        pieces = _concatenated(node)
        if pieces is None or not any(isinstance(p, Placeholder) for p in pieces):
            return None
        text = []
        for piece in pieces:
            if isinstance(piece, Placeholder):
                text.append(f"{{{piece.name}}}")
                continue
            if self.strings is not None:
                self.strings(piece.value)
            text.append(piece.value.replace("{", "{{").replace("}", "}}"))
        return Literal(value="".join(text))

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
        if isinstance(node, AggCall) and node.agg.lower() in SORT_ITEMS and not (node.args or node.kwargs):
            return await self._children(node, use=use, enclosing=enclosing, window=window)  # a sort item of order_by=
        if isinstance(node, AggCall):
            await self.known_call(node)
            if node.per:
                return await self._per(node, use=use, enclosing=enclosing, window=window)
            held = len(use.asked)
            if partitioned(node):
                use.partitioned = True
                bound = await self._children(node, use=use, enclosing=node.agg, window=True)
                _in_context(use, held=held, call=bound, outside=True)
                return bound
            if enclosing is not None and not window:
                self.nested(enclosing)
            if not window:
                use.aggregate = True
            outer, self.aggregate = self.aggregate, text_of(node)
            try:
                bound = self._counted(await self._children(node, use=use, enclosing=node.agg, window=window))
            finally:
                self.aggregate = outer
            _in_context(use, held=held, call=bound, outside=False)
            return bound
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
            bound_keys.append(await self._per_key(key, use=use))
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

    async def _per_key(self, key: PerKey, *, use: Use) -> Any:
        """A ``PER`` key bound as a grouping key; a filled one as its native ``fill(k, V)``."""
        inner = Use()
        bound = await self._node(key.key, use=inner, enclosing=None, window=False)
        use.asked += [a.model_copy(update={"outside": False}) for a in inner.asked]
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
            return FillKey(key=bound, values=fill_field(values=values, use=field_use, key=written,
                                                        written=text_of(key.values), clause=self.clause))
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
            partition.append(await self._node(key, use=inner, enclosing=enclosing, window=False))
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
            return self._row(node, use=use)
        if self.source.population is None and not self.source.joined:
            return self._without_from(node, written=written, use=use, enclosing=enclosing, window=window)
        found = resolve(self.source, node, outer=None if node.evaluated else self.outer)
        if found.depth:
            assert found.column is not None
            return self._outer(found.column, depth=found.depth, written=written, use=use)
        if found.native:
            self.reading(written, self.clause, "a stage column by its native name is read only under the slayer "
                                               "conformance", None)
        column = found.column
        if column is None:
            return await self._uncaptured(node, found, written=written, use=use, enclosing=enclosing,
                                          window=window)
        if node.evaluated:
            return self._evaluated(column, written=written, use=use, enclosing=enclosing, window=window)
        if column.measure is not None:
            return self._bare_measure(self._joined_bare(node, column.measure.evaluated()), written=written, use=use,
                                      enclosing=enclosing, window=window, measure=column.measure)
        if enclosing is None or window:
            use.fields.append((written, column.value))
        if column.metric:  # a metric aggregating nothing: a key where GROUP BY names it, else one value per group
            use.partitioned = True
        return column.value

    def _without_from(self, node: Ref | DottedRef, *, written: str, use: Use, enclosing: Optional[str],
                      window: bool) -> Any:
        """``node`` where no FROM has a column: a select alias first (lang/relations), else passed; an item never
        reads its own name."""
        names = reference_names(node)
        own = self.own is not None and same_name(names[0], self.own)
        alias = None if node.evaluated or not isinstance(node, Ref) or own else self._alias(
            names[0], written=written, use=use, enclosing=enclosing, window=window)
        return alias if alias is not None else self._passed(node, written=written, use=use, enclosing=enclosing,
                                                            window=window, names=names)

    def _joined_bare(self, node: Ref | DottedRef, definition: Any) -> Any:
        """A bare name a join's one relation has as its metric, bare as written: the native query reads it as that
        metric (no model-scoped metric of the name takes it); else ``definition``."""
        if not (isinstance(node, Ref) and self.source.joined and isinstance(definition, DottedRef)
                and len(definition.parts) == 2 and definition.parts[1].casefold() == node.name.casefold()):
            return definition
        if any(node.name.casefold() == m.casefold() for d in self.source.operands.values() for m in d.model_metrics):
            return definition
        return Ref(name=node.name, quoted=node.quoted, evaluated=True)

    async def _uncaptured(self, node: Ref | DottedRef, found: Resolved, *, written: str, use: Use,
                          enclosing: Optional[str], window: bool) -> Any:
        """A name no column of ``FROM`` has: an enclosing query's, a select alias, a list's elements, else the name
        as the native query reads it, a head ``FROM`` captures rewritten to its relation; in a join, a head one
        relation reaches is that relation's path."""
        names = reference_names(node)
        if not node.evaluated:
            local = self._local(node, found, names=names, written=written, use=use, enclosing=enclosing,
                                window=window)
            if local is not None:
                return local
        if not found.qualified:
            return await self._unqualified(node, found, names=names, written=written, use=use, enclosing=enclosing,
                                           window=window)
        if found.alias is not None and not node.evaluated:
            member = field_member(source=self.source, names=names, element=self.element, lists=False)
            if member is not None:
                raise member
            # A join's alias of a dataset: its columns, as its resolver reads them; a stage's carries its measures.
            if len(found.rest) == 1 and found.alias in self.source.operands:
                raise unknown_column(self.source, written, name=names[-1].name, among=own_columns(self.source, names))
        head = found.alias if self.source.joined else self.source.population
        if not isinstance(head, str):
            raise self.unknown(written, name=names[-1].name, names=names)
        passed = names_ref(heads=(head,), names=found.rest, evaluated=node.evaluated)
        return self._passed(passed, written=written, use=use, enclosing=enclosing, window=window, names=names,
                            qualified=True)

    def _local(self, node: Ref | DottedRef, found: Resolved, *, names: Tuple[SqlName, ...], written: str, use: Use,
               enclosing: Optional[str], window: bool) -> Any:
        """An enclosing query's column, a select alias or a list's elements ``node`` names; ``None`` if none. A name
        a relation of ``FROM`` qualifies is never an enclosing query's."""
        hit = None if found.qualified else resolve_outer(self.outer, node)
        if hit is not None:
            return self._outer(hit[0], depth=hit[1], written=written, use=use)
        if isinstance(node, Ref):
            alias = self._alias(names[0], written=written, use=use, enclosing=enclosing, window=window)
            if alias is not None:
                return alias
        return self._list_elements(() if found.qualified else names, written=written, use=use, enclosing=enclosing)

    async def _unqualified(self, node: Ref | DottedRef, found: Resolved, *, names: Tuple[SqlName, ...], written: str,
                           use: Use, enclosing: Optional[str], window: bool) -> Any:
        """An unqualified name ``FROM`` does not capture, as the native query reads it."""
        if len(names) > 1 and any(same_name(names[0], a) for a in self.aliases):
            raise self.unknown(written, name=names[-1].name, names=names)  # a select alias has no member
        reaching = await self._reaching(names)
        if reaching is not None:
            return self._passed(reaching.model_copy(update={"evaluated": node.evaluated}), written=written,
                                use=use, enclosing=enclosing, window=window, names=names, qualified=True)
        return self._passed(self._through_composite(node, rest=found.rest), written=written, use=use,
                            enclosing=enclosing, window=window, names=names)

    def _passed(self, node: Ref | DottedRef, *, written: str, use: Use, enclosing: Optional[str], window: bool,
                names: Tuple[SqlName, ...], qualified: bool = False) -> Any:
        """``node``, a name ``FROM`` does not capture, as the native query reads it: the engine says whether it
        aggregates (``Use.asked``)."""
        if self.strict and (self.source.population is not None or self.source.joined):
            raise self._unread_strictly(node, written=written, names=names, qualified=qualified)
        if self.source.composed:
            raise self.unknown(written, name=names[-1].name, names=names)
        outside = enclosing is None or window
        out: Any = node
        if node.evaluated:
            if enclosing is not None and not window:
                self.nested(enclosing)
                out = _inner(node)
            elif not window:
                use.aggregate = True
            outside = False
        use.asked.append(Asked(text=text_of(node.model_copy(update={"evaluated": False})), written=written, node=out,
                               outside=outside, window=window, names=names, qualified=qualified))
        return out

    def _unread_strictly(self, node: Ref | DottedRef, *, written: str, names: Tuple[SqlName, ...],
                         qualified: bool) -> OssieL2RefusalError | SlayerSqlColumnError:
        """Under ``ossie``, a name ``FROM`` does not capture: the refusal of what only ``slayer`` reads (a path, a
        dataset reached from the relation, a model-scoped metric), else the column error of a name nothing has."""
        dataset = self.source.dataset
        if isinstance(node, Ref):
            if dataset is not None and any(same_name(names[0], n) for n in dataset.model_metrics):
                return OssieL2RefusalError(construct=written, clause=self.clause, reason=_SCOPED_READING, hint=None)
            return self.unknown(written, name=names[-1].name)
        if qualified and len(node.parts) == 2:
            return unknown_column(self.source, written, name=names[-1].name, among=own_columns(self.source, names))
        return OssieL2RefusalError(construct=written, clause=self.clause, reason=_PATH_READING, hint=None)

    async def _reaching(self, names: Tuple[SqlName, ...]) -> Optional[DottedRef]:
        """In a join, a path headed by a dataset one joined relation reaches: the same path from that relation's
        alias; ``None`` for a head that names nothing the relations know."""
        if not self.source.joined or len(names) < 2 or self.datasets is None:
            return None
        path = await resolve_path(source=self.source, names=names, datasets=self.datasets, element=self.element,
                                  also=self._also(), lenient=True)
        if path.relation is None or path.relation.alias is None:
            return None
        return names_ref(heads=(path.relation.alias,), names=path.rest)

    @staticmethod
    def _outer(column: Column, *, depth: int, written: str, use: Use) -> OuterRef:
        if depth > 1:
            refuse_correlation(written, "a reference to a query more than one level out", depth=depth)
        if column.measure is not None:
            refuse_correlation(written, "a correlation on a measure of the enclosing query", depth=depth)
        use.outer.append(written)
        return OuterRef(value=column.value, written=written)

    def _evaluated(self, column: Column, *, written: str, use: Use, enclosing: Optional[str], window: bool) -> Any:
        """``AGG(<written>)``: the measure's definition."""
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
        if self.grouping:
            raise _measure_key(written, clause=self.clause)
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

    def _row(self, node: DottedRef, *, use: Use) -> Any:
        """``<relation>.*``, a row of the relation or of a dataset reached from it."""
        names = reference_names(node)
        written = f"{written_name(names[:-1])}.*"
        self.reading(written, self.clause, "a row reference is read only under the slayer conformance", None)
        if self.source.population is None and not self.source.joined:
            return node
        own = None if self.source.joined else qualifier_of(self.source, names)
        if own is not None and isinstance(self.source.population, str):
            return names_ref(heads=(self.source.population,), names=names[len(own):])
        qualifier = relation_qualifier(self.source, names) if self.source.joined else None
        alias = next((c.alias for c in own_columns(self.source, names) or [] if c.alias and not c.outer), None)
        if qualifier is not None and alias is not None:
            return names_ref(heads=(alias,), names=names[len(qualifier):])
        refuse_hidden(self.source, names, written=written)
        if self.source.composed:
            raise self.unknown(written)
        use.asked.append(Asked(text=f"count({text_of(node)})", written=written, node=node, outside=False,
                               window=False, names=names))
        return node

    def _alias(self, name: SqlName, *, written: str, use: Use, enclosing: Optional[str],
               window: bool) -> Optional[Ref]:
        """The select alias bare ``name`` reads, by the name its native entry has; an item never reads its own."""
        found = next(((alias, held) for alias, held in self.aliases.items() if same_name(name, alias)), None)
        if found is None:
            return None
        alias, (native, aggregate) = found
        if self.own is not None and alias == self.own:
            raise self.unknown(written, name=name.name)
        self.reading(written, self.clause, "a select alias is read here only under the slayer conformance", None)
        ref = Ref(name=native, quoted=not is_regular_name(native))
        if aggregate is None:
            use.asked.append(Asked(text=text_of(ref), written=written, node=ref, outside=enclosing is None or window,
                                   window=window, alias=True))
        elif aggregate and enclosing is None:
            use.aggregate = True
        return ref

    async def _library_named(self, node: Any, *, use: Use, enclosing: Optional[str], window: bool) -> Optional[Any]:
        """``node``, a library call or cast, read as the aggregation of its written name when a dataset declares
        one: the engine says whether its argument's dataset does (``Use.asked``). ``None`` when none declares it."""
        reading = aggregation_reading(node)
        if reading is None or self.declares is None or not await self.declares(reading.agg):
            return None
        inner = Use()
        bound = await self._children(reading, use=inner, enclosing=None, window=window)
        fields, inner.fields = inner.fields, []
        _merge(use, inner)
        use.asked.append(Asked(text=text_of(bound), written=text_of(node), node=bound,
                               outside=enclosing is None or window, window=window, fields=fields, reference=False))
        return bound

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

    async def unread(self, asked: Asked, refusal: Optional[Exception]) -> Optional[SlayerSqlColumnError]:
        """The native query's ``refusal`` of ``asked`` (``None``: it is not asked) as the column error naming it as
        written; ``None`` when the refusal says more than that nothing has the name."""
        names, written = asked.names, asked.written
        if not names:
            return None
        last = names[-1].name
        if self.source.joined and not asked.qualified and len(names) > 1 and self.datasets is not None:
            try:
                await resolve_path(source=self.source, names=names, datasets=self.datasets, element=self.element,
                                   also=self._also())
            except SlayerSqlColumnError as described:
                return described
        if refusal is not None and not _names_nothing(refusal):
            return None
        member = field_member(source=self.source, names=names, element=self.element)
        if member is not None:
            return member
        if asked.qualified:
            return unknown_column(self.source, written, name=last, among=own_columns(self.source, names))
        return unknown_column(self.source, written, name=last, also=self._also())

    def _also(self) -> List[str]:
        """The names beside the columns a bare name reads: the select aliases and the model-scoped metrics."""
        dataset = self.source.dataset
        return [*self.aliases, *(dataset.model_metrics if dataset is not None else [])]

    def unknown(self, written: str, *, name: Optional[str] = None,
                names: Tuple[SqlName, ...] = ()) -> SlayerSqlColumnError:
        """``written`` naming nothing here: a member of the field ``names`` leads with, else guessed among the columns,
        the select aliases this clause reads and the relation's model-scoped metrics."""
        member = field_member(source=self.source, names=names, element=self.element)
        if member is not None:
            return member
        return unknown_column(self.source, written, name=name, also=self._also())


def _concatenated(node: Any) -> Optional[List[Any]]:
    """The string literals and placeholders ``node`` concatenates, in order; ``None`` when it concatenates anything
    else."""
    if isinstance(node, Placeholder) or (isinstance(node, Literal) and isinstance(node.value, str)):
        return [node]
    if not (isinstance(node, ScalarCall) and node.name == "concat" and node.args):
        return None
    out: List[Any] = []
    for arg in node.args:
        pieces = _concatenated(arg)
        if pieces is None:
            return None
        out += pieces
    return out


def _in_string(placeholder: Placeholder) -> Literal:
    """``placeholder`` inside a string literal of its own: the unit a native query reads it as once bound."""
    return Literal(value=f"{{{placeholder.name}}}")


def _names_nothing(refusal: Exception) -> bool:
    """Whether the native query's ``refusal`` says only that nothing has the name: no route it could take instead."""
    if isinstance(refusal, UnresolvableDimensionRelationshipError):
        return refusal.suggested_path is None and not refusal.blocked
    return isinstance(refusal, UnknownReferenceError)


def _measure_key(written: str, *, clause: str) -> MeasureTypeError:
    return MeasureTypeError(construct=written, clause=clause, reason="a measure is no grouping key",
                            hint="Group by fields; evaluate the measure with AGG in the select list")


def settle(use: Use, answers: Sequence[bool], *, clause: str, grouping: bool = False) -> None:
    """``use`` with each name or call the engine was asked about read as it answered: aggregate-valued, or a row
    value; with ``grouping`` (a grouping key) an aggregate-valued one is refused."""
    for asked, aggregate in zip(use.asked, answers):
        if not asked.outside:
            continue
        if not aggregate:
            use.fields += asked.fields if not asked.reference else [(asked.written, asked.node)]
            continue
        if grouping:
            raise _measure_key(asked.written, clause=clause)
        if not asked.window:
            use.aggregate = True
        if asked.reference and not asked.alias:
            use.measures.append(asked.written)
    use.asked = []


def _in_context(use: Use, *, held: int, call: Any, outside: bool) -> None:
    """Each name asked since ``held`` inside aggregate ``call`` asked as ``call``, the outermost call winning: the
    native query reads it from the call's own anchor, where asked alone the population would route it. With
    ``outside`` (a per-partition call) the names standing outside any aggregate too, their answer the call's; an
    inner per-partition call's keys are this call's."""
    use.asked[held:] = [a.model_copy(update={"context": call}) if outside or not a.outside or a.context is not None
                        else a for a in use.asked[held:]]


def _merge(use: Use, inner: Use) -> None:
    use.aggregate = use.aggregate or inner.aggregate
    use.window = use.window or inner.window
    use.partitioned = use.partitioned or inner.partitioned
    use.fields += inner.fields
    use.measures += inner.measures
    use.outer += inner.outer
    use.asked += inner.asked


def _walk(node: Any) -> List[Any]:
    """Every node under ``node`` (itself included)."""
    out = [node]
    if isinstance(node, (tuple, list)):
        return [n for item in node for n in _walk(item)]
    if isinstance(node, BaseModel):
        for f in type(node).model_fields:
            out += _walk(getattr(node, f))
    return out
