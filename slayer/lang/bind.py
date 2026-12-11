"""Binding one expression of a statement: each name to its column, each measure to its definition, in native terms."""

from __future__ import annotations

from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple

from pydantic import BaseModel, ConfigDict

from slayer.core.errors import MeasureTypeError, UnsupportedSlayerSqlError
from slayer.core.syntax import (
    SUBQUERY_NODES, AggCall, AggOf, DottedRef, Literal, NamedArg, Ref, SqlName, StarSource, TransformCall, WindowCall,
    canonical_metric_text, map_refs,
)
from slayer.lang.refusals import refuse_correlation
from slayer.lang.scope import (
    Column, OuterScope, Resolved, Source, qualifier_of, reference_names, refuse_hidden, resolve, resolve_outer,
    same_name, unknown_column, written_name,
)

#: ``(construct, clause, reason, hint)`` of a form only the ``slayer`` conformance reads.
Reading = Callable[[str, str, str, Optional[str]], None]
_GROUP_BY = "GROUP BY"
_WHERE = "WHERE"
_HAVING = "HAVING"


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


def text_of(node: Any) -> str:
    return canonical_metric_text(node)


def measure_hint(argument: Any) -> str:
    """``argument`` with each reference evaluated: how ``AGG`` of an expression over measures is written."""
    return text_of(map_refs(argument, lambda ref: ref.model_copy(update={"evaluated": True})))


def _call(node: Any, name: str) -> bool:
    return isinstance(node, AggCall) and node.agg.upper() == name


def partitioned(node: AggCall) -> bool:
    """Whether ``node`` aggregates per partition (``partition_by=``): a per-row value."""
    named = [*(name for name, _ in node.kwargs), *(a.name for a in node.args if isinstance(a, NamedArg))]
    return "partition_by" in named


class Binder:
    """Binds expressions against one relation, the enclosing queries' relations ``outer`` behind it; ``reading`` notes
    a form only the ``slayer`` conformance accepts, ``subqueries`` lowers each subquery node, a row value ``IN`` is
    accepted only as ``conjunct``, a top-level condition of ``WHERE`` or ``HAVING``, and ``aliases`` maps each select
    alias a bare name may read natively to whether its item aggregates."""

    def __init__(self, source: Source, *, clause: str, reading: Reading, outer: Optional[OuterScope] = None,
                 subqueries: Optional[SubqueryHook] = None, conjunct: Any = None,
                 aliases: Optional[Dict[str, Tuple[str, bool]]] = None, metrics: Optional[MetricHook] = None) -> None:
        self.source = source
        self.clause = clause
        self.reading = reading
        self.outer = outer
        self.subqueries = subqueries
        self.conjunct = conjunct
        self.aliases = aliases or {}
        self.metrics = metrics
        #: The ordinary aggregate whose arguments are being bound, as written.
        self.aggregate: Optional[str] = None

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
            # Native text binds ``{name}`` in strings; a statement's string is verbatim.
            return node.model_copy(update={"value": node.value.replace("{", "{{").replace("}", "}}")})
        return await self._children(node, use=use, enclosing=enclosing, window=window)

    async def _measure_form(self, node: Any, *, use: Use, enclosing: Optional[str], window: bool) -> Any:
        """``GROUPING(…)``, or the refusal of ``METRIC`` out of place or ``AGG`` of anything but a measure."""
        if _call(node, "GROUPING"):
            return await self._grouping(node, use=use)
        if _call(node, "METRIC"):
            raise MeasureTypeError(construct=text_of(node), clause=self.clause,
                                   reason="METRIC defines a measure as a whole select item of a subquery",
                                   hint="Write METRIC(<aggregate>) AS name as a select item of a subquery")
        if node.filtered:
            raise MeasureTypeError(construct="AGG(…) FILTER (WHERE …)", clause=self.clause,
                                   reason="AGG takes no FILTER clause",
                                   hint="Filter the rows in a subquery, or define the filtered measure there")
        metric = next((n for n in _walk(node.argument) if _call(n, "METRIC")), None)
        if metric is not None:
            await self._node(metric, use=use, enclosing=enclosing, window=window)
        raise MeasureTypeError(construct=text_of(node.argument), clause=self.clause, reason="AGG takes one measure",
                               hint=f"Write {measure_hint(node.argument)}")

    async def _call(self, node: Any, *, use: Use, enclosing: Optional[str], window: bool) -> Any:
        """An aggregate, transform or window call and its arguments."""
        if isinstance(node, AggCall):
            if partitioned(node):
                use.partitioned = True
                return await self._children(node, use=use, enclosing=node.agg, window=True)
            if enclosing is not None and not window:
                raise UnsupportedSlayerSqlError(construct=enclosing, reason="an aggregate over an aggregate")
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

    def _counted(self, node: AggCall) -> AggCall:
        """SQL's ``COUNT(*)`` counts the relation's rows: natively, those of the population it names."""
        population = self.source.population
        if isinstance(node.source, StarSource) and isinstance(population, str) and not self.source.joined:
            return node.model_copy(update={"source": DottedRef(parts=(population, "*"))})
        return node

    async def _window(self, node: WindowCall, *, use: Use, enclosing: Optional[str]) -> Any:
        """``function OVER (…)``: an aggregate as the window function aggregates the rows it frames, so it is no group
        aggregate; its arguments, partition keys and order keys bind as plain expressions."""
        function = node.function
        if isinstance(function, AggCall):
            function = await self._children(function, use=use, enclosing=enclosing, window=False)
        else:
            function = await self._node(function, use=use, enclosing=enclosing, window=False)
        partition, order = [], []
        for key in node.partition:
            partition.append(await self._node(key, use=use, enclosing=enclosing, window=False))
        for item in node.order:
            value = await self._node(item.value, use=use, enclosing=enclosing, window=False)
            order.append(item.model_copy(update={"value": value}))
        return node.model_copy(update={"function": function, "partition": tuple(partition), "order": tuple(order)})

    async def _transform(self, node: TransformCall, *, use: Use, window: bool) -> Any:
        """A transform aggregates, save over per-partition aggregates only: then it is a per-row value too."""
        inner = Use()
        bound = await self._children(node, use=inner, enclosing=None, window=window)
        use.aggregate = use.aggregate or inner.aggregate or not inner.partitioned
        use.partitioned = use.partitioned or inner.partitioned
        use.window = use.window or inner.window
        use.fields += inner.fields
        use.measures += inner.measures
        use.outer += inner.outer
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
        if isinstance(node, DottedRef) and node.parts[-1] == "*":
            return self._row(node)
        if self.source.population is None and not self.source.joined:
            return await self._native(node, written=written, use=use, enclosing=enclosing, window=window)
        found = resolve(self.source, node)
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
                                      window=window)
        if enclosing is None or window:
            use.fields.append((written, column.value))
        return column.value

    async def _unbound(self, node: Ref | DottedRef, found: Resolved, *, written: str, use: Use,
                       enclosing: Optional[str], window: bool) -> Any:
        """A reference the relation does not bind: an enclosing query's, a native read, a path beyond a joined alias,
        else what ``_unresolved`` reads it as."""
        if not node.evaluated:
            hit = resolve_outer(self.outer, node)
            if hit is not None:
                return self._outer(hit[0], depth=hit[1], written=written, use=use)
        if self._reached(found):
            return await self._native(node, written=written, use=use, enclosing=enclosing, window=window)
        if node.evaluated:
            return self._evaluated(None, written=written, use=use, enclosing=enclosing, window=window)
        if found.alias is not None:
            return self._joined_path(alias=found.alias, rest=found.rest, written=written, use=use, enclosing=enclosing)
        return self._unresolved(node, rest=found.rest, qualified=found.qualified, written=written, use=use,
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
                   window: bool) -> Any:
        """``AGG(<written>)``: the measure's definition."""
        if column is None:
            raise unknown_column(self.source, written)
        if column.measure is None:
            raise MeasureTypeError(construct=written, clause=self.clause, reason="AGG takes a measure, not a field",
                                   hint=f"Aggregate the field instead, e.g. SUM({written})")
        if enclosing is not None and not window:
            raise UnsupportedSlayerSqlError(construct=enclosing, reason="an aggregate over AGG results")
        if not window:
            use.aggregate = True
        return column.measure.evaluated()

    def _bare_measure(self, definition: Any, *, written: str, use: Use, enclosing: Optional[str], window: bool) -> Any:
        if self.clause == _GROUP_BY:
            raise MeasureTypeError(construct=written, clause=self.clause, reason="a measure is no grouping key",
                                   hint="Group by fields; evaluate the measure with AGG in the select list")
        if enclosing is not None and not window:
            if not (isinstance(definition, (Ref, DottedRef)) and definition.evaluated):
                raise MeasureTypeError(construct=written, clause=self.clause,
                                       reason="an aggregate cannot read a measure", hint=f"Write AGG({written})")
            # A dataset metric: the aggregate reads it as the native ``<aggregate>(<dataset>.<metric>)`` does.
            self.reading(self.aggregate or f"{enclosing}({written})", self.clause,
                         "an ordinary aggregate over a measure is read only under the slayer conformance",
                         f"AGG({written})")
            return definition.model_copy(update={"evaluated": False})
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
        self.reading(written, self.clause, "a relationship path is read only under the slayer conformance", None)
        path = DottedRef(parts=(alias, *(n.name for n in rest)))
        if enclosing is None:
            use.fields.append((written, path))
        return path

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
                raise UnsupportedSlayerSqlError(construct=enclosing, reason="an aggregate over AGG results")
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
            return DottedRef(parts=(self.source.population, *node.parts[len(qualifier):]))
        if qualifier is None:
            refuse_hidden(self.source, names, written=written)
        if qualifier is None and any(same_name(names[0], n) for n in self.source.reachable):
            return node
        raise unknown_column(self.source, written)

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
        field = next((f for f in dataset.fields if same_name(name, f)), None) if dataset is not None else None
        if field is not None:
            self.reading(written, self.clause, "a path into a field is read only under the slayer conformance", None)
        return field

    def _unresolved(self, node: Ref | DottedRef, *, rest: Tuple[SqlName, ...], qualified: bool, written: str,
                    use: Use, enclosing: Optional[str]) -> Any:
        native = self._alias(rest[0], written=written, use=use, enclosing=enclosing) if isinstance(node, Ref) else None
        if native is not None:
            return Ref(name=native)
        dataset = self.source.dataset
        if dataset is None or self.source.population != dataset.name or not rest:
            raise unknown_column(self.source, written)
        if len(rest) == 1:
            head = next((n for n in dataset.model_metrics if same_name(rest[0], n)), None)
            if head is None or enclosing is not None:
                raise unknown_column(self.source, written)
            self.reading(written, self.clause, "a model-scoped metric is read only under the slayer conformance", None)
            use.aggregate = True
            return Ref(name=head)
        head = next((n for n in dataset.paths if same_name(rest[0], n)), None)
        if head is None and qualified:
            head = self._field_path(rest[0], written=written)
        if head is None:
            raise unknown_column(self.source, written)
        self.reading(written, self.clause, "a relationship path is read only under the slayer conformance", None)
        path = DottedRef(parts=(dataset.name, head, *(n.name for n in rest[1:])))
        if enclosing is None:
            use.fields.append((written, path))
        return path


def _walk(node: Any) -> List[Any]:
    """Every node under ``node`` (itself included)."""
    out = [node]
    if isinstance(node, (tuple, list)):
        return [n for item in node for n in _walk(item)]
    if isinstance(node, BaseModel):
        for f in type(node).model_fields:
            out += _walk(getattr(node, f))
    return out
