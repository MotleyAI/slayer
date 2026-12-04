"""Binding one expression of a statement: each name to its column, each measure to its definition, in native terms."""

from __future__ import annotations

from typing import Any, Awaitable, Callable, List, Optional, Tuple

from pydantic import BaseModel, ConfigDict

from slayer.core.errors import MeasureTypeError, UnsupportedSlayerSqlError
from slayer.core.syntax import (
    SUBQUERY_NODES, AggCall, AggOf, DottedRef, InSubquery, Literal, Ref, SqlName, TransformCall, WindowCall,
    canonical_metric_text, map_refs, statement_text,
)
from slayer.lang.refusals import refuse_correlation
from slayer.lang.scope import Column, OuterScope, Source, resolve, resolve_outer, same_name, unknown_column

#: ``(construct, clause, reason, hint)`` of a form only the ``slayer`` conformance reads.
Reading = Callable[[str, str, str, Optional[str]], None]
_GROUP_BY = "GROUP BY"
_WHERE = "WHERE"
_HAVING = "HAVING"


class Use(BaseModel):
    """What binding found in an expression: an aggregate outside any window, a window, the field values read outside
    aggregates (written text, native tree), the bare measures evaluated and the enclosing queries' columns read."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    aggregate: bool = False
    window: bool = False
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


def text_of(node: Any) -> str:
    return canonical_metric_text(node)


def measure_hint(argument: Any) -> str:
    """``argument`` with each reference evaluated: how ``AGG`` of an expression over measures is written."""
    return text_of(map_refs(argument, lambda ref: ref.model_copy(update={"evaluated": True})))


def _call(node: Any, name: str) -> bool:
    return isinstance(node, AggCall) and node.agg.upper() == name


class Binder:
    """Binds expressions against one relation, the enclosing queries' relations ``outer`` behind it; ``reading`` notes
    a form only the ``slayer`` conformance accepts, ``subqueries`` lowers each subquery node, and a row value ``IN``
    is accepted only as ``conjunct``, a top-level condition of ``WHERE`` or ``HAVING``."""

    def __init__(self, source: Source, *, clause: str, reading: Reading, outer: Optional[OuterScope] = None,
                 subqueries: Optional[SubqueryHook] = None, conjunct: Any = None) -> None:
        self.source = source
        self.clause = clause
        self.reading = reading
        self.outer = outer
        self.subqueries = subqueries
        self.conjunct = conjunct

    async def bind(self, node: Any, use: Use) -> Any:
        return await self._node(node, use=use, enclosing=None, window=False)

    async def _node(self, node: Any, *, use: Use, enclosing: Optional[str], window: bool) -> Any:
        if isinstance(node, SUBQUERY_NODES):
            return await self._subquery(node, use=use)
        if isinstance(node, AggOf) or _call(node, "METRIC") or _call(node, "GROUPING"):
            return await self._measure_form(node, use=use, enclosing=enclosing, window=window)
        if isinstance(node, (Ref, DottedRef)):
            return self._reference(node, use=use, enclosing=enclosing, window=window)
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
            if enclosing is not None and not window:
                raise UnsupportedSlayerSqlError(construct=enclosing, reason="an aggregate over an aggregate")
            if not window:
                use.aggregate = True
            return await self._children(node, use=use, enclosing=node.agg, window=window)
        if isinstance(node, TransformCall):
            use.aggregate = True
            return await self._children(node, use=use, enclosing=None, window=window)
        use.window = True
        return await self._children(node, use=use, enclosing=enclosing, window=True)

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

    async def _subquery(self, node: Any, *, use: Use) -> Any:
        if isinstance(node, InSubquery) and len(node.operands) > 1 and not (
                node is self.conjunct and not node.negated and self.clause in (_WHERE, _HAVING)):
            refuse_correlation(statement_text(node), "a row value IN anywhere but a top-level condition of WHERE or "
                                                     "HAVING")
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

    def _reference(self, node: Ref | DottedRef, *, use: Use, enclosing: Optional[str], window: bool) -> Any:
        written = text_of(node.model_copy(update={"evaluated": False}))
        found = resolve(self.source, node)
        column = found.column
        if column is None and not node.evaluated:
            hit = resolve_outer(self.outer, node)
            if hit is not None:
                return self._outer(hit[0], depth=hit[1], written=written, use=use)
        if node.evaluated:
            return self._evaluated(column, written=written, use=use, enclosing=enclosing, window=window)
        if column is None and found.alias is not None:
            return self._joined_path(alias=found.alias, rest=found.rest, written=written, use=use, enclosing=enclosing)
        if column is None:
            return self._unresolved(rest=found.rest, written=written, use=use, enclosing=enclosing)
        if column.measure is not None:
            return self._bare_measure(column.measure.evaluated(), written=written, use=use, enclosing=enclosing,
                                      window=window)
        if enclosing is None or window:
            use.fields.append((written, column.value))
        return column.value

    @staticmethod
    def _outer(column: Column, *, depth: int, written: str, use: Use) -> OuterRef:
        if depth > 1:
            refuse_correlation(written, "a reference to a query more than one level out")
        if column.measure is not None:
            refuse_correlation(written, "a correlation on a measure of the enclosing query")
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
            raise MeasureTypeError(construct=written, clause=self.clause,
                                   reason="an aggregate cannot read a measure", hint=f"Write AGG({written})")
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

    def _unresolved(self, *, rest: Tuple[SqlName, ...], written: str, use: Use, enclosing: Optional[str]) -> Any:
        dataset = self.source.dataset
        if dataset is not None and self.source.population == dataset.name and rest:
            head = next((n for n in (dataset.model_metrics if len(rest) == 1 else dataset.paths)
                         if same_name(rest[0], n)), None)
            if len(rest) == 1 and head is not None and enclosing is None:
                self.reading(written, self.clause, "a model-scoped metric is read only under the slayer conformance",
                             None)
                use.aggregate = True
                return Ref(name=head)
            if len(rest) > 1 and head is not None:
                self.reading(written, self.clause, "a relationship path is read only under the slayer conformance",
                             None)
                path = DottedRef(parts=(dataset.name, head, *(n.name for n in rest[1:])))
                if enclosing is None:
                    use.fields.append((written, path))
                return path
        raise unknown_column(self.source, written)


def _walk(node: Any) -> List[Any]:
    """Every node under ``node`` (itself included)."""
    out = [node]
    if isinstance(node, (tuple, list)):
        return [n for item in node for n in _walk(item)]
    if isinstance(node, BaseModel):
        for f in type(node).model_fields:
            out += _walk(getattr(node, f))
    return out
