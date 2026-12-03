"""Binding one expression of a statement: each name to its column, each measure to its definition, in native terms."""

from __future__ import annotations

from typing import Any, Callable, List, Optional, Tuple

from pydantic import BaseModel, ConfigDict

from slayer.core.errors import MeasureTypeError, UnsupportedSlayerSqlError
from slayer.core.syntax import (
    AggCall, AggOf, DottedRef, Literal, Ref, SqlName, TransformCall, WindowCall, canonical_metric_text, map_refs,
)
from slayer.lang.scope import Column, Source, resolve, same_name, unknown_column

#: ``(construct, clause, reason, hint)`` of a form only the ``slayer`` conformance reads.
Reading = Callable[[str, str, str, Optional[str]], None]
_GROUP_BY = "GROUP BY"
_WHERE = "WHERE"


class Use(BaseModel):
    """What binding found in an expression: an aggregate outside any window, a window, the field values read outside
    aggregates (written text, native tree) and the bare measures evaluated."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    aggregate: bool = False
    window: bool = False
    fields: List[Tuple[str, Any]] = []
    measures: List[str] = []


def text_of(node: Any) -> str:
    return canonical_metric_text(node)


def measure_hint(argument: Any) -> str:
    """``argument`` with each reference evaluated: how ``AGG`` of an expression over measures is written."""
    return text_of(map_refs(argument, lambda ref: ref.model_copy(update={"evaluated": True})))


class Binder:
    """Binds expressions against one relation; ``reading`` notes a form only the ``slayer`` conformance accepts."""

    def __init__(self, source: Source, *, clause: str, reading: Reading) -> None:
        self.source = source
        self.clause = clause
        self.reading = reading

    def bind(self, node: Any, use: Use) -> Any:
        return self._node(node, use=use, enclosing=None, window=False)

    def _node(self, node: Any, *, use: Use, enclosing: Optional[str], window: bool) -> Any:
        if isinstance(node, AggOf):
            if node.filtered:
                raise MeasureTypeError(construct="AGG(…) FILTER (WHERE …)", clause=self.clause,
                                       reason="AGG takes no FILTER clause",
                                       hint="Filter the rows in a subquery, or define the filtered measure there")
            written = text_of(node.argument)
            raise MeasureTypeError(construct=written, clause=self.clause, reason="AGG takes one measure",
                                   hint=f"Write {measure_hint(node.argument)}")
        if isinstance(node, (Ref, DottedRef)):
            return self._reference(node, use=use, enclosing=enclosing, window=window)
        if isinstance(node, AggCall):
            if enclosing is not None and not window:
                raise UnsupportedSlayerSqlError(construct=enclosing, reason="an aggregate over an aggregate")
            if not window:
                use.aggregate = True
            return self._children(node, use=use, enclosing=node.agg, window=window)
        if isinstance(node, TransformCall):
            use.aggregate = True
            return self._children(node, use=use, enclosing=None, window=window)
        if isinstance(node, WindowCall):
            use.window = True
            return self._children(node, use=use, enclosing=enclosing, window=True)
        if isinstance(node, Literal) and isinstance(node.value, str):
            # Native text binds ``{name}`` in strings; a statement's string is verbatim.
            return node.model_copy(update={"value": node.value.replace("{", "{{").replace("}", "}}")})
        return self._children(node, use=use, enclosing=enclosing, window=window)

    def _children(self, node: Any, *, use: Use, enclosing: Optional[str], window: bool) -> Any:
        if isinstance(node, (tuple, list)):
            return type(node)(self._children(n, use=use, enclosing=enclosing, window=window) for n in node)
        if not isinstance(node, BaseModel):
            return node
        update = {
            f: self._value(getattr(node, f), use=use, enclosing=enclosing, window=window)
            for f in type(node).model_fields if f != "written_args"
        }
        return node.model_copy(update=update)

    def _value(self, value: Any, *, use: Use, enclosing: Optional[str], window: bool) -> Any:
        if isinstance(value, (tuple, list)):
            return type(value)(self._value(v, use=use, enclosing=enclosing, window=window) for v in value)
        if isinstance(value, BaseModel):
            return self._node(value, use=use, enclosing=enclosing, window=window)
        return value

    def _reference(self, node: Ref | DottedRef, *, use: Use, enclosing: Optional[str], window: bool) -> Any:
        written = text_of(node.model_copy(update={"evaluated": False}))
        found = resolve(self.source, node)
        column = found.column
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
