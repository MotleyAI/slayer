"""Binding one expression of a statement: each name to its column, each measure to its definition, in native terms."""

from __future__ import annotations

from typing import Any, Callable, Dict, List, Optional, Tuple

from pydantic import BaseModel, ConfigDict

from slayer.core.errors import MeasureTypeError, UnsupportedSlayerSqlError
from slayer.core.syntax import (
    AggCall, AggOf, DottedRef, Literal, NamedArg, Ref, SqlName, TransformCall, WindowCall, canonical_metric_text,
    map_refs,
)
from slayer.lang.scope import (
    Column, Resolved, Source, qualifier_of, reference_names, refuse_hidden, resolve, same_name, unknown_column,
    written_name,
)

#: ``(construct, clause, reason, hint)`` of a form only the ``slayer`` conformance reads.
Reading = Callable[[str, str, str, Optional[str]], None]
_GROUP_BY = "GROUP BY"
_WHERE = "WHERE"


class Use(BaseModel):
    """What binding found in an expression: an aggregate outside any window, a window, an aggregate per partition (a
    per-row value), the field values read outside aggregates (written text, native tree) and the bare measures
    evaluated."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    aggregate: bool = False
    window: bool = False
    partitioned: bool = False
    fields: List[Tuple[str, Any]] = []
    measures: List[str] = []


def text_of(node: Any) -> str:
    return canonical_metric_text(node)


def measure_hint(argument: Any) -> str:
    """``argument`` with each reference evaluated: how ``AGG`` of an expression over measures is written."""
    return text_of(map_refs(argument, lambda ref: ref.model_copy(update={"evaluated": True})))


def partitioned(node: AggCall) -> bool:
    """Whether ``node`` aggregates per partition (``partition_by=``): a per-row value."""
    named = [*(name for name, _ in node.kwargs), *(a.name for a in node.args if isinstance(a, NamedArg))]
    return "partition_by" in named


class Binder:
    """Binds expressions against one relation; ``reading`` notes a form only the ``slayer`` conformance accepts;
    ``aliases`` maps each select alias a bare name may read natively to whether its item aggregates."""

    def __init__(self, source: Source, *, clause: str, reading: Reading,
                 aliases: Optional[Dict[str, bool]] = None) -> None:
        self.source = source
        self.clause = clause
        self.reading = reading
        self.aliases = aliases or {}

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
            return self._aggregate(node, use=use, enclosing=enclosing, window=window)
        if isinstance(node, TransformCall):
            return self._transform(node, use=use, window=window)
        if isinstance(node, WindowCall):
            use.window = True
            return self._children(node, use=use, enclosing=enclosing, window=True)
        if isinstance(node, Literal) and isinstance(node.value, str):
            # Native text binds ``{name}`` in strings; a statement's string is verbatim.
            return node.model_copy(update={"value": node.value.replace("{", "{{").replace("}", "}}")})
        return self._children(node, use=use, enclosing=enclosing, window=window)

    def _aggregate(self, node: AggCall, *, use: Use, enclosing: Optional[str], window: bool) -> Any:
        if partitioned(node):
            use.partitioned = True
            return self._children(node, use=use, enclosing=node.agg, window=True)
        if enclosing is not None and not window:
            raise UnsupportedSlayerSqlError(construct=enclosing, reason="an aggregate over an aggregate")
        if not window:
            use.aggregate = True
        return self._children(node, use=use, enclosing=node.agg, window=window)

    def _transform(self, node: TransformCall, *, use: Use, window: bool) -> Any:
        """A transform aggregates, save over per-partition aggregates only: then it is a per-row value too."""
        inner = Use()
        bound = self._children(node, use=inner, enclosing=None, window=window)
        use.aggregate = use.aggregate or inner.aggregate or not inner.partitioned
        use.partitioned = use.partitioned or inner.partitioned
        use.window = use.window or inner.window
        use.fields += inner.fields
        use.measures += inner.measures
        return bound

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
        if isinstance(node, DottedRef) and node.parts[-1] == "*":
            return self._row(node)
        if self.source.population is None:
            return self._native(node, written=written, use=use, enclosing=enclosing, window=window)
        found = resolve(self.source, node)
        if found.native:
            self.reading(written, self.clause, "a stage column by its native name is read only under the slayer "
                                               "conformance", None)
        column = found.column
        if column is None and self._reached(found):
            return self._native(node, written=written, use=use, enclosing=enclosing, window=window)
        if node.evaluated:
            return self._evaluated(column, written=written, use=use, enclosing=enclosing, window=window)
        if column is None:
            return self._unresolved(node, rest=found.rest, qualified=found.qualified, written=written, use=use,
                                    enclosing=enclosing)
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

    def _reached(self, found: Resolved) -> bool:
        """An unqualified dotted name whose head a native query reaches from the relation."""
        rest = found.rest
        return not found.qualified and len(rest) > 1 and any(same_name(rest[0], n) for n in self.source.reachable)

    def _native(self, node: Ref | DottedRef, *, written: str, use: Use, enclosing: Optional[str], window: bool) -> Any:
        """``node`` as written, read as a native query reads it."""
        if self.source.population is not None:
            self.reading(written, self.clause, "a dataset reached from the relation is read only under the slayer "
                                               "conformance", None)
        if node.evaluated:
            if enclosing is not None and not window:
                raise UnsupportedSlayerSqlError(construct=enclosing, reason="an aggregate over AGG results")
            if not window:
                use.aggregate = True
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

    def _alias(self, name: SqlName, *, written: str, use: Use, enclosing: Optional[str]) -> bool:
        """Whether bare ``name`` reads a select alias, as a native query reads it."""
        aggregate = next((a for alias, a in self.aliases.items() if same_name(name, alias)), None)
        if aggregate is None:
            return False
        self.reading(written, self.clause, "a select alias is read here only under the slayer conformance", None)
        if aggregate and enclosing is None:
            use.aggregate = True
        return True

    def _field_path(self, name: SqlName, *, written: str) -> Optional[str]:
        """The relation's field ``name`` heads a path into, as a native query reads it (a list's elements)."""
        dataset = self.source.dataset
        field = next((f for f in dataset.fields if same_name(name, f)), None) if dataset is not None else None
        if field is not None:
            self.reading(written, self.clause, "a path into a field is read only under the slayer conformance", None)
        return field

    def _unresolved(self, node: Ref | DottedRef, *, rest: Tuple[SqlName, ...], qualified: bool, written: str,
                    use: Use, enclosing: Optional[str]) -> Any:
        if isinstance(node, Ref) and self._alias(rest[0], written=written, use=use, enclosing=enclosing):
            return node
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
