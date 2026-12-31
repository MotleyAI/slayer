"""The SLayer SQL printer: a native query, or a list of query stages, as one statement in the canonical form."""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

from pydantic import BaseModel

from slayer.core.errors import UnsupportedSlayerSqlError
from slayer.core.models import DatasetRelationship
from slayer.core.query import SlayerQuery, fill_call_parts, query_list_entry
from slayer.core.syntax import (
    ITEM_OPTION_KEYS, SETTING_KEYS, BoolOp, Cte, DateTrunc, DottedRef, Extend, ExtendMetric, ExtendRelationship, GroupBy,
    GroupingElement, JoinedTable, Placeholder, Ref, SelectItem, SetOperation, SqlExpr, SqlName, SqlOption, SqlOptions,
    SqlOrderItem,
    SqlQuery, SqlSelect, TableName, TransformCall, UnnestTable, WindowCall, AggCall, AggOf, binds_in_strings,
    canonical_metric_text, parse_expr, render_statement, walk_parsed,
)
from slayer.lang.lower import looks_aggregate

QueryInput = SlayerQuery | Dict[str, Any]
_DEFAULTS = {k: f.get_default(call_default_factory=True) for k, f in SlayerQuery.model_fields.items()}
_RELATIONSHIP_DEFAULTS = {k: getattr(v, "value", v) for k, f in DatasetRelationship.model_fields.items()
                          if not f.is_required() for v in [f.get_default(call_default_factory=True)]}
_RELATIONSHIP_KEYS = ("join_type", "cardinality", "trusted", "description", "meta")
_METRIC_KEYS = (("label", "label"), ("description", "description"), ("datatype", "type"), ("meta", "meta"))


def to_slayer_sql(query_or_stages: QueryInput | Sequence[QueryInput]) -> str:
    """``query_or_stages`` (a query, its dict form, or stages with the final query last) as one SLayer SQL statement;
    an invalid query fails with its own validation error."""
    stages = list(query_or_stages) if isinstance(query_or_stages, (list, tuple)) else [query_or_stages]
    dumps = _reading_order([query_list_entry(s).model_dump(mode="json") for s in stages])
    staged = len(dumps) > 1
    ctes = [Cte(name=SqlName(name=d.get("name") or f"stage_{i}"), query=_entry_query(d, top=False, staged=True))
            for i, d in enumerate(dumps[:-1], start=1)]
    final = _entry_query(dumps[-1], top=True, staged=staged)
    return render_statement(final.model_copy(update={"ctes": tuple(ctes)}))


def _reading_order(dumps: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """The stages in list order, each after the stages it reads as its population or as a set query's input; the
    final query last."""
    *stages, final = dumps
    left = list(stages)
    out: List[Dict[str, Any]] = []
    while left:
        names = {s.get("name") for s in left}
        ready = next((s for s in left if not _entry_reads(s) & names), left[0])
        out.append(ready)
        left.remove(ready)
    return [*out, final]


def _entry_reads(dump: Dict[str, Any]) -> Set[str]:
    return set(dump["inputs"]) if "operation" in dump else _reads(dump.get("population"))


def _entry_query(dump: Dict[str, Any], *, top: bool, staged: bool) -> SqlQuery:
    return _set_query(dump, top=top) if "operation" in dump else _query(dump, top=top, staged=staged)


def _set_query(dump: Dict[str, Any], *, top: bool) -> SqlQuery:
    """A set query: ``SELECT * FROM <input>`` per input, joined by its operator; ``name`` the outermost's setting."""
    operands = [SqlSelect(items=(SelectItem(star=()),), source=TableName(parts=(SqlName(name=i),)))
                for i in dump["inputs"]]
    body: Any = operands[0]
    for operand in operands[1:]:
        body = SetOperation(op=dump["operation"].upper(), all=dump["all"], left=body, right=operand)
    order = tuple(SqlOrderItem(expr=_expr(o["field"]), descending=o.get("direction") == "desc",
                               nulls=o.get("nulls") or "default") for o in dump.get("order") or [])
    name = dump.get("name") if top else None
    return SqlQuery(body=body, order_by=order, limit=dump.get("limit"), offset=dump.get("offset"),
                    settings=_options([("name", name)]))


def _reads(population: Any) -> Set[str]:
    """The dataset and stage names a dumped population reads: its name, or every operand of a joined relation."""
    if isinstance(population, str):
        return {population}
    if not isinstance(population, dict):
        return set()
    out = {population["dataset"]} if isinstance(population.get("dataset"), str) else set()
    for step in population.get("joins") or []:
        out |= _reads(step.get("relation")) if step.get("relation") else _reads(step.get("dataset"))
    return out


def _expr(text: str) -> SqlExpr:
    return SqlExpr(tree=None, text=text, start=0)


def _ordinals(keys: int) -> GroupBy:
    """``GROUP BY 1, …, keys``."""
    return GroupBy(elements=tuple(GroupingElement(kind="key", expr=_expr(str(i))) for i in range(1, keys + 1)))


def _parsed(text: str) -> Any:
    try:
        return parse_expr(text)
    except ValueError:  # unreadable here: printed as written, read natively
        return None


def _options(fields: List[Tuple[str, Any]]) -> Optional[SqlOptions]:
    entries = tuple(SqlOption(key=SqlName(name=k), value=v) for k, v in fields if v is not None)
    return SqlOptions(entries=entries) if entries else None


def _without_nulls(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: _without_nulls(v) for k, v in value.items() if v is not None}
    if isinstance(value, list):
        return [_without_nulls(v) for v in value]
    return value


def _entry(value: Any, key: str) -> Dict[str, Any]:
    return {key: value} if isinstance(value, str) else value


def _unfilled(entry: Dict[str, Any]) -> Tuple[Dict[str, Any], Optional[Tuple[Optional[str]]]]:
    """A dimension entry written ``fill(k[, V])`` as its ``k``, and its fill (``V``'s text, ``None`` for its own)."""
    parts = fill_call_parts(entry["field"])
    if parts is None:
        return entry, None
    return {**entry, "field": parts[0]}, (parts[1],)


def _fill_field(values: str) -> SqlExpr:
    """``FROM V``'s field."""
    if not isinstance(_parsed(values), (Ref, DottedRef)):
        raise UnsupportedSlayerSqlError(construct=values, reason="printing a fill whose values are no field")
    return _expr(values)


class _Printed:
    """One query's select items, clauses and settings, read off its JSON dump."""

    def __init__(self, dump: Dict[str, Any]) -> None:
        self.dump = dump
        dims = [_unfilled(_entry(value=d, key="field")) for d in dump.get("dimensions") or []]
        tds = [_unfilled(t) for t in dump.get("time_dimensions") or []]
        self.dimensions = [d for d, _ in dims]
        self.time_dimensions = [t for t, _ in tds]
        #: Each grouping key's fill, by position.
        self.fills = [f for _, f in [*dims, *tds]]
        self.metrics = [_entry(value=m, key="metric") for m in dump.get("metrics") or []]
        self.filters = [dump["filters"]] if isinstance(dump.get("filters"), str) else list(dump.get("filters") or [])
        self.order = list(dump.get("order") or [])

    def texts(self) -> List[str]:
        return [*(d["field"] for d in self.dimensions), *(t["field"] for t in self.time_dimensions),
                *(m["metric"] for m in self.metrics), *self.filters, *(o["field"] for o in self.order)]

    def native_names(self) -> bool:
        """Whether SQL scoping could read a name otherwise than the native query does."""
        if self.dump.get("ontology"):
            return True
        named = {*(e.get("alias") for e in [*self.dimensions, *self.time_dimensions, *self.metrics]),
                 *(d["field"] for d in self.dimensions), *(t["field"] for t in self.time_dimensions),
                 *(m["metric"] for m in self.metrics)}
        if any(o["field"] not in named for o in self.order):
            return True
        for text in self.texts():
            tree = _parsed(text)
            if tree is None or binds_in_strings(text):
                return True
            windows = {id(n.function) for n in walk_parsed(tree) if isinstance(n, WindowCall)}
            if any(isinstance(n, (Ref, Placeholder)) or _nested_aggregate(n, windows) for n in walk_parsed(tree)):
                return True
        return False

    @property
    def joined(self) -> bool:
        """Over a joined population: each aggregation prints as ``AGG`` of it (lang/printer)."""
        return isinstance(self.dump.get("population"), dict)

    def counted(self, text: str) -> str:
        return _counted_once(text) if self.joined else text

    def items(self) -> List[SelectItem]:
        items = [self.item(d["field"], d, [("label", d.get("label")),
                                           ("dimension", True if isinstance(_parsed(d["field"]), DateTrunc) else None)])
                 for d in self.dimensions]
        items += [self.item(f"date_trunc('{t['granularity']}', {t['field']})", t,
                            [("label", t.get("label")), ("date_range", t.get("date_range"))])
                  for t in self.time_dimensions]
        items += [self.item(self.counted(_metric_text(m["metric"])), m,
                            [(key, m.get(field)) for field, key in _METRIC_KEYS])
                  for m in self.metrics]
        return items

    @staticmethod
    def item(text: str, entry: Dict[str, Any], options: List[Tuple[str, Any]]) -> SelectItem:
        alias = entry.get("alias")
        order = {k: i for i, k in enumerate(ITEM_OPTION_KEYS)}
        return SelectItem(expr=_expr(text), alias=SqlName(name=alias) if alias else None,
                          options=_options(sorted(options, key=lambda kv: order[kv[0]])))

    def clauses(self) -> Tuple[Optional[SqlExpr], Optional[SqlExpr], Optional[SqlExpr]]:
        """The filter conjuncts split by syntax: ``WHERE`` the row-level ones, ``QUALIFY`` those reading a window (and,
        beside a window over aggregates, the aggregate ones, which a native filter applies after it), ``HAVING`` the
        others."""
        windowed = any(_window_over_aggregates(t) for t in map(_parsed, self.texts()) if t is not None)
        clauses: Dict[str, List[str]] = {"where": [], "having": [], "qualify": []}
        for text in self.filters:
            tree = _parsed(text)
            wrapped = _is_bool(tree, "and") or (_is_bool(tree, "or") and len(self.filters) > 1)
            printed = self.counted(text)
            clauses[_clause(tree, windowed=windowed)].append(f"({printed})" if wrapped else printed)
        where, having, qualify = (_expr(" AND ".join(c)) if c else None for c in clauses.values())
        return where, having, qualify

    def group_by(self, *, native_names: bool) -> Optional[GroupBy]:
        keys = len(self.dimensions) + len(self.time_dimensions)
        if keys and any(self.fills):
            texts = [*(d["field"] for d in self.dimensions),
                     *(f"date_trunc('{t['granularity']}', {t['field']})" for t in self.time_dimensions)]
            return GroupBy(elements=tuple(
                GroupingElement(kind="key", expr=_expr(str(i)))
                if fill is None else GroupingElement(kind="key", expr=_expr(text), fill=True,
                                                     fill_field=None if fill[0] is None else _fill_field(fill[0]))
                for i, (text, fill) in enumerate(zip(texts, self.fills), start=1)))
        if not self.metrics:
            # Under native_names an aggregate-looking dimension reads as a metric unless grouped by.
            pinned = native_names and any(looks_aggregate(_parsed(d["field"]), model_metrics=()) for d in self.dimensions)
            return _ordinals(keys) if pinned else None
        if keys:
            return _ordinals(keys)
        unread = not all(looks_aggregate(_parsed(_metric_text(m["metric"])), model_metrics=()) for m in self.metrics)
        return GroupBy() if unread else None

    def order_by(self) -> Tuple[SqlOrderItem, ...]:
        return tuple(SqlOrderItem(expr=_expr(self.counted(o["field"])), descending=o.get("direction") == "desc",
                                  nulls=o.get("nulls") or "default") for o in self.order)

    def settings(self, *, top: bool, native_names: bool) -> Optional[SqlOptions]:
        """Every setting not at its default, ``name`` on the outermost query only."""
        fields: List[Tuple[str, Any]] = []
        for key in SETTING_KEYS:
            value = self.dump.get(key)
            if key == "native_names":
                value = True if native_names else None
            elif key == "distinct_dimension_values" or (key == "name" and not top) or value == _DEFAULTS.get(key):
                value = None
            fields.append((key, value))
        return _options(fields)


def _is_bool(tree: Any, op: str) -> bool:
    return isinstance(tree, BoolOp) and tree.op == op


def _aggregating(node: Any) -> bool:
    return isinstance(node, (AggCall, AggOf)) or (isinstance(node, (Ref, DottedRef)) and node.evaluated)


def _clause(tree: Any, *, windowed: bool) -> str:
    """The clause a filter conjunct prints in: ``qualify`` when it reads a window, or an aggregate beside a window over
    aggregates; else ``having`` when it aggregates, else ``where``."""
    nodes = list(walk_parsed(tree)) if tree is not None else []
    grouped = tree is None or any(_aggregating(n) or isinstance(n, TransformCall) for n in nodes)
    if any(isinstance(n, WindowCall) for n in nodes) or (grouped and windowed):
        return "qualify"
    return "having" if grouped else "where"


def _window_over_aggregates(tree: Any) -> bool:
    return any(isinstance(n, WindowCall) and any(_aggregating(m) for m in list(walk_parsed(n))[1:])
               for n in walk_parsed(tree))


def _relation(population: Any) -> Any:
    """A population as ``FROM`` writes it: a name, or a joined relation's operands joined left to right."""
    if isinstance(population, str):
        return TableName(parts=(SqlName(name=population),))
    out: Any = _operand(population["dataset"], population.get("alias"))
    for step in population.get("joins") or []:
        if step.get("relation") is not None:
            right = _relation(step["relation"])
        elif step.get("unnest") is not None:
            column = step.get("column")
            right = UnnestTable(args=(_expr(step["unnest"]),), alias=SqlName(name=step["alias"]),
                                columns=(SqlName(name=column),) if column else ())
        else:
            right = _operand(step["dataset"], step.get("alias"))
        on = step.get("on")
        out = JoinedTable(kind=step["type"], left=out, right=right, condition=_expr(on) if on is not None else None,
                          using=tuple(SqlName(name=n) for n in step.get("using") or ()),
                          natural=bool(step.get("natural")))
    return out


def _operand(name: str, alias: Optional[str]) -> TableName:
    return TableName(parts=(SqlName(name=name),), alias=SqlName(name=alias) if alias and alias != name else None)


def _nested_aggregate(node: Any, windows: Set[int]) -> bool:
    """An aggregate whose argument holds an aggregate; a window's function, which SQL reads alike, is none."""
    return isinstance(node, AggCall) and id(node) not in windows and any(
        _aggregating(n) for n in list(walk_parsed(node))[1:])


#: Stands for the ``i``-th aggregation call while the rest of an expression prints.
_MARK = "zzslayeragg{}"


def _counted_once(text: str) -> str:
    """``text`` with each outermost aggregation call as ``AGG(<call>)``, a window over one staying outside it: its
    count-once spelling over a joined population."""
    tree = _parsed(text)
    if tree is None or isinstance(tree, (Ref, DottedRef)):
        return text
    mark = _MARK
    while mark.format("") in text:  # a name the query's own text does not hold
        mark = f"z{mark}"
    calls: List[AggCall] = []
    marked = _marked(tree, calls, mark=mark)
    if not calls:
        return text
    out = canonical_metric_text(marked)
    for i, call in reversed(list(enumerate(calls))):  # the longer index first: mark 1 is a prefix of mark 10
        out = out.replace(mark.format(i), f"AGG({canonical_metric_text(call)})")
    return out


def _marked(node: Any, calls: List[AggCall], *, mark: str) -> Any:
    if isinstance(node, AggCall) and node.agg.upper() not in ("METRIC", "GROUPING"):
        calls.append(node)
        return Ref(name=mark.format(len(calls) - 1))
    if isinstance(node, WindowCall) and isinstance(node.function, AggCall):
        function = node.function.model_copy(update={f: _marked(getattr(node.function, f), calls, mark=mark)
                                                    for f in ("source", "args", "kwargs", "filter")})
        return node.model_copy(update={"function": function, "partition": _marked(node.partition, calls, mark=mark),
                                       "order": _marked(node.order, calls, mark=mark)})
    if isinstance(node, tuple):
        return tuple(_marked(n, calls, mark=mark) for n in node)
    if isinstance(node, BaseModel):
        return node.model_copy(update={f: _marked(getattr(node, f), calls, mark=mark)
                                       for f in type(node).model_fields})
    return node


def _metric_text(text: str) -> str:
    """A metric that is one dotted reference is ``AGG`` of it."""
    tree = _parsed(text)
    if isinstance(tree, DottedRef) and not tree.evaluated and tree.parts[-1] != "*":
        return f"AGG({text})"
    return text


def _query(dump: Dict[str, Any], *, top: bool, staged: bool) -> SqlQuery:
    printed = _Printed(dump)
    native_names = staged or printed.native_names()
    where, having, qualify = printed.clauses()
    population = dump.get("population")
    select = SqlSelect(
        distinct=not printed.metrics and dump.get("distinct_dimension_values", True),
        items=tuple(printed.items()),
        source=_relation(population) if population is not None else None,
        where=where, group_by=printed.group_by(native_names=native_names), having=having, qualify=qualify,
    )
    # An extension adding nothing has no spelling and no effect.
    extensions = [e for e in dump.get("extensions") or [] if e.get("metrics") or e.get("relationships")]
    return SqlQuery(extensions=tuple(_extension(e) for e in extensions), body=select,
                    order_by=printed.order_by(), limit=dump.get("limit"), offset=dump.get("offset"),
                    settings=printed.settings(top=top, native_names=native_names))


def _extension(extension: Dict[str, Any]) -> Extend:
    entries: List[ExtendMetric | ExtendRelationship] = []
    for metric in extension.get("metrics") or []:
        expression = metric["expression"]
        text = expression if isinstance(expression, str) else None
        fields = [("expression", None if text is not None else _without_nulls(expression)),
                  *((key, metric.get(field)) for field, key in _METRIC_KEYS)]
        entries.append(ExtendMetric(name=SqlName(name=metric["name"]), expr=_expr(text) if text is not None else None,
                                    options=_options(fields)))
    for relationship in extension.get("relationships") or []:
        fields = [(k, None if relationship.get(k) == _RELATIONSHIP_DEFAULTS.get(k) else relationship.get(k))
                  for k in _RELATIONSHIP_KEYS]
        name = relationship.get("name")
        entries.append(ExtendRelationship(
            name=SqlName(name=name) if name else None, to=SqlName(name=relationship["to"]),
            from_columns=tuple(SqlName(name=c) for c in relationship["from_columns"]),
            to_columns=tuple(SqlName(name=c) for c in relationship["to_columns"]), options=_options(fields)))
    return Extend(dataset=SqlName(name=extension["dataset"]), entries=tuple(entries))
