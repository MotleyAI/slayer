"""A statement lowered to native query objects: relations, the measure type, both conformances, and the stages."""

from __future__ import annotations

import warnings
from collections.abc import Collection, Mapping
from decimal import Decimal
from typing import Any, Callable, Dict, FrozenSet, List, Optional, Sequence, Set, Tuple

from pydantic import BaseModel, ConfigDict

from slayer.core.minting import mint
from slayer.core.deprecation import deprecated_input, outside_stacklevel
from slayer.core.enums import Conformance, DataType, TimeGranularity
from slayer.core.errors import (
    QueryPart,
    DistinctDimensionValuesError, GranularityCallError, GroupingSetError, MeasureTypeError, OssieL2RefusalError, SlayerError, SlayerSqlColumnError,
    SlayerSqlOptionError,
    SlayerSqlParameterError, SlayerSqlRelationError, SlayerSqlSyntaxError, SubqueryShapeError, UnknownFunctionError,
    UnsupportedSlayerSqlError,
)
from slayer.core.ossie_conformance import read_expression
from slayer.core.names import element_alias, spelled_name, text_words
from slayer.core.query import merged_key
from slayer.core.spine_names import TIME_SPINE_DATASET, TIME_SPINE_FIELD
from slayer.core.warnings import SlayerVariableInStringWarning, VariableInStringWarning
from slayer.core.direction import SORT_ITEMS
from slayer.core.syntax import (
    AggCall, AggOf, BoolOp, Cast, Cmp, DateTrunc, DerivedTable, DottedRef, GroupBy, GroupingElement, JoinedTable,
    Literal, OrderItem, Placeholder, Positional, Ref, ScalarCall, SelectItem, SetOperation, SqlDescribe, SqlExpr, SqlName, SqlOptions,
    SqlOrderItem, SqlQuery, SqlSelect, TableName, TransformCall, UnnestTable, WindowCall, look_alike_names, map_refs,
    dataset_star_of, parse_expr, option_key, sql_name_text, statement_parameters, statement_text, variable_names, walk_parsed,
    wildcard_ref, column_ref, name_segments,
    unit_problem, written_conjuncts,
)
from slayer.lang.bind import (
    Asked, Binder, GroupingCall, OuterRef, Use, names_ref, partitioned, settle, text_of, unnest_argument, unnest_call,
)
from slayer.lang.catalog import CatalogDataset, CatalogModel, CatalogRelationship, CatalogResolver
from slayer.lang.grouping import grouping_sets
from slayer.lang.names import result_names
from slayer.lang.native import Native, WrittenPart
from slayer.lang.options import DEPRECATED_SETTING, ITEM_KEYS, read_extensions, read_options, read_settings
from slayer.lang.per import WITH_FILL
from slayer.lang.staging import restaged
from slayer.lang.staged_joins import naked_aggregates, path_aggregate, staged_join
from slayer.lang.readings import noted, quietly, read, reading
from slayer.lang.refusals import CorrelationRefused, refuse_correlation
from slayer.lang.guesses import bare_listing, listed_datasets, relation_guess
from slayer.lang.scope import (
    Column, Measure, OuterScope, Path, Source, find_column, reference_names, resolve, resolve_path, same_name, typed,
    unknown_column, written_name,
)
from slayer.lang.subqueries import Decorrelate, NullCorrelated, PendingGuard, SubqueryLowering, SubqueryRows

_SELECT, _WHERE, _GROUP_BY, _HAVING, _ORDER_BY = "SELECT", "WHERE", "GROUP BY", "HAVING", "ORDER BY"
_QUALIFY = "QUALIFY"
_GROUP_HINT = "List it in GROUP BY"
_AGGREGATES = (AggCall, AggOf, TransformCall)
_ON = "ON"
_JOIN_KEY_HINT = "Join on fields; evaluate the measure with AGG in the select list"
_LIMIT_LATER = "Limit the rows after evaluating the measure"
_SLAYER_ONLY = "is read only under the slayer conformance"
_ENTRY_LISTS = ("dimensions", "time_dimensions", "metrics")
_WITH_OPTIONS = "WITH (…)"
_MANY_TO_ONE = "many_to_one"
_RELATIONSHIP_COLUMNS = "UNNEST of a relationship reads its dataset's columns; it names none"
#: The columns ``DESCRIBE`` returns.
DESCRIBE_COLUMNS = ("column_name", "data_type", "comment")


class OutputColumn(BaseModel):
    """A result column: its name, its position among the native response's columns, whether it is an aggregate,
    whether it is a measure column (returned unevaluated, or evaluated from one), and its datatype once typed."""

    name: str
    position: int
    metric: bool = False
    measure: bool = False
    datatype: Optional[DataType] = None


class Guard(BaseModel):
    """A check run before the statement: the native query list whose one value ``n`` must not exceed 1, and the
    scalar subquery it guards."""

    queries: List[Dict[str, Any]]
    subquery: str


class Conversion(BaseModel):
    """A statement as native query objects (stages first, the final query last), its result columns in order, the
    datasource its relations live in, the scalar-subquery guards to run first and the deprecations it read. A
    ``DESCRIBE`` has no query: ``rows`` are its result."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    queries: List[Dict[str, Any]]
    columns: List[OutputColumn]
    data_source: Optional[str] = None
    guards: List[Guard] = []
    warnings: List[Any] = []
    rows: Optional[List[Dict[str, Any]]] = None
    #: The stages whose column names the lowering added: the raw rows a plain aggregate reads.
    added_named: List[str] = []
    #: The statement part behind each native entry, filter and order entry.
    parts: List[WrittenPart] = []
    #: Lowered under the ``ossie`` conformance.
    strict: bool = False
    #: Each column of a raw-row subquery the lowering added, by its name: the reference it holds, as written.
    respelled: Dict[str, str] = {}
    #: Each query-local relationship a correlated subquery lowered to, by its name: the correlation columns a refusal
    #: of a read over it names, as written.
    correlations: Dict[str, List[str]] = {}
    #: A list's element in the statement's fixes.
    element: str = "e"
    #: Each ``{name}`` the statement reads: the conditions or expressions reading it, as written.
    placeholders: Dict[str, List[str]] = {}
    #: Each stage that is a CTE or an aliased subquery: how the statement names it.
    places: Dict[str, str] = {}

    def written(self, part: QueryPart) -> Optional[str]:
        """The statement part, as written, behind native ``part``: by its index, else by its alias or filter text;
        ``None`` when no one part is."""
        found = self.written_part(part)
        return found.text if found is not None else None

    def written_part(self, part: QueryPart) -> Optional[WrittenPart]:
        """The one statement part behind native ``part``, if one is."""
        found = {w.text: w for w in self.parts if w.stage == part.stage and w.kind == str(part.kind) and (
            w.index == part.index if part.index is not None else part.name is not None and w.native == part.name)}
        return next(iter(found.values())) if len(found) == 1 else None

    def native_entry(self, part: QueryPart) -> Optional[Dict[str, Any]]:
        """The native entry ``part`` places, if any."""
        if part.stage is not None:
            query = next((q for q in self.queries if q.get("name") == part.stage), None)
        else:
            query = self.queries[-1] if self.queries else None
        entries = (query or {}).get(str(part.kind))
        if not isinstance(entries, list) or part.index is None or part.index >= len(entries):
            return None
        entry = entries[part.index]
        return entry if isinstance(entry, dict) else {"metric": entry}

    def added_names(self, entry: Dict[str, Any]) -> bool:
        """Whether native query ``entry`` is a stage whose column names the lowering added."""
        return entry.get("name") in self.added_named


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
    #: A measure column: a measure reference alone, bare or under ``AGG``, or a ``METRIC`` definition.
    of_measure: bool = False
    #: What binding found in it, until the select list settles the names the engine is asked about.
    use: Optional[Use] = None
    #: A reached dataset's rows (``<dataset>.*``): a dimension that shows no column.
    columnless: bool = False
    #: It reads only names ``FROM`` does not capture.
    passed_only: bool = False
    key: str = ""
    native: Optional[str] = None  # its native entry's alias, once placed: never the SQL alias but as written
    entry: str = ""
    index: int = -1
    #: Written in the statement: its entry is placed at it.
    shown: bool = True
    #: Its duplicate-sensitive aggregates outside ``AGG(…)``, as written; ``staged`` over its join's raw rows, and
    #: ``shown`` as written there when its alias only keeps its output name.
    aggregates: List[str] = []
    staged: bool = False
    shown_as: Optional[str] = None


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
            if listed == "dimensions" and dataset_star_of(entry.get("field", "")) is not None:
                continue  # a dataset dimension shows no column
            key = (listed, entry.get("alias"), entry.get("field"), entry.get("granularity"), entry.get("metric"))
            if "alias" in entry or key not in seen:
                seen.add(key)
                position += 1
    raise AssertionError(f"{item.name} has no entry in its native query")


def _count(count: Optional[int | Positional]) -> Optional[int]:
    """A row count as written; a placeholder left unbound has none."""
    if isinstance(count, Positional):
        raise SlayerSqlParameterError(reason=f"no value for the placeholder ${count.number}")
    return count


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


def _kids(node: Any) -> List[Any]:
    if isinstance(node, (tuple, list)):
        return list(node)
    if isinstance(node, BaseModel):
        return [getattr(node, f) for f in type(node).model_fields]
    return []


def _plain_aggregate(node: Any) -> bool:
    """Whether ``node`` is an aggregation of rows: no per-partition call, sort item, ``METRIC`` or ``GROUPING``."""
    return isinstance(node, AggCall) and not partitioned(node) and node.agg.upper() not in ("METRIC", "GROUPING") \
        and node.agg.lower() not in SORT_ITEMS


def _inside_partitions(node: Any) -> bool:
    """Whether every name ``node`` reads stands inside a per-partition aggregate."""
    if isinstance(node, AggCall) and partitioned(node):
        return True
    if isinstance(node, (Ref, DottedRef)):
        return False
    return all(_inside_partitions(c) for c in _kids(node))


def _aggregates_partitions(tree: Any) -> bool:
    """Whether bound ``tree`` aggregates, each of its plain aggregates reading only per-partition values
    (lang/conformance › An aggregate of a per-partition aggregate as a grouping key)."""
    found: List[Any] = []

    def reads_partitions(node: Any) -> bool:
        if _plain_aggregate(node):
            found.append(node)
            return all(_inside_partitions(c) for c in _kids(node))
        return all(reads_partitions(c) for c in _kids(node))

    return reads_partitions(tree) and bool(found)


def _ordinal(tree: Any) -> Optional[int]:
    if isinstance(tree, Literal) and isinstance(tree.value, Decimal) and tree.value == tree.value.to_integral_value():
        return int(tree.value)
    return None


def _reads_column(tree: Any) -> bool:
    return any(isinstance(n, (Ref, DottedRef)) for n in walk_parsed(tree))


def _outside_keys(tree: Any, *, keys: Sequence[Any] = ()) -> List[Any]:
    """The subtrees of ``tree`` outside every subtree equal to one of ``keys``, none read inside an aggregate."""
    if any(tree == k for k in keys):
        return []
    if isinstance(tree, (tuple, list)):
        return [n for t in tree for n in _outside_keys(t, keys=keys)]
    if not isinstance(tree, BaseModel):
        return []
    if isinstance(tree, (GroupingCall, *_AGGREGATES)):
        return [tree]
    return [tree, *(n for f in type(tree).model_fields for n in _outside_keys(getattr(tree, f), keys=keys))]


def _loose_fields(*, item: _Item, keys: Sequence[Any]) -> List[str]:
    """``item``'s fields, as written, read outside every subtree equal to a grouping key."""
    outside, every = _outside_keys(item.tree, keys=keys), _outside_keys(item.tree)
    return [w for w, t in item.fields if not any(t == k for k in keys)
            and (any(t == n for n in outside) or not any(t == n for n in every))]


def _replaced(tree: Any, *, pairs: Sequence[Tuple[Any, Any]]) -> Any:
    """``tree`` with each subtree equal to an ``old`` of ``pairs`` replaced by its ``new``, outermost first; an
    aggregate's input is left as is."""
    hit = next((new for old, new in pairs if tree == old), None) if pairs else None
    if hit is not None:
        return hit
    if isinstance(tree, (tuple, list)):
        return type(tree)(_replaced(t, pairs=pairs) for t in tree)
    if not isinstance(tree, BaseModel) or isinstance(tree, (GroupingCall, *_AGGREGATES)):
        return tree
    return tree.model_copy(update={f: _replaced(getattr(tree, f), pairs=pairs) for f in type(tree).model_fields})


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
    return _replaced(tree, pairs=pairs)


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


def _placeholder_parts(node: Any, found: Dict[str, List[str]]) -> Dict[str, List[str]]:
    """``found`` with each ``{name}`` statement part ``node`` reads: the conditions or expressions reading it, as
    written."""
    if isinstance(node, SqlExpr):
        pieces = written_conjuncts(node) if "{" in node.text else []
        for piece in pieces:
            for name in variable_names(piece):
                found.setdefault(name, []).append(piece)
        node = node.subqueries
    if isinstance(node, (tuple, list)):
        for child in node:
            _placeholder_parts(child, found)
    elif isinstance(node, BaseModel):
        for field in type(node).model_fields:
            _placeholder_parts(getattr(node, field), found)
    return found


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
    if select.source is None and strict and _reads_a_name(select):
        raise UnsupportedSlayerSqlError(construct="FROM", reason="a statement without FROM reading a dataset under "
                                                                 "ossie")
    if select.source is not None:
        _source_problem(select.source, strict=strict)
    exprs = [i.expr for i in select.items if i.expr is not None] + [select.where, select.having, select.qualify]
    exprs += _grouping_exprs(select.group_by.elements if select.group_by is not None else ())
    for expr in exprs:
        _expression_problem(expr, strict=strict)


def _reads_a_name(select: SqlSelect) -> bool:
    """Whether ``select`` reads a column or a dataset (a ``SELECT`` of constants reads none)."""
    exprs = [i.expr for i in select.items if i.expr is not None] + [select.where, select.having, select.qualify]
    return any(isinstance(n, (Ref, DottedRef)) for e in exprs if e is not None for n in walk_parsed(e.tree))


def _key_elements(keys: Sequence[SqlExpr], *, group: GroupBy) -> Tuple[GroupingElement, ...]:
    """A grouping set's keys as elements, each keeping its ``WITH FILL``."""
    written = {id(e.expr): e for e in _key_elements_of(group.elements)}
    return tuple(written.get(id(k), GroupingElement(kind="key", expr=k)) for k in keys)


def _key_elements_of(elements: Sequence[GroupingElement]) -> List[GroupingElement]:
    return [x for e in elements for x in ([e] if e.kind == "key" else _key_elements_of(e.members))]


def _grouping_exprs(elements: Sequence[GroupingElement]) -> List[SqlExpr]:
    return [x for e in elements for x in ([e.expr] if e.expr is not None else _grouping_exprs(e.members))]


def _expression_problem(expr: Optional[SqlExpr], *, strict: bool) -> None:
    for query in expr.subqueries if expr is not None else ():
        _structural_problem(query, strict=strict)


def _source_problem(source: Any, *, strict: bool) -> None:
    if isinstance(source, JoinedTable):
        _source_problem(source.left, strict=strict)
        _source_problem(source.right, strict=strict)
        _expression_problem(source.condition, strict=strict)
    if isinstance(source, DerivedTable):
        _structural_problem(source.query, strict=strict)


def _probe_item(native: Any, item: Any, *, text: str, named: Dict[str, Any], keyed: bool, kept: bool) -> None:
    """Add select item ``item`` to the probe ``native``: a value known to read rows, or one the query groups by
    (``keyed``) and not known to aggregate, as a dimension (a bucket as a time dimension, unless ``kept`` a dimension);
    one the engine is asked about as a metric."""
    use = item.use
    # A time bucket keys the rows a transform reads, its field's reading still asked.
    bucket = isinstance(item.tree, DateTrunc) and (use is None or not (use.aggregate or use.partitioned))
    grouped = keyed and (item.kind == "value" if use is None else not use.aggregate)
    if not bucket and not grouped and not ((item.kind == "value" and not item.partitioned) if use is None else not (
            use.aggregate or use.asked or use.partitioned)):
        native.metrics.append({"metric": text, **named})
    elif isinstance(item.tree, DateTrunc) and not kept:
        native.time_dimensions.append({"field": text_of(item.tree.value), "granularity": item.tree.unit, **named})
    else:
        native.dimensions.append({"field": text, **named})


def _kept_dimension(item: Any) -> bool:
    """Whether select item ``item``, a ``date_trunc`` call, is kept a dimension (``WITH (dimension = TRUE)``)."""
    if not isinstance(item.tree, DateTrunc):
        return False
    try:
        return _SelectLowering.entry_of(item, metric=False)[0] == "dimensions"
    except SlayerError:  # an invalid option is refused where the entry is built
        return False


def _nodes(tree: Any) -> List[Any]:
    """Every node of ``tree``."""
    if isinstance(tree, (tuple, list)):
        return [n for item in tree for n in _nodes(item)]
    if not isinstance(tree, BaseModel):
        return []
    return [tree, *(n for f in type(tree).model_fields for n in _nodes(getattr(tree, f)))]


def _swapped(node: Any, swaps: Mapping[int, Any]) -> Any:
    """``node`` with each subtree whose id ``swaps`` holds replaced by its value, every other subtree kept as it is;
    an expression whose tree changed is spelled as its tree now reads."""
    if id(node) in swaps:
        return swaps[id(node)]
    if isinstance(node, (tuple, list)):
        items = [_swapped(n, swaps) for n in node]
        return type(node)(items) if any(a is not b for a, b in zip(items, node)) else node
    if not isinstance(node, BaseModel):
        return node
    changed = {f: v for f in type(node).model_fields if (v := _swapped(getattr(node, f), swaps)) is not getattr(node, f)}
    if not changed:
        return node
    if isinstance(node, SqlExpr) and "tree" in changed:
        changed.update(text=statement_text(changed["tree"]), masked="", unbound=None)
    return node.model_copy(update=changed)


def _dotted(names: Sequence[SqlName]) -> DottedRef:
    """The reference ``names`` spell."""
    quoted = tuple(n.quoted for n in names)
    return DottedRef(parts=tuple(n.name for n in names), quoted_parts=quoted if any(quoted) else ())


def _valueless(tree: Any) -> Any:
    """``tree`` with each placeholder read as NULL: what a name is read beside before any value is given."""
    if isinstance(tree, Placeholder):
        return Literal(value=None)
    if isinstance(tree, (tuple, list)):
        return type(tree)(_valueless(t) for t in tree)
    if not isinstance(tree, BaseModel):
        return tree
    return tree.model_copy(update={f: _valueless(getattr(tree, f)) for f in type(tree).model_fields})


def _unquoted(text: str) -> str:
    """A string literal's ``text`` holding placeholders, as parameters: each placeholder unquoted, concatenated with
    the text around it."""
    return statement_parameters("'" + text.replace("'", "''") + "'")


def _blamed(asked: Sequence[Asked], refusal: Exception) -> Optional[Asked]:
    """The one of ``asked`` the native query's ``refusal`` names, when it names one."""
    named = getattr(refusal, "name", None) or getattr(refusal, "reference", None)
    if not isinstance(named, str):
        return None
    folded = named.casefold()
    return next((a for a in asked if folded == a.text.casefold() or folded.endswith(f".{a.text.casefold()}")), None)


def _question(asked: Asked) -> str:
    """What the engine is asked about ``asked``: the aggregate call it is read inside, else its own text."""
    context = _probe_text(asked.context) if asked.context is not None else None
    return context or asked.text


def _probe_text(tree: Any) -> Optional[str]:
    """Bound ``tree`` as a native entry the engine reads a name beside; ``None`` when it has no native text."""
    if any(isinstance(n, (OuterRef, GroupingCall)) for n in _nodes(tree)):
        return None
    return text_of(_valueless(tree))


def _probe_entry(entry: Any, *, key: str) -> Any:
    """A stage's entry with each placeholder of its text read as NULL."""
    text = entry if isinstance(entry, str) else entry.get(key)
    if not isinstance(text, str) or "{" not in text:
        return entry
    try:
        valueless = text_of(_valueless(parse_expr(text)))
    except ValueError:
        return entry
    return valueless if isinstance(entry, str) else {**entry, key: valueless}


def _probe_stage(stage: Dict[str, Any]) -> Dict[str, Any]:
    """``stage`` as the engine reads a name over it: its columns, no rows kept, cut or ordered."""
    out = {k: v for k, v in stage.items() if k not in ("filters", "order", "limit", "offset")}
    for listed, key in (("dimensions", "field"), ("time_dimensions", "field"), ("metrics", "metric")):
        if listed in out:
            out[listed] = [_probe_entry(e, key=key) for e in out[listed]]
    return out


def _stage_source(stage: str, *, names: Sequence[str], keys: Sequence[str]) -> Source:
    return Source(population=stage, columns=[Column(name=n, value=column_ref(stage, name=k))
                                             for n, k in zip(names, keys)])


def _metric_columns(dataset: CatalogDataset, *, alias: str) -> List[Column]:
    """``dataset``'s metrics as columns of ``alias``: a measure each, save one that aggregates nothing, which is a
    per-row value."""
    out = []
    for m in dataset.measures:
        ref = column_ref(alias, name=m.name)
        if m.aggregates:
            out.append(Column(name=m.name, measure=Measure(name=m.name, definition=ref.model_copy(
                update={"evaluated": True}), dataset=dataset), unlisted=m.hidden))
        else:
            out.append(Column(name=m.name, value=ref, metric=True, unlisted=m.hidden))
    return out


def _unlisted_fields(dataset: CatalogDataset) -> Set[str]:
    """``dataset``'s hidden fields."""
    return {f.name for f in dataset.listed if f.hidden}


def _field_types(dataset: CatalogDataset) -> Dict[str, str]:
    """``dataset``'s field types, where declared."""
    return {f.name: f.datatype for f in dataset.listed if f.datatype is not None}


def _alias_from(name: str, *, taken: Set[str]) -> str:
    """A fresh alias read from result name ``name``."""
    base = "_".join("".join(c if c.isalnum() else " " for c in name).split()) or "column"
    n = 1
    while f"{base}_{n}".casefold() in taken:
        n += 1
    return f"{base}_{n}"


def _path_like(alias: str) -> bool:
    """Whether a stage column ``alias`` reads as a dotted path, which a stage column cannot carry (until DEV-2962)."""
    return len(name_segments(alias)) > 1


class Lowering:
    """Lowers one statement; holds the stages it emits, the datasource its relations live in, the guards its scalar
    subqueries need and the deprecations it read."""

    def __init__(self, resolver: CatalogResolver, *, conformance: Conformance, data_source: Optional[str],
                 variables: Collection[str] = ()) -> None:
        self.resolver = resolver
        #: The variables every query of the statement binds: those it runs with and its top query's own.
        self.variables = set(variables)
        #: The values it runs with, where given.
        self.values: Dict[str, Any] = dict(variables) if isinstance(variables, Mapping) else {}
        #: Each ``{name}`` look-alike of a string literal, with the query it is in.
        self.look_alikes: List[Tuple[str, Optional[_SelectLowering]]] = []
        #: The queries being lowered, innermost last.
        self.open_queries: List[_SelectLowering] = []
        self.added_named: Set[str] = set()
        #: The aggregation names the statement's datasets declare, folded; read when first asked.
        self._declared: Optional[Set[str]] = None
        #: Each raw-row subquery a ``SELECT`` over a written join was restated over.
        self._raw_rows: List[SqlQuery] = []
        self.written: List[WrittenPart] = []
        self.strict = conformance is Conformance.OSSIE
        self.prefer = data_source
        self.data_source: Optional[str] = None
        #: The first dataset the statement reads: a ``SELECT`` of constants without ``FROM`` is pinned to it.
        self.anchor: Optional[str] = None
        self.stages: List[Dict[str, Any]] = []
        self.guards: List[Guard] = []
        self.warnings: List[Any] = []
        self._warned: Set[str] = set()
        self._models: Optional[List[CatalogModel]] = None
        self._aliases: List[CatalogModel] = []
        self._ctes: Dict[int, Source] = {}
        self._datasets: Dict[Tuple[str, str], CatalogDataset] = {}
        self._keys = 0
        self._relationships = 0
        #: Each select item expression of a ``SELECT`` read over its join's raw rows: its naked aggregates as written;
        #: those given an alias for their output name; each raw-row column's reference as written.
        self._staged_aggregates: Dict[int, List[str]] = {}
        self._staged_shown: Dict[int, str] = {}
        self.respelled: Dict[str, str] = {}
        self.correlations: Dict[str, List[str]] = {}
        #: A ``SELECT`` of constants without ``FROM``: its population until the statement names the dataset it is
        #: pinned to; minted against the statement's names.
        self.unit = mint("unit", taken=())
        #: A list's element in the statement's fixes: a name the statement spells nowhere.
        self.element = "e"
        #: Each stage that is a CTE or an aliased subquery: how the statement names it.
        self.places: Dict[str, str] = {}

    @property
    def naming(self) -> Optional[str]:
        """The datasource a stage's columns are named in: the statement's, else the one it runs with."""
        return self.data_source or self.prefer

    def mark(self) -> Tuple[Any, ...]:
        """What lowering a query adds to the statement, to roll back to."""
        return (len(self.stages), len(self.guards), len(self.warnings), set(self._warned), self.anchor, self.data_source,
                dict(self._ctes), len(self.written), set(self.added_named), dict(self.places))

    def rollback(self, mark: Tuple[Any, ...]) -> None:
        (stages, guards, warnings, warned, self.anchor, self.data_source, ctes, written, self.added_named,
         self.places) = mark
        del self.stages[stages:], self.guards[guards:], self.warnings[warnings:], self.written[written:]
        self._warned, self._ctes = warned, ctes

    def string_literal(self, text: str) -> None:
        """Note each ``{name}`` look-alike in a statement's string literal ``text``."""
        query = self.open_queries[-1] if self.open_queries else None
        self.look_alikes.extend((name, query) for name in look_alike_names(text))

    def look_alike_warnings(self) -> List[VariableInStringWarning]:
        """One warning per variable a string literal spells as ``{name}`` where its query binds it, raised as a
        Python warning too."""
        named = {name: None for name, query in self.look_alikes
                 if name in self.variables or (query is not None and name in query.own_variables)}
        found = [VariableInStringWarning(variable=name, placeholder=f"{{{name}}}") for name in named]
        for warning in found:
            warnings.warn(SlayerVariableInStringWarning(warning), stacklevel=outside_stacklevel())
        return found

    def key(self) -> str:
        """A result key no other column of the statement has, a stage's included."""
        self._keys += 1
        return f"_{self._keys}"

    def relationship(self) -> str:
        """A query-local relationship name no other of the statement has."""
        self._relationships += 1
        return f"sql_rel_{self._relationships}"

    def tuple_alias(self) -> str:
        """A join alias no relation of the statement has: a decorrelated subquery's tuples, or a stage joined onto
        its enclosing query."""
        self._relationships += 1
        return f"_sql_{self._relationships}"

    # ---- a plain aggregate over raw rows -----------------------------------------
    def staged(self, query: SqlQuery, *, column_of: Callable[[Any], Optional[int]]) -> Optional[SqlQuery]:
        """``query`` read over its join's raw rows when it holds a naked duplicate-sensitive aggregate over it
        (``column_of``: the join's column a reference names); else ``None``."""
        staged = staged_join(query, mint=self._rows_name, column_of=column_of)
        if staged is None:
            return None
        for i, item in enumerate(staged.query.body.items):
            if i in staged.aggregates:
                self._staged_aggregates[id(item.expr)] = staged.aggregates[i]
            if i in staged.shown:
                self._staged_shown[id(item.expr)] = staged.shown[i]
        self.respelled.update(staged.columns)
        self._raw_rows.append(staged.rows)
        return staged.query

    def raw_rows(self, query: SqlQuery) -> bool:
        """Whether ``query`` is a raw-row subquery the lowering wrote."""
        return any(query is q for q in self._raw_rows)

    def _rows_name(self, taken: Set[str]) -> str:
        name, n = "_rows", 0
        while name.casefold() in taken:
            n += 1
            name = f"_rows{n}"
        return name

    def aggregates_of(self, expr: SqlExpr) -> List[str]:
        """``expr``'s duplicate-sensitive aggregates outside ``AGG(…)``, as written."""
        return self._staged_aggregates.get(id(expr)) or naked_aggregates(expr.tree)

    def is_staged(self, expr: SqlExpr) -> bool:
        return id(expr) in self._staged_aggregates

    def shown_as(self, expr: SqlExpr) -> Optional[str]:
        """How a staged item whose text or alias the staging changed is shown: as written."""
        return self._staged_shown.get(id(expr))

    # ---- the conformance -------------------------------------------------------
    def reading(self, construct: str, clause: str, reason: str, hint: Optional[str]) -> None:
        """A form only ``slayer`` reads: refused under ``ossie``."""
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
        """Under ``ossie``, every expression is Ossie Layer 1."""
        if self.strict and expr is not None:
            problem = read_expression(expr.outer_text)
            if problem is not None:
                raise OssieL2RefusalError(construct=expr.text, clause=clause, reason=problem,
                                          hint="Write it in Ossie Layer 1, or run it under the slayer conformance")

    # ---- statements --------------------------------------------------------------
    async def describe(self, statement: SqlDescribe) -> Conversion:
        """``DESCRIBE``: the relation's listed fields, its measures, then its relationships."""
        dataset = await self.resolver.listed(await self.dataset(statement.relation))
        rows = [(f.name, (f.datatype or DataType.STRING.value).upper(), f.description)
                for f in dataset.listed if not f.hidden]
        rows += [(m.name, f"{(m.datatype or DataType.STRING.value).upper()} MEASURE", m.description)
                 for m in dataset.measures]
        for edge in dataset.relationships:
            pairs = " AND ".join(f"{a} = {b}" for a, b in zip(edge.from_columns, edge.to_columns))
            cardinality = (edge.cardinality or _MANY_TO_ONE).upper()
            rows.append((edge.name, f"{cardinality} RELATIONSHIP TO {edge.model}.{edge.to} ON {pairs}",
                         edge.description))
        columns = [OutputColumn(name=n, position=i, datatype=DataType.STRING) for i, n in enumerate(DESCRIBE_COLUMNS)]
        return Conversion(queries=[], columns=columns, data_source=dataset.data_source,
                          rows=[dict(zip(DESCRIBE_COLUMNS, row)) for row in rows])

    async def statement(self, query: SqlQuery) -> Conversion:
        _structural_problem(query, strict=self.strict)
        self.unit = mint("unit", taken=text_words(query.model_dump_json()))
        self.element = element_alias(statement_text(query))
        try:
            final, outputs = await self.query(query, scope=(), top=True)
        except CorrelationRefused as refused:
            raise refused.error from None
        assert final is not None
        if self.anchor is None and any(e.get("population") == self.unit for e in [*self.stages, final]):
            await self.unit_anchor()
        guards = [g.model_copy(update={"queries": self.pinned(g.queries)}) for g in self.guards]
        return Conversion(queries=self.pinned([*self.stages, final]), columns=outputs, data_source=self.data_source,
                          guards=guards, warnings=[*self.warnings, *self.look_alike_warnings()],
                          added_named=sorted(self.added_named),
                          parts=self.written, strict=self.strict, respelled=self.respelled,
                          correlations=self.correlations, element=self.element,
                          placeholders=_placeholder_parts(query, {}), places=self.places)

    def pinned(self, entries: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """``entries`` with each ``SELECT`` of constants without ``FROM`` pinned to the statement's first dataset:
        dimensionless, it is one row whatever that dataset holds."""
        if all(e.get("population") != self.unit for e in entries):
            return entries
        return [{**e, "population": self.anchor} if e.get("population") == self.unit else e for e in entries]

    async def unit_anchor(self) -> None:
        """A statement reading no dataset: any dataset of its one datasource anchors it."""
        models = [m for m in await self.models() if m.datasets]
        sources = sorted({m.data_source for m in models})
        if len(sources) != 1:
            reason = "a statement reading no dataset in an empty catalog" if not sources else (
                f"a statement reading no dataset in a catalog of several datasources ({', '.join(sources)})")
            raise UnsupportedSlayerSqlError(construct="FROM", reason=reason)
        dataset = await self.resolver.dataset(model=models[0], name=models[0].datasets[0])
        self.anchor, self.data_source = dataset.name, dataset.data_source

    async def query(self, query: SqlQuery, *, scope: Tuple[_Cte, ...], top: bool, outer: Optional[OuterScope] = None,
                    outermost: bool = False, stage: Optional[str] = None) -> Lowered:
        """``query`` lowered; ``outermost`` reads its select list as the outermost statement's (an input of its set
        operation); a ``SELECT`` that is no composed subquery is a stage named ``stage``."""
        scope = await self.ctes(query, scope=scope)
        if isinstance(query.body, SqlSelect):
            return await _SelectLowering(self, query, scope=scope, top=top, outer=outer, outermost=outermost,
                                         stage=stage).run()
        return await self.compound(query, scope=scope, top=top, stage=stage)

    async def ctes(self, query: SqlQuery, *, scope: Tuple[_Cte, ...]) -> Tuple[_Cte, ...]:
        """``scope`` plus ``query``'s CTEs, each lowered once, in ``WITH`` order."""
        for cte in query.ctes:
            source = self._ctes.get(id(cte))
            if source is None:
                source = (await self.query(cte.query, scope=scope, top=False, stage=cte.name.name))[1]
                self._ctes[id(cte)] = source
                self.place(source, kind="CTE", name=cte.name)
            scope = (*scope, _Cte(name=cte.name, source=source))
        return scope

    async def subquery_rows(self, query: SqlQuery, *, scope: Tuple[Any, ...], outer: OuterScope,
                            empty: bool = False, tuples: Optional["Tuples"] = None) -> SubqueryRows:
        """A subquery's result rows, one column per select item then one per correlation key; with ``empty`` its
        rows over no input (its correlations read as false). With ``tuples``, its enclosing query's columns it reads
        are those of the distinct outer tuples joined into its ``FROM``, each a key compared null-safely."""
        if isinstance(query.body, SqlSelect):
            scope = await self.ctes(query, scope=scope)
            query = query.model_copy(update={"ctes": ()})
            if tuples is not None:
                body: SqlSelect = query.body
                operand = _Prebuilt(operand=tuples.operand)
                joined = operand if body.source is None else JoinedTable(kind="cross", left=body.source, right=operand)
                query = query.model_copy(update={"body": body.model_copy(update={"source": joined})})
            lowering = _SelectLowering(self, query, scope=scope, top=False, outer=outer, empty=empty,
                                       keyed=tuples.keys if tuples is not None else ())
            source = (await lowering.run())[1]
            return SubqueryRows(source=source, width=len(lowering.items), keys=lowering.correlated,
                                unique=lowering.unique, aggregated=lowering.aggregates,
                                null_safe=lowering.null_safe if lowering.keyed else 0)
        if tuples is not None:
            refuse_correlation(statement_text(query), "a correlated set operation")
        source = (await self.query(query, scope=scope, top=False))[1]
        return SubqueryRows(source=source, width=len(source.columns))

    async def relation(self, source: Any, *, scope: Tuple[_Cte, ...],
                       extensions: Sequence[Dict[str, Any]] = ()) -> Source:
        """``source`` as a relation; a joined one's operands carry the query's ``extensions`` of their datasets."""
        if isinstance(source, (JoinedTable, _Prebuilt)):
            return await _Joining(self, scope=scope, extensions=extensions).source(source)
        if isinstance(source, DerivedTable):
            inner = (await self.query(source.query, scope=scope, top=False))[1]
            if source.alias is not None:
                self.place(inner, kind="subquery", name=source.alias)
            names = [(source.alias,)] if source.alias is not None else []
            return inner.named(source.alias, names=names)
        table: TableName = source
        if len(table.parts) == 1:
            cte = next((c for c in reversed(scope) if same_name(table.parts[0], c.name.name)), None)
            if cte is not None:
                return cte.source.named(table.alias, names=[(cte.name,)])
            if await self.names_spine(table.parts[0]):
                return (await self.spine_source()).named(table.alias, names=[(table.parts[0],)])
        elif await self.names_datasource_spine(table.parts):
            sources = {m.data_source for m in self._aliases if same_name(table.parts[0], m.name)}
            if len(sources) == 1:  # a wire name covering several datasources is narrowed as a bare name is
                self.claim_source(sources.pop(), written=written_name(table.parts))
            return (await self.spine_source()).named(table.alias, names=[(table.parts[1],), tuple(table.parts)])
        dataset = await self.dataset(table.parts, ctes=[c.name.name for c in scope])
        self.claim(dataset, written=written_name(table.parts))
        names = self.relation_names(dataset, table.parts)
        return (await self.dataset_source(dataset)).named(table.alias, names=names)

    @staticmethod
    def relation_names(dataset: CatalogDataset, written: Sequence[SqlName]) -> List[Tuple[SqlName, ...]]:
        """The names qualifying ``dataset``'s columns: its own, its model's, and the alias of its model it was
        ``written`` by."""
        model, name = SqlName(name=dataset.model), SqlName(name=dataset.name)
        names = [(name,), (model, name)]
        if len(written) == 2 and not same_name(written[0], dataset.model):
            names.append((written[0], name))
        return names

    async def dataset_source(self, dataset: CatalogDataset) -> Source:
        """``dataset`` as a relation: its fields and measures, and the names a native query reaches from it."""
        unlisted, types = _unlisted_fields(dataset), _field_types(dataset)
        columns = [Column(name=f, value=column_ref(dataset.name, name=f), unlisted=f in unlisted,
                          datatype=types.get(f)) for f in dataset.fields]
        columns += _metric_columns(dataset, alias=dataset.name)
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

    async def names_datasource_spine(self, parts: Sequence[SqlName]) -> bool:
        """Whether ``<datasource>.time_spine`` names the built-in time spine: no model or alias of that name holds a
        dataset of the spine's name."""
        if len(parts) != 2 or not same_name(parts[1], TIME_SPINE_DATASET):
            return False
        models = await self.models()
        if not any(same_name(parts[0], m.name) for m in self._aliases):
            return False
        return not any(same_name(parts[0], m.name) and any(same_name(parts[1], d) for d in m.datasets)
                       for m in (*models, *self._aliases))

    async def spine_source(self) -> Source:
        """The built-in time spine as a relation: its one field, and every dataset reached from it."""
        spine = CatalogDataset(model="", name=TIME_SPINE_DATASET, data_source="", fields=[TIME_SPINE_FIELD])
        column = Column(name=TIME_SPINE_FIELD, value=column_ref(TIME_SPINE_DATASET, name=TIME_SPINE_FIELD))
        return Source(population=TIME_SPINE_DATASET, dataset=spine, columns=[column],
                      reachable=[d for m in await self.models() for d in m.datasets])

    def claim(self, dataset: CatalogDataset, *, written: str) -> None:
        """The statement's datasource is ``dataset``'s; a statement over two is refused."""
        self.claim_source(dataset.data_source, written=written)

    def claim_source(self, data_source: str, *, written: str) -> None:
        """The statement's datasource is ``data_source``; a statement over two is refused."""
        if self.data_source is not None and data_source != self.data_source:
            raise UnsupportedSlayerSqlError(
                construct=written,
                reason=f"a statement over two datasources, {self.data_source!r} and {data_source!r}")
        self.data_source = data_source

    @property
    def cached_models(self) -> Optional[List[CatalogModel]]:
        """The models read so far, if any."""
        return self._models

    async def models(self) -> List[CatalogModel]:
        if self._models is None:
            models = await self.resolver.models()
            if self.prefer is not None:
                models = [m for m in models if m.data_source == self.prefer]
            self._models = [m for m in models if not m.alias]
            self._aliases = [m for m in models if m.alias]
        return self._models

    async def one_datasource(self, found: List[Tuple[CatalogModel, str]]) -> List[Tuple[CatalogModel, str]]:
        """``found`` narrowed to the datasource the native rule chooses, when it spans several."""
        if len({m.data_source for m, _ in found}) <= 1:
            return found
        chosen = await self.resolver.bare_data_source(found[0][1])
        return [(m, d) for m, d in found if m.data_source == chosen] or found

    async def dataset(self, parts: Sequence[SqlName], *, ctes: Sequence[str] = ()) -> CatalogDataset:
        """Dataset ``parts`` names; ``ctes`` are the CTE names in scope, a guess for a name naming nothing."""
        written = written_name(parts)
        models = await self.models()
        if len(parts) == 2:
            named = [m for m in models if same_name(parts[0], m.name)]
            aliased = [m for m in self._aliases if same_name(parts[0], m.name)]
            # A same-named model is read first, per dataset; an alias may cover several datasources.
            found = [(m, d) for m in named for d in m.datasets if same_name(parts[1], d)] or await self.one_datasource(
                [(m, d) for m in aliased for d in m.datasets if same_name(parts[1], d)])
            candidates = list(dict.fromkeys(f"{m.name}.{d}" for m in (*named, *aliased) for d in m.datasets))
        elif len(parts) == 1:
            found = [(m, d) for m in models for d in m.datasets if same_name(parts[0], d)]
            candidates = [f"{m.name}.{d}" for m, d in found]
            found = await self.one_datasource(found)
        else:
            found, candidates = [], []
        exact = [(m, d) for m, d in found if d == parts[-1].name]
        if len(found) > 1 and len({d for _, d in found}) > 1 and len(exact) == 1:
            found = exact  # the exact spelling wins over another spelling of it
        if len(found) > 1:
            raise SlayerSqlRelationError(name=written, candidates=candidates, ambiguous=True)
        if not found:
            raise await self.unknown_relation(parts, ctes=ctes)
        model, name = found[0]
        dataset = await self.resolver.dataset(model=model, name=name)
        self.anchor = self.anchor or dataset.name
        return dataset

    async def named(self, name: SqlName) -> Optional[CatalogDataset]:
        """The one dataset of the statement's datasource bare ``name`` names, its exact spelling first; else ``None``."""
        found = [(m, d) for m in await self.models() if self.data_source in (None, m.data_source)
                 for d in m.datasets if same_name(name, d)]
        exact = [(m, d) for m, d in found if d == name.name]
        found = exact if len(exact) == 1 else found
        if len(found) != 1:
            return None
        return await self.resolver.dataset(model=found[0][0], name=found[0][1])

    async def reached(self, relationship: CatalogRelationship) -> CatalogDataset:
        """The dataset ``relationship`` reaches."""
        return await self.dataset((SqlName(name=relationship.model), SqlName(name=relationship.to)))

    async def declares(self, name: str) -> bool:
        """Whether a dataset of the statement's datasource declares an aggregation ``name``."""
        if self._declared is None:
            source = self.data_source or self.prefer
            self._declared = {n.casefold() for n in await self.resolver.aggregations(source)}
        return name.casefold() in self._declared

    def probe_stages(self) -> List[Dict[str, Any]]:
        """The stages emitted so far as the engine reads a name over them: their columns, no rows kept or cut."""
        return [_probe_stage(stage) for stage in self.stages]

    async def check_call(self, name: str) -> None:
        """Refuse ``name`` when no callable of the statement's datasource has it."""
        await self.resolver.check_call(name, data_source=self.data_source or self.prefer)

    async def refuse_unit(self, unit: str, written: str) -> None:
        """Refuse ``unit`` of the ``date_trunc`` call ``written``, listing the units of the statement's datasource."""
        source = self.data_source or self.prefer
        defined = await self.resolver.granularities(source) if source is not None else []
        units = ", ".join(g.value for g in TimeGranularity)
        own = f"; defined on this datasource: {', '.join(defined)}" if defined else ""
        raise GranularityCallError(f"unknown date_trunc() unit {unit!r} in {written}. Units: {units}{own}.")

    async def unknown_relation(self, parts: Sequence[SqlName], *, ctes: Sequence[str]) -> SlayerSqlRelationError:
        """``parts`` naming no relation: its guess, and the datasets it lists (a ``<model>.<dataset>`` name its model's,
        a bare name those in scope when few), all of the statement's datasource once it has one."""
        assert self._models is not None
        listed_field = await self.list_field(parts) if len(parts) == 2 else None
        if listed_field is not None:
            relation, field = written_name(parts[:1]), written_name(parts)
            spelled = [sql_name_text(p.name, quoted=p.quoted) for p in parts]
            return SlayerSqlRelationError(
                name=field, candidates=[], reason=f"{field} is a list field of {relation}, not a relation",
                suggestion=f"Read its elements with FROM {spelled[0]} CROSS JOIN UNNEST({'.'.join(spelled)}) AS "
                f"{self.element}.")
        models = [m for m in self._models if self.data_source in (None, m.data_source)]
        aliases = [m for m in self._aliases if self.data_source in (None, m.data_source)]
        if len(parts) == 2:
            owners = [m for m in (*models, *aliases) if same_name(parts[0], m.name)]
            listed = await listed_datasets(owners, resolver=self.resolver)
        else:
            listed = await bare_listing(models, resolver=self.resolver) if len(parts) == 1 else []
        guess = relation_guess(parts, models=[*models, *aliases], ctes=ctes)
        return SlayerSqlRelationError(name=written_name(parts), candidates=listed, suggestion=guess)

    async def list_field(self, parts: Sequence[SqlName]) -> Optional[str]:
        """The list field ``<relation>.<field>`` names, when its relation is a dataset."""
        try:
            dataset = await self.dataset(parts[:1])
        except SlayerSqlRelationError:
            return None
        return next((f.name for f in dataset.listed if same_name(parts[1], f.name)
                     and f.datatype == DataType.ARRAY.value), None)

    def place(self, source: Source, *, kind: str, name: SqlName) -> None:
        """Note the stage ``source`` reads as the statement's ``kind`` named ``name``."""
        if self.is_stage(source.population):
            self.places.setdefault(source.population, f"{kind} {sql_name_text(name.name, quoted=name.quoted)}")

    def is_stage(self, population: Any) -> bool:
        """Whether ``population`` names a stage this statement emits."""
        return isinstance(population, str) and any(s["name"] == population for s in self.stages)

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
        if not native.distinct and not native.dimensions and not native.time_dimensions and not native.metrics:
            # Raw rows of only carried measures: a constant column keeps each row.
            native.dimensions = [{"field": "1", "alias": self.key()}]
        chosen = self.fresh_stage(name)
        self.stages.append(native.dump(chosen))
        self.written += native.provenance(chosen)
        return chosen

    def entry_stage(self, entry: Dict[str, Any], *, name: Optional[str] = None) -> str:
        """``entry``, a native query object, as a stage named ``name`` or ``sql_stage_<n>``."""
        name = self.fresh_stage(name)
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
    async def compound(self, query: SqlQuery, *, scope: Tuple[_Cte, ...], top: bool,
                       stage: Optional[str] = None) -> Lowered:
        """A set operation or a parenthesised body, with ``query``'s ordering and row limits over its result, as the
        stage ``stage`` names (a CTE's) when it is one."""
        if any(o.nulls == "default" for o in query.order_by):
            self.extension_reading("NULLS DEFAULT", _ORDER_BY)
        body = query.body
        if isinstance(body, SetOperation):
            left = await self.set_input(body.left, scope=scope, outermost=top, operator=_operator(body))
            right = await self.set_input(body.right, scope=scope, outermost=top, operator=_operator(body))
            entry: Dict[str, Any] = {"operation": body.op.lower(), "all": body.all, "inputs": [left[0], right[0]]}
            return self.combined(entry, names=left[1], keys=left[2], query=query, top=top, stage=stage)
        read, names, keys = await self.set_input(body, scope=scope, outermost=top, operator="a query body")
        return self.combined(self.over(read, keys), names=names, keys=keys, query=query, top=top, stage=stage)

    @staticmethod
    def over(stage: str, keys: Sequence[str]) -> Dict[str, Any]:
        """A native entry reading every column of ``stage``."""
        return Native(population=stage, distinct=False, dimensions=[
            {"field": text_of(column_ref(stage, name=k)), "alias": k} for k in keys]).dump()

    def combined(self, entry: Dict[str, Any], *, names: List[str], keys: List[str], query: SqlQuery,
                 top: bool, stage: Optional[str] = None) -> Lowered:
        """``entry`` ordered and limited as ``query`` says: the final entry at the top, else a stage named ``stage``
        when given."""
        names = result_names(names) if top else names
        order = [self.set_order(item, names=names, keys=keys) for item in query.order_by]
        entry = {**entry, **({"order": order} if order else {})}
        for key, value in (("limit", _count(query.limit)), ("offset", _count(query.offset))):
            if value is not None:
                entry[key] = value
        if top:
            return entry, [OutputColumn(name=n, position=i) for i, n in enumerate(names)]
        return None, _stage_source(self.entry_stage(entry, name=stage), names=names, keys=keys)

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


class _SelectArgs(BaseModel):
    """What a ``SELECT``'s lowering starts from, to start it again."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    owner: Lowering
    query: SqlQuery
    scope: Tuple[Any, ...]
    top: bool
    outer: Optional[OuterScope] = None
    outermost: bool
    empty: bool
    group_by: Optional[GroupBy] = None
    absent: Sequence[SqlExpr]
    keyed: Sequence[Tuple[Any, OuterRef]]
    stage: Optional[str] = None


class _Relowering(BaseModel):
    """How a ``SELECT`` lowers again: the subqueries decorrelated and nulled, and whether it joins its population."""

    model_config = ConfigDict(frozen=True)

    decorrelated: FrozenSet[str] = frozenset()
    nulled: FrozenSet[str] = frozenset()
    joined: bool = False


class _SelectLowering:
    """One ``SELECT`` with its query's ordering, row limits, settings and extensions; a stage named ``stage`` unless
    it is composed into its reader. Inside a subquery, each correlation with ``outer`` (an equality with one of its
    columns) becomes a key of its rows, false over ``empty`` input, and every column is named by its ``key``;
    ``group_by`` is one grouping set of the statement, the keys of the others ``absent``."""

    def __init__(self, owner: Lowering, query: SqlQuery, *, scope: Tuple[Any, ...], top: bool,
                 outer: Optional[OuterScope] = None, outermost: bool = False, empty: bool = False,
                 group_by: Optional[GroupBy] = None, absent: Sequence[SqlExpr] = (),
                 keyed: Sequence[Tuple[Any, OuterRef]] = (), relowering: Optional[_Relowering] = None,
                 stage: Optional[str] = None) -> None:
        self._args = _SelectArgs(owner=owner, query=query, scope=scope, top=top, outer=outer, outermost=outermost,
                                 empty=empty, group_by=group_by, absent=absent, keyed=keyed, stage=stage)
        again = relowering or _Relowering()
        #: The subqueries lowered over the distinct tuples of this query's columns they read (``SubqueryLowering``).
        self.decorrelated = again.decorrelated
        #: The subqueries correlated on a key this grouping set does not hold: lowered over no rows.
        self.nulled = again.nulled
        #: Its relation lowered as a joined population, each subquery's stage joined onto it.
        self.joined = again.joined or bool(again.decorrelated)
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
        #: Each relationship a correlated subquery lowered to, by name: its outer columns as written, and their trees.
        self.correlated_on: Dict[str, List[Tuple[str, Any]]] = {}
        self.guards: List[PendingGuard] = []
        self.where_filters: List[Tuple[Any, int]] = []
        self.conjunct: Optional[int] = None
        self.expr: Optional[SqlExpr] = None
        self.subqueries = SubqueryLowering(self)
        #: Each correlation: the inner key tree and the enclosing query's column it equals; the leading ``null_safe``
        #: ones are the enclosing query's tuples, compared null-safely.
        self.correlations: List[Tuple[Any, OuterRef]] = list(keyed)
        self.null_safe = len(keyed)
        #: The population of ``FROM`` alone, as the distinct tuples of a decorrelated subquery read it.
        self.base: Any = None
        #: Its values outside ``WHERE`` read its enclosing query's tuples.
        self.tuples_read = False
        #: Each correlation key of the rows this query returns: its column, and the enclosing column it equals.
        self.correlated: List[Tuple[str, OuterRef]] = []
        self.unique = False
        self.aggregates = False
        self.aliases: Dict[str, Tuple[str, Optional[bool]]] = {}
        #: Each select alias: the name its native entry gets.
        self.entry_names: Dict[str, str] = {}
        self.settings: Dict[str, Any] = {}
        self.extensions: List[Dict[str, Any]] = []
        #: Each condition this query's filters bind, by its native text: as written.
        self.conditions: Dict[str, str] = {}
        self.named_keys: Set[int] = set()
        #: Its ``QUALIFY`` holds conditions: its rows are read only after them.
        self.qualified = False
        #: Each grouping key ``WITH FILL``: its tree and its fill set's values, ``None`` for its own.
        self.filled: List[Tuple[Any, Any]] = []

    @property
    def keyed_entries(self) -> bool:
        """Whether every native entry is named by its ``key``: inside a subquery of an expression or a grouping set."""
        return self.outer is not None or bool(self.absent)

    def tuples(self, query: SqlQuery) -> Optional[Tuples]:
        """The distinct tuples of this query's columns ``query`` reads by name, a stage over ``FROM`` alone; ``None``
        when it reads none."""
        names = _names_read(query)
        columns = [c for c in self.source.columns if c.measure is None and c.name.casefold() in names]
        if not columns:
            return None
        keys = [self.owner.key() for _ in columns]
        native = Native(population=self.base, dimensions=[
            {"field": text_of(c.value), "alias": k} for c, k in zip(columns, keys)])
        stage = self.owner.stage(native)
        alias = self.owner.tuple_alias()
        operand = _Operand(name=stage, alias=alias, columns=[
            c.model_copy(update={"value": column_ref(alias, name=k), "alias": alias, "outer": True})
            for c, k in zip(columns, keys)])
        return Tuples(operand=operand, keys=[(column_ref(alias, name=k), OuterRef(value=c.value, written=c.name))
                                             for c, k in zip(columns, keys)])

    @property
    def outer_scope(self) -> OuterScope:
        """This query's relation, as the enclosing scope of a subquery it holds."""
        return OuterScope(source=self.source, parent=self.outer)

    def binder(self, clause: str, *, conjunct: Any = None, own: Optional[str] = None) -> Binder:
        binder = Binder(self.source, clause=clause, reading=self.owner.reading, outer=self.outer,
                        subqueries=self.subqueries.lower, conjunct=conjunct, aliases=self.aliases, own=own,
                        fills=self.fill_values, strings=self.owner.string_literal,
                        strict=self.owner.strict, calls=self.owner.check_call, element=self.owner.element)
        binder.declares = self.owner.declares
        binder.units = self.owner.refuse_unit
        binder.unit_values = self.refuse_unit_value
        binder.datasets = self.owner
        return binder

    def refuse_unit_value(self, name: str, scalar: str) -> None:
        """Refuse placeholder ``name``, a unit of ``scalar``, when the value it runs with is no unit: as a literal
        of that value is refused."""
        values = {**(self.settings.get("variables") or {}), **self.owner.values}
        problem = unit_problem(scalar, values[name]) if name in values else None
        if problem is not None:
            start = self.expr.start if self.expr is not None else 0
            raise SlayerSqlSyntaxError(detail=f"{{{name}}} is {values[name]!r}: {problem}", position=start)

    async def fill_values(self, node: Any) -> Any:
        """A ``WITH FILL FROM (query)``'s values: its one column, as a stage of its rows."""
        assert self.expr is not None
        return await self.fill_stage(self.expr.subqueries[node.index], construct=f"{WITH_FILL} FROM {node.text}")

    async def fill_stage(self, query: SqlQuery, *, construct: str) -> DottedRef:
        """A fill query's one column, as a stage of its rows."""
        try:
            source = (await self.owner.query(query, scope=self.scope, top=False))[1]
        except SlayerSqlColumnError as unknown:
            read = parse_expr(unknown.name)
            if not isinstance(read, (Ref, DottedRef)) or resolve(self.source, read).column is None:
                raise
            raise MeasureTypeError(construct=construct, clause=_SELECT, reason=f"a fill query reads its own rows; "
                                   f"{unknown.name} is a column of the enclosing statement",
                                   hint="Fill from an uncorrelated query") from None
        if len(source.columns) != 1:
            raise SubqueryShapeError(construct=construct,
                                     reason=f"a fill query returns one column, this returns {len(source.columns)}")
        stage, keys = self.owner.materialized(source, operator=WITH_FILL)
        return column_ref(stage, name=keys[0])

    async def bind(self, expr: SqlExpr, clause: str, *, own: Optional[str] = None,
                   defer: bool = False) -> Tuple[Any, Use]:
        tree, use = await self.bind_tree(expr.tree, expr, clause, own=own, defer=defer)
        self.owner.layer1(expr, clause)
        if use.outer:
            refuse_correlation(expr.text, f"a correlation in {clause}")
        return tree, use

    async def bind_tree(self, tree: Any, expr: SqlExpr, clause: str, *, conjunct: Any = None,
                        own: Optional[str] = None, defer: bool = False) -> Tuple[Any, Use]:
        """``tree``, a part of ``expr``, bound in ``clause``; with ``defer`` the names the engine is asked about stay
        asked (``Use.asked``), for the select list to settle together."""
        use = Use()
        previous, self.expr = self.expr, expr
        try:
            binder = self.binder(clause, conjunct=conjunct, own=own)
            bound = await binder.bind(tree, use)
            if use.asked and not defer:
                settle(use, await self.answers(use.asked, binder=binder), clause=clause)
            return bound, use
        finally:
            self.expr = previous

    async def answers(self, asked: Sequence[Asked], *, binder: Binder) -> List[bool]:
        """Whether the native query reads each of ``asked`` as an aggregate; one it does not read is refused as the
        column error naming it as written."""
        try:
            return await self.ask([_question(a) for a in asked])
        except SlayerError as refusal:
            blamed = _blamed(asked, refusal)
            if blamed is None:
                try:  # a select item's own refusal is raised where the statement runs, placed at it
                    return await self.ask([_question(a) for a in asked], alone=True)
                except SlayerError:
                    blamed = await self.unread_alone(asked)
            described = await binder.unread(blamed, refusal) if blamed is not None else None
            if described is None:
                raise
            raise described from None

    async def unread_alone(self, asked: Sequence[Asked]) -> Optional[Asked]:
        """The first of ``asked`` the native query does not read beside no select item."""
        for one in asked:
            try:
                await self.ask([_question(one)], alone=True)
            except SlayerError:
                return one
        return None

    async def ask(self, texts: Sequence[str], *, alone: bool = False) -> List[bool]:
        return await self.owner.resolver.aggregate_valued(
            texts, query=self.probe(alone=alone), stages=self.owner.probe_stages(),
            data_source=self.owner.data_source or self.owner.prefer)

    def probe(self, *, alone: bool = False) -> Dict[str, Any]:
        """The native query the engine reads a name in: this query's population, ``EXTEND`` entries, relationships
        and (unless ``alone``) select items."""
        native = self.native(filters=[])
        keys = self.probe_keys()
        for i, item in enumerate(() if alone else self.items):
            text = _probe_text(item.tree) if item.tree is not None and not item.columnless else None
            if text is None:
                continue
            name = self.entry_names.get(item.alias) if item.alias is not None else None
            _probe_item(native, item, text=text, named={"alias": name} if name is not None else {}, keyed=i in keys,
                        kept=_kept_dimension(item))
        out = native.dump()
        if "ontology" in self.settings:
            out["ontology"] = self.settings["ontology"]
        values = {**(self.settings.get("variables") or {}), **self.owner.values}
        if values:  # what a definition the statement reads binds its placeholders to
            out["variables"] = values
        return out

    def probe_keys(self) -> Set[int]:
        """The positions of the select items this query groups by, read from its syntax: those ``GROUP BY`` names by
        ordinal, select alias or text; with no ``GROUP BY``, every item of a ``DISTINCT``."""
        if self.group is None:
            return set(range(len(self.items))) if self.select.distinct else set()
        out: Set[int] = set()
        for expr in _grouping_exprs(self.group.elements):
            number = _ordinal(expr.tree)
            if number is not None:
                out.add(number - 1)
                continue
            tree = expr.tree
            named = SqlName(name=tree.name, quoted=tree.quoted) if isinstance(tree, Ref) else None
            out |= {i for i, item in enumerate(self.items)
                    if (named is not None and item.alias is not None and same_name(named, item.alias))
                    or item.text.casefold() == expr.text.casefold()}
        return out

    @property
    def keyed(self) -> List[Tuple[Any, OuterRef]]:
        """The correlations that key this query's rows (over empty input, only the tuples its values read)."""
        return [] if self.empty and not self.tuples_read else self.correlations

    async def run(self) -> Lowered:
        """Lowered; a subquery whose correlation is not lowered where met is decorrelated and the query lowered
        again."""
        self.owner.open_queries.append(self)
        try:
            while True:
                mark = self.owner.mark()
                try:
                    return await self.lowered()
                except Decorrelate as decorrelate:
                    if decorrelate.host is not self:
                        raise
                    self.owner.rollback(mark)
                    tuples = {decorrelate.key} if decorrelate.tuples else set()
                    self.relowered(_Relowering(decorrelated=self.decorrelated | tuples, nulled=self.nulled,
                                               joined=True))
                except NullCorrelated as null:
                    if null.host is not self:
                        raise
                    self.owner.rollback(mark)
                    self.relowered(_Relowering(decorrelated=self.decorrelated, nulled=self.nulled | null.texts,
                                               joined=self.joined))
        finally:
            self.owner.open_queries.pop()

    def relowered(self, relowering: _Relowering) -> None:
        """This query reset to lower again as ``relowering`` says."""
        a = self._args
        self.__init__(owner=a.owner, query=a.query, scope=a.scope, top=a.top, outer=a.outer, outermost=a.outermost,
                      empty=a.empty, group_by=a.group_by, absent=a.absent, keyed=a.keyed,
                      relowering=relowering, stage=a.stage)

    @property
    def own_variables(self) -> Set[str]:
        """The variables this query's ``WITH (variables = …)`` sets."""
        return set(self.settings.get("variables") or {})

    async def read_source(self) -> None:
        """This query's relation: joined when a decorrelated subquery's stages join onto it, a concept, or ``FROM``."""
        if self.select.source is not None and self.joined:
            # Read by a decorrelated subquery's stages: a joined population each joins onto.
            self.source = await _Joining(self.owner, scope=self.scope, extensions=read_extensions(
                self.query.extensions)).source(self.select.source)
        elif (concept := self.concept_source()) is not None:
            self.source = concept
        elif self.select.source is not None:
            self.source = await self.owner.relation(self.select.source, scope=self.scope,
                                                    extensions=read_extensions(self.query.extensions))

    async def lowered(self) -> Lowered:
        await self.unnested_from()
        if self.select.qualify is not None:
            self.owner.extension_reading(_QUALIFY, _QUALIFY)
        mark = self.owner.mark()
        await self.read_source()
        if await self.read_unnest_calls():  # its FROM gained the UNNEST the calls read
            self.owner.rollback(mark)
            await self.read_source()
        if not self.owner.strict:  # under ossie a path is refused where it is read
            await self.refuse_path_aggregate()
        over_rows = self.owner.staged(self.query, column_of=self.column_of) if self.outer is None else None
        if over_rows is not None:  # a naked aggregate over a written join: read over the join's raw rows
            self.owner.rollback(mark)
            return await self.owner.query(over_rows, scope=self.scope, top=self.top, outermost=self.outermost,
                                          stage=self.stage_name)
        restated = restaged(self.query, is_column=self.is_column)
        if restated is not None:
            return await self.restaged_lowering(restated, mark=mark)
        self.base = self.source.population
        await self.read_extras()
        if not self.plain_group():
            return await self.grouping_sets()
        return await self.clauses_lowered()

    async def restaged_lowering(self, restated: SqlQuery, *, mark: Tuple[Any, ...]) -> Lowered:
        """The query restaged in SQL's clause order, in place of this one."""
        if self.outer is not None or self.keyed:
            raise UnsupportedSlayerSqlError(construct=_QUALIFY if self.select.qualify else "OVER (…)",
                                            reason="a window over a subquery's groups, or QUALIFY needing its rows "
                                                   "first, in a subquery of an expression")
        self.owner.rollback(mark)
        return await self.owner.query(restated, scope=self.scope, top=self.top, outermost=self.outermost,
                                      stage=self.stage_name)

    async def clauses_lowered(self) -> Lowered:
        """The select list and every clause bound, lowered as an aggregated query or as rows."""
        self.refuse_row_keys()
        await self.select_list()
        where = await self.where()
        keys, grouped = await self.group_by()
        having = await self.having()
        qualify = await self.qualify()
        if self.null_safe:
            self.tuples_read = self.reads_tuples([*(i.tree for i in self.items if i.tree is not None), *keys,
                                                  *(having or [])])
        self.settle_literals()
        aggregated = (grouped or having is not None or where[1]
                      or any(i.kind == "aggregate" for i in self.items))
        self.settle_pending(aggregated=aggregated)
        filters = [*self.source.filters, *where[0]]
        if aggregated:
            having = [*(having or []), *qualify] if qualify else having
        else:
            filters += qualify
        filters += [Cmp(op="is not", left=inner, right=Literal(value=None)) for inner, _ in self.keyed[self.null_safe:]]
        if self.empty and self.correlations:
            filters.append(Literal(value=False))
        self.aggregates = aggregated
        if aggregated:
            out = await self.aggregated(keys=keys, explicit=grouped, filters=filters, having=having or [])
        else:
            out = await self.rows(filters=filters)
        self.emit_guards()
        return out

    def refuse_row_keys(self) -> None:
        """Under ``ossie``, a relation's rows (``<relation>.*``) are no grouping key."""
        for expr in _grouping_exprs(self.group.elements if self.group is not None else ()):
            if wildcard_ref(expr.tree):
                self.owner.reading(expr.text, _GROUP_BY, f"a relation's rows as a grouping key {_SLAYER_ONLY}", None)

    def reads_tuples(self, trees: List[Any]) -> bool:
        """Whether ``trees`` read the enclosing query's tuples joined in."""
        alias = self.correlations[0][0].parts[0]
        return any(isinstance(n, DottedRef) and n.parts[0] == alias for t in trees for n in walk_parsed(t))

    def plain_group(self) -> bool:
        """Whether ``GROUP BY`` is one grouping set, made a plain list of its keys; else it holds several."""
        if self.group is None or self.group.all or self.group.plain:
            return True
        sets = grouping_sets(self.group.elements)
        if len(sets) > 1:
            return False
        self.group = GroupBy(elements=_key_elements(keys=sets[0], group=self.group), start=self.group.start)
        return True

    def concept_source(self) -> Optional[Source]:
        """A concept query's ``FROM`` naming no CTE: its concept, kept as written for the rewrite to read."""
        table = self.select.source
        if not isinstance(table, TableName) or len(table.parts) != 1 or table.alias is not None or not any(
                option_key(entry) == "ontology" for entry in (self.query.settings.entries if self.query.settings else ())):
            return None
        if any(same_name(table.parts[0], c.name.name) for c in self.scope):
            return None
        return Source(population=table.parts[0].name, columns=[], qualifiers=[(table.parts[0],)])

    def settle_literals(self) -> None:
        """A root-less statement of literals only is one row: each item a metric, over the dataset it is pinned to."""
        if self.source.population is None and all(i.kind == "value" and not _reads_column(i.tree) for i in self.items):
            self.source = self.source.model_copy(update={"population": self.owner.unit})
            for item in self.items:
                item.kind = "aggregate"

    async def read_extras(self) -> None:
        """Read the query's settings and ``EXTEND`` entries, extending its relation."""
        query = self.query
        if query.settings is not None:
            self.owner.extension_reading(_WITH_OPTIONS, "WITH")
        self.settings, deprecated = read_settings(query.settings, top=self.top)
        if deprecated and not self.owner.warned(DEPRECATED_SETTING):
            self.owner.warnings.append(deprecated_input(
                "the setting native_names", self.without_the_setting(), removal="3.0"))
        if self.top:
            self.owner.variables |= self.own_variables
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

    def without_the_setting(self) -> str:
        """What to write in place of the deprecated setting: nothing, and for each construct of this query it used to
        read differently, that construct's spelling."""
        spellings = [f"{_unquoted(text)} for '{text}'" for text in dict.fromkeys(
            n.value for n in _nodes(self.query) if isinstance(n, Literal) and isinstance(n.value, str)
            and look_alike_names(n.value))]
        aliases = [i.alias for i in self.select.items if i.alias is not None]
        metrics = self.source.dataset.model_metrics if self.source.dataset is not None else []
        clauses = [i.expr for i in self.select.items] + [self.select.where, self.select.having, self.select.qualify]
        clauses += _grouping_exprs(self.group.elements if self.group is not None else ())
        captured = dict.fromkeys(
            n.name for e in clauses if e is not None for n in _nodes(e.tree)
            if isinstance(n, Ref) and not n.evaluated and self.is_column(SqlName(name=n.name, quoted=n.quoted))
            and (any(same_name(SqlName(name=n.name, quoted=n.quoted), a.name) for a in aliases)
                 or any(same_name(SqlName(name=n.name, quoted=n.quoted), m) for m in metrics)))
        spellings += [f"{sql_name_text(name)} is read as the column of FROM" for name in captured]
        return "the statement without it" + (f" ({'; '.join(spellings)})" if spellings else "")

    # ---- the select list ---------------------------------------------------------
    async def select_list(self) -> None:
        """The select items bound, each alias readable by the others (``lang/relations``): what the engine reads the
        uncaptured names as settles once every item is bound."""
        self.entry_names = self.named_entries()
        self.aliases = {alias: (name, None) for alias, name in self.entry_names.items()}
        for item in self.select.items:
            if item.star is not None:
                await self.star(item)
            else:
                if item.options is not None:
                    self.owner.extension_reading(_WITH_OPTIONS, _SELECT)
                self.items.append(await self.item(item))
        await self.settle_items()
        self.name_items()
        self.aliases = {i.alias: (self.entry_names[i.alias], i.kind == "aggregate")
                        for i in reversed(self.items) if i.alias is not None}

    def named_entries(self) -> Dict[str, str]:
        """Each select alias with the name its native entry gets: its key inside a subquery, else its SQL alias unless
        an earlier alias takes it or a stage column cannot carry it, else a fresh one derived from it."""
        aliases = [i.alias.name for i in self.select.items if i.alias is not None and i.star is None]
        if self.keyed_entries:
            return {alias: self.owner.key() for alias in dict.fromkeys(aliases)}
        taken = {a.casefold() for a in aliases}
        out: Dict[str, str] = {}
        for alias in dict.fromkeys(aliases):
            clash = alias.casefold() in {n.casefold() for n in out.values()} or (
                not self.outermost and _path_like(alias))
            out[alias] = _alias_from(alias, taken=taken) if clash else alias
            taken.add(out[alias].casefold())
        return out

    async def settle_items(self) -> None:
        """Each select item read as the engine reads the names and calls it was asked about."""
        pending = [i for i in self.items if i.use is not None and i.use.asked]
        asked = [a for i in pending for a in (i.use.asked if i.use is not None else [])]
        answers = await self.answers(asked, binder=self.binder(_SELECT)) if asked else []
        for item in self.items:
            use, item.use = item.use, None
            if use is None:
                continue
            count = len(use.asked)
            item.passed_only = not use.fields and any(a.outside and a.reference for a in use.asked)
            settle(use, answers[:count], clause=_SELECT)
            answers = answers[count:]
            item.kind = "aggregate" if use.aggregate else "value"
            item.fields, item.window, item.partitioned = use.fields, use.window, use.partitioned
            item.of_measure = item.of_measure and use.aggregate and not use.fields

    def name_items(self) -> None:
        names = result_names([i.name for i in self.items]) if self.outermost else [i.name for i in self.items]
        for item, name in zip(self.items, names):
            item.name, item.key = name, item.key or self.owner.key()
        self.native_aliases()

    def native_aliases(self) -> None:
        """Each aliased item's native alias: its SQL alias unless an earlier item's alias takes it or a stage column
        cannot carry it, else a fresh one."""
        taken = {i.alias.casefold() for i in self.items if i.alias is not None}
        held: Set[str] = set()
        for item in self.items:
            if item.alias is None:
                continue
            clash = item.alias.casefold() in held or (not self.outermost and _path_like(item.alias))
            item.native = _alias_from(item.alias, taken=taken) if clash else item.alias
            taken.add(item.native.casefold())
            held.add(item.native.casefold())

    async def star(self, item: SelectItem) -> None:
        """The star's fields, then its measure columns; at the top a measure column reads as written in its place."""
        qualifier = item.star or ()
        named = {q for c in self.source.columns if not c.outer for q in c.qualifiers} if self.source.joined else set(
            self.source.qualifiers)
        match = next((q for q in named if len(q) == len(qualifier)
                      and all(same_name(w, n.name) for w, n in zip(qualifier, q))), None)
        written = f"{written_name(qualifier)}.*" if qualifier else "*"
        if qualifier and match is None:
            self.items.append(await self.reached_rows(item, written=written, named=[written_name(q) for q in named]))
            return
        columns = self._starred(match)
        if not columns:
            raise self._empty_star(written)
        for column in sorted(columns, key=lambda c: c.measure is not None or c.metric):
            if column.measure is None:
                self.items.append(_Item(name=column.name, text=column.name, output=column.name, tree=column.value,
                                        kind="value", fields=[(column.name, column.value)]))
            elif self.outermost:
                self.owner.reading(written, _SELECT, "a top-level star reads its measure columns as bare measures only "
                                                     "under the slayer conformance",
                                   "List the columns, evaluating each measure with AGG")
                self.items.append(await self.item(SelectItem(expr=SqlExpr(
                    tree=self._column_ref(column, qualifier=match), text=column.name, start=item.start))))
            else:
                self.items.append(_Item(name=column.name, text=column.name, kind="measure", measure=column.measure))

    async def reached_rows(self, item: SelectItem, *, written: str, named: List[str]) -> _Item:
        """``<dataset>.*`` naming no relation of ``FROM``: the rows of a dataset the native query reaches, a
        dimension showing no column."""
        assert item.star is not None
        parts = (*(n.name for n in item.star), "*")
        tree = DottedRef(parts=parts, quoted_parts=(*(n.quoted for n in item.star), False))
        try:
            bound, _use = await self.bind_tree(tree, SqlExpr(tree=tree, text=written, start=item.start), _SELECT)
        except SlayerSqlColumnError:
            raise SlayerSqlColumnError(name=written, candidates=named,
                                       reason="the star names no relation of FROM") from None
        return _Item(name=written, text=written, tree=bound, kind="value", fields=[(written, bound)], columnless=True)

    def _empty_star(self, written: str) -> SlayerSqlColumnError:
        """A star over a relation with no fields of its own; a composite's names a field its members expose."""
        dataset = self.source.dataset
        name = dataset.name if dataset is not None else "the relation"
        members = dataset.member_fields if dataset is not None else []
        hint = f"; select a field its members expose, such as {members[0]}, or flatten a member" if members else ""
        return SlayerSqlColumnError(name=written, candidates=members,
                                    reason=f"the star reads no column: {name!r} has no fields of its own{hint}")

    def _column_ref(self, column: Column, *, qualifier: Optional[Tuple[SqlName, ...]]) -> Ref | DottedRef:
        """A reference reading ``column`` as a star does: through its relation's qualifier in a join."""
        held = qualifier or (column.qualifiers[0] if self.source.joined and column.qualifiers else None)
        if held is None:
            return Ref(name=column.name, quoted=True)
        parts = (*(n.name for n in held), column.name)
        return DottedRef(parts=parts, quoted=True, quoted_parts=(True,) * len(parts))

    def _starred(self, qualifier: Optional[Tuple[SqlName, ...]]) -> List[Column]:
        """The columns a star reads: one relation's, or every column no join key consumed (each join's keys lead it)."""
        columns = [c for c in self.source.columns if not c.outer]
        if not self.source.joined:
            return columns
        if qualifier is not None:
            return [c for c in columns if qualifier in c.qualifiers]
        return [c for c in columns if not c.consumed]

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
        bound, use = await self.bind(expr, _SELECT, own=alias, defer=True)
        output = alias
        if output is None and isinstance(tree, (Ref, DottedRef)):
            output = name
        key = self.entry_names.get(alias, "") if alias is not None and self.keyed_entries and not any(
            i.alias == alias for i in self.items) else ""
        return _Item(name=name, text=expr.text, alias=alias, output=output, tree=bound, kind="value", use=use,
                     options=item.options, of_measure=isinstance(tree, (Ref, DottedRef)), key=key,
                     aggregates=self.owner.aggregates_of(expr), staged=self.owner.is_staged(expr),
                     shown_as=self.owner.shown_as(expr))

    @staticmethod
    def default_name(expr: SqlExpr) -> str:
        tree = expr.tree
        if isinstance(tree, Ref):
            return tree.name
        if isinstance(tree, DottedRef):
            return tree.parts[-1]
        return expr.unbound or expr.text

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
            return _Item(name=name, text=written, alias=alias, output=alias, tree=bound, kind="aggregate",
                         of_measure=True)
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
                item.kind, item.tree, item.of_measure = "aggregate", item.measure.evaluated(), True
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
        conjuncts = self.conjuncts(expr)
        written = self.written_conditions(expr, conjuncts)
        for i, conjunct in enumerate(conjuncts):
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
                self.conditions.setdefault(text_of(part), written[i])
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
        keys = []
        for element in group.elements:
            if element.expr is None:
                continue
            key = await self.key(element.expr)
            if element.fill:
                self.owner.extension_reading(construct=WITH_FILL, clause=_GROUP_BY)
                self.filled.append((key, await self.filled_values(element)))
            keys.append(key)
        return keys, True

    async def filled_values(self, element: GroupingElement) -> Any:
        """A filled key's ``V``: its ``FROM`` field read as the statement reads it, its ``FROM`` query's one column as a
        stage, else ``None`` (its own values)."""
        assert element.expr is not None
        if element.fill_field is not None:
            bound, use = await self.bind(element.fill_field, _GROUP_BY)
            if use.aggregate or use.outer or not isinstance(bound, (Ref, DottedRef)):
                raise MeasureTypeError(construct=f"{element.expr.text} {WITH_FILL} FROM {element.fill_field.text}",
                                       clause=_GROUP_BY, reason="a fill field is a column the statement reads",
                                       hint=f"Write {WITH_FILL} FROM (<query>) for any other values")
            return bound
        if element.fill_from is None:
            return None
        return await self.fill_stage(element.fill_from, construct=f"{element.expr.text} {WITH_FILL} FROM (…)")

    async def key(self, expr: SqlExpr) -> Any:
        tree = expr.tree
        number = _ordinal(tree)
        if number is not None:
            chosen = self.ordinal(number, clause=_GROUP_BY)
            self.keyed_aggregate(chosen)
            if chosen.kind != "value":
                raise MeasureTypeError(construct=expr.text, clause=_GROUP_BY, reason="it names an aggregate or measure",
                                       hint="Group by fields")
            self.named_keys.add(id(chosen))
            return chosen.tree
        if isinstance(tree, Ref) and not tree.evaluated:
            name = SqlName(name=tree.name, quoted=tree.quoted)
            if find_column(self.source, name, written=tree.name) is None:
                alias = next((i for i in self.items if same_name(name, i.name)), None)
                if alias is not None:
                    self.keyed_aggregate(alias)
                if alias is not None and alias.kind == "value":
                    self.named_keys.add(id(alias))
                    return alias.tree
        bound, use = await self.bind(expr, _GROUP_BY)
        if use.aggregate:
            raise MeasureTypeError(construct=expr.text, clause=_GROUP_BY, reason="an aggregate is no grouping key",
                                   hint="Group by fields; aggregate in the select list")
        self.named_keys.update(id(i) for i in self.items if i.tree == bound)
        return bound

    @staticmethod
    def keyed_aggregate(item: _Item) -> None:
        """A select item ``GROUP BY`` names that aggregates only per-partition values is a grouping key: a dimension,
        which the native query reads or refuses."""
        if item.kind == "aggregate" and item.partitioned and item.tree is not None and _aggregates_partitions(item.tree):
            item.kind = "value"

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
        conjuncts = self.conjuncts(expr)
        written = self.written_conditions(expr, conjuncts)
        for i, conjunct in enumerate(conjuncts):
            tree, use = await self.bind_tree(conjunct, expr, _HAVING, conjunct=conjunct)
            if use.outer:
                refuse_correlation(expr.text, f"a correlation in {_HAVING}")
            for part in _parts(conjunct, tree):
                trees.append(part)
                self.conditions.setdefault(text_of(part), written[i])
        return trees

    def written_conditions(self, expr: SqlExpr, conjuncts: List[Any]) -> List[str]:
        """Each of ``conjuncts``, the conditions of ``expr``, as written."""
        texts = written_conjuncts(expr) if self.outer is None else []
        return texts if len(texts) == len(conjuncts) else [statement_text(c) for c in conjuncts]

    async def unnested_from(self) -> None:
        """A subquery's ``FROM UNNEST(<path>)`` over an enclosing row: the rows that path reaches, correlated with it."""
        table = _leading(self.select.source)
        if not isinstance(table, UnnestTable):
            return
        construct, tree = _unnest_reference(table, kind="cross", owner=self.owner)
        if self.outer is None:
            raise SlayerSqlRelationError(name=construct, candidates=[], reason="UNNEST reads a path of a relation to "
                                                                              "its left or of an enclosing query")
        assert table.alias is not None
        parent = self.outer.source
        path = await resolve_path(source=parent, names=reference_names(tree), datasets=self.owner, walk=True,
                                  element=self.owner.element)
        if path.column is None and path.member is None and len(path.hops) == 1:
            operand, pairs = self.related_rows(table, path=path, construct=construct)
        else:
            operand, pairs = self.parent_rows(table, path=path, tree=tree, construct=construct)
        conjuncts = [Cmp(op="==", left=column_ref(*inner[:-1], name=inner[-1]),
                         right=column_ref(*outer[:-1], name=outer[-1])) for inner, outer in pairs]
        where = self.select.where
        if where is not None:
            conjuncts.append(where.tree)
        tree_where = conjuncts[0] if len(conjuncts) == 1 else BoolOp(op="and", operands=tuple(conjuncts))
        self.select = self.select.model_copy(update={
            "source": _replaced_lead(self.select.source, operand),
            "where": SqlExpr(tree=tree_where, text=statement_text(tree_where), start=table.start,
                             subqueries=where.subqueries if where is not None else ())})
        self.query = self.query.model_copy(update={"body": self.select})

    def parent_rows(self, table: UnnestTable, *, path: Path, tree: Any, construct: str
                    ) -> Tuple[Any, List[Tuple[Tuple[str, ...], ...]]]:
        """``UNNEST`` of an enclosing row's list or longer path: its dataset's row of that key, joined to the path."""
        assert self.outer is not None
        if path.column is not None:
            dataset, head, field = _list_parent(self.outer.source, path.column, tree=tree, construct=construct)
            segments: Tuple[str, ...] = (field,)
        else:
            assert path.relation is not None
            listed = _path_list(path, table=table, tree=tree, construct=construct)
            dataset, head = path.relation.dataset, tuple(n.name for n in path.relation.qualifier)
            segments = (*(e.name for e in path.hops), *((listed,) if listed is not None else ()))
        keys = [f.name for f in dataset.listed if f.primary_key]
        if not keys:
            raise UnsupportedSlayerSqlError(construct=construct, reason="a list of an enclosing row whose dataset "
                                                                        "has no primary key, as a subquery's FROM")
        own = mint("parent", taken=text_words(self.query.model_dump_json()))
        operand = JoinedTable(kind="cross", left=TableName(parts=(SqlName(name=dataset.model), SqlName(
            name=dataset.name)), alias=SqlName(name=own, quoted=True)), right=table.model_copy(update={"args": (
                SqlExpr(tree=DottedRef(parts=(own, *segments), quoted_parts=(True,) * (len(segments) + 1)),
                        text=".".join((own, *segments)), start=table.start),)}))
        return operand, [((own, k), (*head, k)) for k in keys]

    def related_rows(self, table: UnnestTable, *, path: Path, construct: str
                     ) -> Tuple[Any, List[Tuple[Tuple[str, ...], ...]]]:
        """``UNNEST`` of an enclosing row's relationship: the dataset it reaches, keyed on its pairs."""
        assert table.alias is not None and path.relation is not None and path.target is not None
        if table.columns:
            raise SlayerSqlRelationError(name=construct, candidates=[], reason=_RELATIONSHIP_COLUMNS)
        edge, target = path.hops[0], path.target
        operand = TableName(parts=(SqlName(name=target.model), SqlName(name=target.name)), alias=table.alias)
        head = tuple(n.name for n in path.relation.qualifier)
        return operand, [((table.alias.name, t), (*head, f)) for f, t in zip(edge.from_columns, edge.to_columns)]

    async def qualify(self) -> List[Any]:
        """``QUALIFY``'s conditions: native filters, which apply after the windows they read."""
        expr = self.select.qualify
        if expr is None:
            return []
        self.qualified = True
        trees: List[Any] = []
        for conjunct in self.conjuncts(expr):
            tree, use = await self.bind_tree(conjunct, expr, _QUALIFY, conjunct=conjunct)
            if use.outer:
                refuse_correlation(expr.text, f"a correlation in {_QUALIFY}")
            trees.extend(_parts(conjunct, tree))
        return trees

    def rewritten(self, swaps: Mapping[int, Any]) -> None:
        """This query with each node whose id ``swaps`` holds replaced by its value."""
        self.query = _swapped(self.query, swaps)
        self.select = self.query.body
        self.group = _swapped(self.group, swaps)

    def own_unnest_calls(self) -> List[Tuple[str, AggCall]]:
        """Each ``UNNEST`` call of this query's own clauses, with its clause: none of a join condition or a subquery."""
        clauses = [*((_SELECT, i.expr) for i in self.select.items if i.expr is not None), (_WHERE, self.select.where),
                   *((_GROUP_BY, e) for e in _grouping_exprs(self.group.elements if self.group is not None else ())),
                   (_HAVING, self.select.having), (_QUALIFY, self.select.qualify),
                   *((_ORDER_BY, o.expr) for o in self.query.order_by)]
        return [(clause, node) for clause, expr in clauses if expr is not None for node in _nodes(expr.tree)
                if isinstance(node, AggCall) and node.agg.casefold() == "unnest"]

    async def read_unnest_calls(self) -> bool:
        """Refuse an ``UNNEST`` call no callable names as a ``FROM`` item, before any check of it: read as the
        element its fix names, that ``UNNEST`` added to ``FROM``, when every call of the query reads one list.
        Whether it was read."""
        calls = self.own_unnest_calls()
        if not calls:
            return False
        try:
            await self.owner.check_call("unnest")
            return False  # a declared unnest is called
        except UnknownFunctionError:
            pass
        clause, first = calls[0]
        element = self.owner.element
        refused = unnest_call(first, clause=clause, element=element)
        argument = unnest_argument(first)
        if self.select.source is None:
            raise refused
        lists = [await self.listed_by(c) for _, c in calls]
        if lists[0] is None or any(listed != lists[0] for listed in lists):
            raise refused
        joined = f"CROSS JOIN UNNEST({argument}) AS {element}"
        read(refused.carrying(reading(written=text_of(first), read_as=f"{element} with {joined} in FROM")))
        self.rewritten({id(call): Ref(name=element) for _, call in calls})
        table = UnnestTable(args=(SqlExpr(tree=first.source, text=argument, start=self.select.start),),
                            alias=SqlName(name=element), start=self.select.start)
        self.select = self.select.model_copy(update={"source": JoinedTable(kind="cross", left=self.select.source,
                                                                           right=table)})
        self.query = self.query.model_copy(update={"body": self.select})
        return True

    async def listed_by(self, call: AggCall) -> Optional[Tuple[Any, ...]]:
        """The list field ``UNNEST`` of ``call``'s one argument in this query's ``FROM`` reads, however spelled:
        ``None`` when it reads no list, or writes more than the list (``FILTER``, ``DISTINCT``, …) the element drops."""
        tree = call.source
        if call.args or call.kwargs or call.filter is not None or call.distinct or call.order or call.per \
                or not isinstance(tree, (Ref, DottedRef)) or tree.evaluated:
            return None
        with quietly():
            try:
                column = resolve(self.source, tree).column
                if column is not None:
                    listed = column.measure is None and column.datatype == DataType.ARRAY.value
                    return (id(column),) if listed else None
                path = await resolve_path(source=self.source, names=reference_names(tree), datasets=self.owner,
                                          walk=True, element=self.owner.element)
            except SlayerError:
                return None
        target, member, relation = path.target, path.member, path.relation
        if target is None or relation is None \
                or not any(f.name == member and f.datatype == DataType.ARRAY.value for f in target.listed):
            return None
        return relation.alias, relation.dataset.name, *(h.name for h in path.hops), member

    async def refuse_path_aggregate(self) -> None:
        """Refuse each aggregate outside ``AGG(…)`` whose argument reads a path: the rows of ``FROM`` hold no value
        of it (lang/measures › A plain aggregate over a path is refused). Its reading is ``AGG(<aggregate>)``."""
        if self.source.population is None and not self.source.joined:
            return
        while (found := path_aggregate(self.query, is_path=self.is_path)) is not None:
            call, path, expr = found
            read_call = await self.path_aggregate_refusal(call, path=path, expr=expr)
            self.rewritten({id(call): AggOf(argument=read_call)})

    async def path_aggregate_refusal(self, call: AggCall, *, path: Any, expr: SqlExpr) -> AggCall:
        """The refusal of plain aggregate ``call`` reading ``path``, read where it carries its reading: the call with
        the readings inside it made."""
        aggregate, names = text_of(call), reference_names(path)
        item = next((i for i in self.select.items if i.expr is expr), None)
        place = item.alias.name if item is not None and item.alias is not None else expr.text
        head = ".".join(sql_name_text(n.name, quoted=n.quoted) for n in names[:-1])
        read_path, spelled = path, written_name(names)
        headed = self.is_column(names[0])  # a field's path, a list's elements: read from its own relation
        if self.source.joined and not headed and not resolve(self.source, path, outer=self.outer).qualified:
            with noted() as inside:
                reached = await resolve_path(source=self.source, names=names, datasets=self.owner, lenient=True)
            if reached.relation is not None:  # read from the one relation that reaches it
                rest = [sql_name_text(n.name, quoted=n.quoted) for n in reached.rest]
                spelled = reached.relation.spelled(*rest)
                if inside:
                    read_path = _dotted((*reached.relation.qualifier, *reached.rest))
        read_call = _swapped(call, {id(path): read_path})
        read_as = f"AGG({text_of(read_call)})"
        fix = f"Write {read_as} to aggregate the rows the path reaches, each once"
        if await self.reaches_many(names):
            element = self.owner.element
            fix += (f"; or add CROSS JOIN UNNEST({head}) AS {element} to FROM and aggregate "
                    f"{element}.{sql_name_text(names[-1].name, quoted=names[-1].quoted)}")
        read(DistinctDimensionValuesError(
            summary=f"{aggregate} aggregates the rows of FROM, which hold no value of {spelled}.",
            location=place, suggestion=f"{fix}.").carrying(reading(written=aggregate, read_as=read_as)))
        return read_call

    def is_path(self, node: Any) -> bool:
        """Whether ``node`` is a dotted name no column of ``FROM`` or of an enclosing query has, past a relation or
        headed by another dataset; a name refused where it is read is none."""
        if not isinstance(node, DottedRef) or node.evaluated or wildcard_ref(node):
            return False
        try:
            found = resolve(self.source, node, outer=self.outer)
        except SlayerSqlColumnError:
            return False
        if found.column is not None or found.depth or len(found.rest) < 2:
            return False
        return any(same_name(found.rest[0], h) for h in self._path_heads(found))

    def _path_heads(self, found: Any) -> List[Any]:
        """What may head the rest of ``found`` as a path: a relationship, a field, or a dataset of a model read."""
        if found.qualified:
            dataset = self.source.operands.get(found.alias) if self.source.joined and found.alias else \
                self.source.dataset
            return [*dataset.paths, *dataset.fields] if dataset is not None else []
        if self.source.joined:
            return [h for d in self.source.operands.values() for h in (*d.paths, *d.fields)] + [
                d for m in (self.owner.cached_models or []) for d in m.datasets]
        return [*self.source.reachable, *(self.source.dataset.fields if self.source.dataset is not None else [])]

    async def reaches_many(self, names: Tuple[SqlName, ...]) -> bool:
        """Whether the path ``names`` may reach several rows from a row of ``FROM``: a hop no relationship proves
        to-one, or a list's elements."""
        found = resolve(self.source, names_ref(names=names), outer=self.outer)
        rest = list(found.rest)
        if found.qualified and self.source.joined:
            dataset = self.source.operands.get(found.alias) if found.alias is not None else None
        elif found.qualified:
            dataset = self.source.dataset
        elif self.source.joined and self.is_column(names[0]):  # a field's path: from its own relation
            head = resolve(self.source, Ref(name=names[0].name, quoted=names[0].quoted)).column
            dataset = self.source.operands.get(head.alias) if head is not None and head.alias is not None else None
        elif self.source.joined:  # headed by a dataset one joined relation reaches: from that relation
            reached = await resolve_path(source=self.source, names=names, datasets=self.owner, lenient=True)
            dataset = reached.relation.dataset if reached.relation is not None else None
            rest = list(reached.rest)
        else:
            dataset = self.source.dataset
        return await self._hops_reach_many(dataset, rest[:-1])

    async def _hops_reach_many(self, dataset: Any, hops: List[Any]) -> bool:
        """Whether walking ``hops`` from ``dataset`` may reach several rows: a hop not proved to-one, or a list."""
        for name in hops:
            if dataset is None:
                return True
            edge = next((e for e in dataset.traversal if e.named and same_name(name, e.name)), None) or next(
                (e for e in dataset.traversal if same_name(name, e.to)), None)
            if edge is None:  # a list's elements; a dataset no relationship reaches has no rows to unnest
                return any(same_name(name, f.name) and f.datatype == DataType.ARRAY.value for f in dataset.listed)
            if edge.cardinality not in ("many_to_one", "one_to_one"):
                return True
            dataset = await self.owner.reached(edge)
        return False

    def is_column(self, name: SqlName) -> bool:
        """Whether bare ``name`` is a column of this query's relation."""
        try:
            return find_column(self.source, name, written=name.name) is not None
        except SlayerSqlColumnError:
            return True

    def column_of(self, node: Ref | DottedRef) -> Optional[int]:
        """Which column of this query's relation ``node`` names, if one; an ambiguous name raises."""
        column = resolve(self.source, node).column
        return next((i for i, c in enumerate(self.source.columns) if c is column), None)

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
            group = GroupBy(elements=_key_elements(keys=in_set, group=self.group), start=self.group.start)
            branch = _SelectLowering(self.owner, SqlQuery(body=select), scope=self.scope, top=False,
                                     outer=self.outer, outermost=self.outermost, empty=self.empty, group_by=group,
                                     absent=every, keyed=self._args.keyed,
                                     relowering=_Relowering(decorrelated=self.decorrelated, joined=self.joined))
            source = (await branch.run())[1]
            stage, stage_keys = self.owner.materialized(source, operator=_GROUP_BY)
            inputs.append(stage)
            if not names:
                names, keys, width = [c.name for c in source.columns], stage_keys, len(branch.items)
                # The branches' rows: their select items (the hidden ones last), then their correlation keys.
                self.items, self.aggregates = branch.items[:width - len(hidden)], True
                self.correlated = [(names[width + i], outer) for i, (_, outer) in enumerate(branch.correlated)]
        order = self.union_order(planned)
        entry = ({"operation": "union", "all": not self.select.distinct, "inputs": inputs} if len(inputs) > 1
                 else self.owner.over(inputs[0], keys))
        if self.correlated and (_count(self.query.limit) is not None or _count(self.query.offset) is not None):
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

    def order_texts(self) -> List[str]:
        """Each ``ORDER BY`` item, as written."""
        return [o.expr.text for o in self.query.order_by]

    @staticmethod
    def order_item(item: SqlOrderItem, *, field: str) -> Dict[str, Any]:
        entry: Dict[str, Any] = {"field": field, "direction": "desc" if item.descending else "asc"}
        if item.nulls != "default":
            entry["nulls"] = _nulls(item)
        return entry

    def item_field(self, item: _Item) -> str:
        """How an order entry names ``item``: its key inside a subquery; else its native alias, else (or when a native
        query reads that alias as a field) its native text."""
        if self.keyed_entries:
            return item.key
        dataset = self.source.dataset
        misread = dataset is not None and item.native is not None and any(
            f.casefold() == item.native.casefold() for f in dataset.fields)
        # Read back from a stage under its own name: the alias is that stage's column too.
        own = isinstance(item.tree, DottedRef) and len(item.tree.parts) == 2 and item.native is not None \
            and item.tree.parts[1].casefold() == item.native.casefold() and self.owner.is_stage(item.tree.parts[0])
        return spelled_name(item.native) if item.native is not None and not misread and not own else text_of(item.tree)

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
    async def add_entry(self, native: Native, item: _Item, *, metric: Optional[bool] = None) -> None:
        """``item``'s native entry: a dimension, a time dimension or a metric (an aggregate unless ``metric`` says),
        named by its key inside a subquery, else by its alias, one synthesised on a collision; with its metadata."""
        tree = item.tree
        listed, entry, options = self.entry_of(item, metric=metric)
        filled = next((values for key, values in self.filled if key == tree), False) if listed != "metrics" else False
        if filled is not False:
            entry["field"] = f"fill({entry['field']}{'' if filled is None else ', ' + text_of(filled)})"
        entries: List[Dict[str, Any]] = getattr(native, listed)
        identity = dict(entry)
        if self.keyed_entries:
            item.key = item.key or self.owner.key()
            entry["alias"] = item.key
        elif item.alias is not None:
            entry["alias"] = item.native or item.alias
        item.native = entry.get("alias")
        entry.update(options)
        same = next((i for i, e in enumerate(entries) if self.merges(e, entry, tree=tree)), None) \
            if self.top and item.alias is None else None
        if same is None and not self.keyed_entries:
            await self.settle_alias(native, item, entry=entry, listed=listed, identity=identity)
        if item.shown:
            native.written.append(WrittenPart(kind=listed, index=len(entries), text=item.shown_as or item.alias or item.text,
                                              native=entry.get("alias"), expression=item.text, aggregates=item.aggregates,
                                              staged=item.staged))
        # A repeated entry: the native query reads it as one column of the response.
        item.entry, item.index = listed, same if same is not None else len(entries)
        entries.append(entry)

    @staticmethod
    def entry_of(item: _Item, *, metric: Optional[bool]) -> Tuple[str, Dict[str, Any], Dict[str, Any]]:
        """``item``'s native list, its entry without alias or metadata, and its metadata."""
        tree = item.tree
        text = text_of(tree)
        if metric if metric is not None else item.kind == "aggregate":
            kind, listed, entry = "metric", "metrics", {"metric": text}
        elif isinstance(tree, DateTrunc):
            kind, listed = "time dimension", "time_dimensions"
            entry = {"field": text_of(tree.value), "granularity": tree.unit}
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

    async def settle_alias(self, native: Native, item: _Item, *, entry: Dict[str, Any], listed: str,
                     identity: Dict[str, Any]) -> None:
        """Synthesise an alias for ``item`` when its entry would share a result key with one already in ``native``."""
        entries: List[Dict[str, Any]] = getattr(native, listed)
        taken = {str(e["alias"]).casefold() for lst in (native.dimensions, native.time_dimensions, native.metrics)
                 for e in lst if "alias" in e}
        alias = item.native
        if self.top:  # a result key: the alias, else the entry's identity (metadata never names it)
            clash = (alias is not None and alias.casefold() in taken) or (alias is None and any(
                "alias" not in e and {k: e.get(k) for k in identity} == identity for e in entries))
        else:  # a stage column: named as the engine flattens it
            before = await self.stage_names(native)
            clash = len(await self.stage_names(native, extra=(listed, entry))) == len(before)
            taken |= before
        if clash:
            item.native = entry["alias"] = _alias_from(item.name, taken=taken)

    async def stage_names(self, native: Native, *, extra: Optional[Tuple[str, Dict[str, Any]]] = None) -> Set[str]:
        """The casefolded stage column names of ``native``'s entries, plus ``extra`` (its list and entry)."""
        lists = {"dimensions": list(native.dimensions), "time_dimensions": list(native.time_dimensions),
                 "metrics": list(native.metrics)}
        if extra is not None:
            lists[extra[0]].append(extra[1])
        if not any(lists.values()):
            return set()
        return {n.casefold() for n in await self.owner.resolver.stage_columns(
            {"population": native.population, **lists}, stages=list(self.owner.stages), data_source=self.owner.naming)}

    async def staged(self, native: Native, *, name: Optional[str] = None) -> Tuple[str, List[str]]:
        """``native`` as a stage, and its column names in order."""
        before = list(self.owner.stages)
        stage = self.owner.stage(native, name=name)
        if self.owner.raw_rows(self.query):
            self.owner.added_named.add(stage)
        return stage, await self.owner.resolver.stage_columns(native.dump(stage), stages=before,
                                                              data_source=self.owner.naming)

    # ---- lowering ------------------------------------------------------------------
    def native(self, *, filters: List[Any], distinct: bool = True) -> Native:
        """A native query over this query's relation, with its ``EXTEND`` entries and query-local relationships."""
        return Native(population=self.source.population, filters=[text_of(f) for f in filters], distinct=distinct,
                      extensions=list(self.extensions), relationships=self.own_relationships(),
                      conditions=dict(self.conditions))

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
        # The enclosing query's tuples are constant within it: keys before any loose field is judged.
        tuples = [inner for inner, _ in self.keyed[:self.null_safe] if not any(inner == k for k in keys)]
        keys = self.grouping_keys([*keys, *tuples], explicit=explicit)
        for name, columns in self.correlated_on.items():
            loose = [w for w, tree in columns if not any(k == tree for k in keys)]
            self.owner.correlations[name] = loose or [w for w, _ in columns]
        inner_keys = [inner for inner, _ in self.keyed]
        self.unique = all(any(k == i for i in inner_keys) for k in keys)
        keys = [*keys, *(i for i in inner_keys if not any(i == k for k in keys))]
        unshown = any(wildcard_ref(k) or not any(i.kind == "value" and i.tree == k for i in self.items) for k in keys)
        projecting = unshown and self.select.distinct and not self.keyed
        filters, finals = self.stage_aliases(filters) if projecting else (filters, {})
        native = self.native(filters=filters)
        hidden = await self.positions(native, keys=keys)
        self.correlated = [(self.key_alias(inner, hidden=hidden), outer) for inner, outer in self.keyed]
        if projecting:
            native = await self.projected(native, finals=finals)
        if self.keyed and (_count(self.query.limit) is not None or _count(self.query.offset) is not None):
            return None, await self.per_key_window(native)
        return await self.finish(native)

    async def settle_grouping_set(self, *, keys: List[Any], filters: List[Any], having: List[Any]) -> List[Any]:
        """Each key of another grouping set read as a typed NULL in the select list and ``having``, and each
        ``GROUPING(…)`` its integer; the row ``filters`` then ``having``."""
        absent = await self.absent_keys(keys) if self.absent else []
        nulled = frozenset(text for text, reads in self.subqueries.outer.items()
                           if text in self.subqueries.after_grouping
                           and any(tree == a for _, tree in reads for a in absent))
        if nulled:
            raise NullCorrelated(host=self, texts=nulled)
        every = [*keys, *absent]
        for item in self.items:
            nulled = _absent_nulls(item.tree, absent, dataset=self.source.dataset)
            if nulled != item.tree and item.kind == "value":
                fields = [(w, t) for w, t in item.fields if any(t == k for k in keys)]
                item.kind, item.fields = ("value" if not _reads_column(nulled) else "aggregate"), fields
            item.tree = _settled(nulled, present=keys, keys=every)
        having = [_absent_nulls(h, absent, dataset=self.source.dataset) for h in having]
        return [_settled(f, present=keys, keys=every) for f in (*filters, *having)]

    async def positions(self, native: Native, *, keys: List[Any]) -> List[Tuple[Any, _Item]]:
        """The select items and grouping keys as ``native``'s dimensions and metrics; the keys no item projects, with
        the items placing them."""
        for item in self.items:
            # A value no key names is one value per group: a metric.
            await self.add_entry(native, item, metric=item.kind != "value" or not any(k == item.tree for k in keys))
        hidden: List[Tuple[Any, _Item]] = []
        for key in keys:
            if wildcard_ref(key):
                if not any(i.columnless and i.tree == key for i in self.items):
                    native.dimensions.append({"field": text_of(key)})  # a relation's rows: no column
                continue
            if not any(i.kind == "value" and i.tree == key for i in self.items):
                placed = _Item(name=text_of(key), text=text_of(key), tree=key, kind="value", shown=False)
                await self.add_entry(native, placed, metric=False)
                hidden.append((key, placed))
        return hidden

    def stage_aliases(self, filters: List[Any]) -> Tuple[List[Any], Dict[int, str]]:
        """Each native alias a stage column cannot carry a fresh one, in ``filters`` too; the old ones, by item."""
        taken = {i.native.casefold() for i in self.items if i.native is not None}
        pairs: List[Tuple[Any, Any]] = []
        finals: Dict[int, str] = {}
        for item in self.items:
            if item.native is not None and _path_like(item.native):
                fresh = _alias_from(item.native, taken=taken)
                taken.add(fresh.casefold())
                pairs.append((Ref(name=item.native), Ref(name=fresh)))
                finals[id(item)], item.native = item.native, fresh
        return [_replaced(f, pairs=pairs) for f in filters] if pairs else filters, finals

    async def projected(self, native: Native, *, finals: Dict[int, str]) -> Native:
        """``native`` as a stage, read back as the select items in order (each under its alias of ``finals``, if any),
        and the correlation keys after them."""
        self.extensions = []
        stage, names = await self.staged(native)
        out = Native(population=stage, distinct=self.select.distinct)
        for item in self.items:
            field = column_ref(stage, name=names[_position(native, item)])
            carried = _Item(name=item.name, text=item.text, alias=item.alias, tree=field, kind="value", key=item.key,
                            native=finals.get(id(item), item.native))
            await self.add_entry(out, carried, metric=False)
            item.tree, item.entry, item.index, item.native = field, carried.entry, carried.index, carried.native
        for alias, _outer in self.correlated:
            out.dimensions.append({"field": text_of(column_ref(stage, name=alias)), "alias": alias})
        return out

    def key_alias(self, inner: Any, *, hidden: List[Tuple[Any, _Item]]) -> str:
        """The result key carrying grouping key ``inner``: a select item's, or its hidden dimension's."""
        item = next((i for i in self.items if i.kind == "value" and i.tree == inner), None)
        return item.key if item is not None else next(placed.key for key, placed in hidden if key == inner)

    @staticmethod
    def constant(item: _Item) -> bool:
        """A select item reading no column of the relation: the same in every row of an aggregated statement."""
        return item.kind == "value" and not item.fields

    def _refuse_loose_field(self, item: _Item, keys: List[Any]) -> None:
        """Under ``ossie``, refuse an aggregate item's field read outside its aggregates that no key names."""
        loose = _loose_fields(item=item, keys=keys)
        if loose:
            self.owner.reading(loose[0], _SELECT, "a field outside an aggregate must be a grouping key", _GROUP_HINT)

    def grouping_keys(self, keys: List[Any], *, explicit: bool) -> List[Any]:
        """``keys`` plus each ungrouped value item (``slayer`` only); a field read outside an aggregate must sit inside a
        key. A per-partition aggregate no ``GROUP BY`` key names is one value per group."""
        keys = list(keys)
        for item in self.items:
            if item.kind == "value" and item.partitioned and id(item) not in self.named_keys:
                item.kind = "aggregate"
            loose = _loose_fields(item=item, keys=keys)
            if item.kind == "aggregate":
                self._refuse_loose_field(item, keys)
                continue
            if item.kind != "value" or self.constant(item) or any(k == item.tree for k in keys):
                continue
            if explicit and item.passed_only:  # a name no relation has, outside GROUP BY: the engine reads it per group
                item.kind = "aggregate"
                continue
            if explicit and not loose:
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
        limited = _count(self.query.limit) is not None or _count(self.query.offset) is not None
        windowed = any(i.window for i in self.items) or self.qualified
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
                await self.add_entry(native, item)
            for (alias, _outer), (inner, _) in zip(self.correlated, self.keyed):
                native.dimensions.append({"field": text_of(inner), "alias": alias})
            return await self.finish(native)
        # Over a written join, or holding the rows a plain aggregate reads, its rows are a stage: composed into its
        # reader, an aggregate there would count once.
        if limited or windowed or self.owner.raw_rows(self.query) or self.reads_paths() or (
                self.source.joined and not self.keyed and not self.joined):
            return None, await self.raw_stage(filters=filters)
        return None, self.composed(filters=filters)

    def reads_paths(self) -> bool:
        """Whether a select item reads a path beyond its relation: such a value is a column of this subquery's own
        rows."""
        if self.keyed or self.joined or self.source.joined:
            return False
        population = self.source.population
        return any(isinstance(n, DottedRef) and not n.evaluated and (len(n.parts) > 2 or n.parts[:1] != (population,))
                   for i in self.items if i.measure is None for n in _nodes(i.tree))

    def composed(self, *, filters: List[Any]) -> Source:
        """The rows as a relation read in place by the query reading them, measures carried."""
        if self.query.settings is not None or self.extensions:
            raise UnsupportedSlayerSqlError(construct="WITH", reason="settings or EXTEND on a query carrying a measure")
        columns = [Column(name=i.name, value=i.tree, datatype=typed(self.source, i.tree)) if i.kind != "measure"
                   else Column(name=i.name, measure=i.measure) for i in self.items]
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
        for (alias, _outer), (inner, _) in zip(self.correlated, self.keyed):
            native.dimensions.append({"field": text_of(inner), "alias": alias})
        # Numbered over the filtered rows: a window reads its population before field filters.
        return await self.per_key_window(native)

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
            ranked.dimensions.append({"field": text_of(column_ref(stage, name=key)), "alias": key})
        number = self.owner.key()
        window = WindowCall(function=ScalarCall(name="row_number", args=()),
                            partition=tuple(column_ref(stage, name=k) for k in partition),
                            order=tuple(OrderItem(value=column_ref(stage, name=key), descending=descending,
                                                  nulls=nulls or ("first" if descending else "last"))
                                        for key, descending, nulls in order))
        ranked.dimensions.append({"field": text_of(window), "alias": number})
        ranked_stage = self.owner.stage(ranked)
        rank = column_ref(ranked_stage, name=number)
        first, limit = _count(self.query.offset) or 0, _count(self.query.limit)
        kept: List[Any] = [Cmp(op=">", left=rank, right=Literal(value=Decimal(first)))]
        if limit is not None:
            kept.append(Cmp(op="<=", left=rank, right=Literal(value=Decimal(first + limit))))
        self.unique = self.unique or (limit is not None and limit <= 1)
        return Source(population=ranked_stage, columns=[Column(name=n, value=column_ref(ranked_stage, name=k))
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
        if self.top or self.stage_name is not None or _count(self.query.limit) is not None or _count(self.query.offset) is not None:
            if not native.order:
                native.order, native.order_texts = await self.order(), self.order_texts()
        native.limit, native.offset = _count(self.query.limit), _count(self.query.offset)
        if native.population == self.source.population:
            native.relationships = self.own_relationships()
        native.settings = self.settings
        if self.top:
            self.owner.written += native.provenance(None)
            return native.dump(), [OutputColumn(name=i.name, position=_position(native, i),
                                                metric=i.kind == "aggregate", measure=i.of_measure)
                                   for i in self.items if not i.columnless]
        stage, names = await self.staged(native, name=self.stage_name)
        own = [Column(name=n, value=column_ref(stage, name=n)) for n in names]
        columns = [Column(name=self.column_name(i, native=names[_position(native, i)]),
                          value=column_ref(stage, name=names[_position(native, i)]),
                          datatype=typed(self.source, i.tree)) for i in self.items if not i.columnless]
        columns += [Column(name=alias, value=column_ref(stage, name=alias)) for alias, _ in self.correlated]
        return None, Source(population=stage, columns=columns, native=own)

    def column_name(self, item: _Item, *, native: str) -> str:
        """``item``'s column name; under ``slayer``, a CTE's unaliased item sharing it with another is named
        ``native``, as the JSON stage names it (lang/relations)."""
        if self.stage_name is None or self.owner.strict or item.alias is not None:
            return item.name
        shared = sum(i.name.casefold() == item.name.casefold() for i in self.items if not i.columnless)
        return native if shared > 1 else item.name

    async def raw_stage(self, *, filters: List[Any]) -> Source:
        """Rows limited or windowed: a stage of the fields, carrying the population's measures."""
        native = self.native(filters=filters, distinct=False)
        for item in self.items:
            if item.measure is None:
                await self.add_entry(native, item)
        native.order, native.order_texts = await self.order(), self.order_texts()
        native.limit, native.offset = _count(self.query.limit), _count(self.query.offset)
        native.settings = self.settings
        stage, names = await self.staged(native, name=self.stage_name)
        population = self.source.population
        # A field the stage projects is read as its column there.
        held = {i.tree.parts[1]: names[_position(native, i)] for i in reversed(self.items) if i.measure is None
                and isinstance(i.tree, DottedRef) and len(i.tree.parts) == 2 and i.tree.parts[0] == population
                and not i.tree.evaluated}
        columns = []
        for item in self.items:
            if item.measure is None:
                column = names[_position(native, item)]
                columns.append(Column(name=self.column_name(item, native=column), value=column_ref(stage, name=column),
                                      datatype=typed(self.source, item.tree)))
            else:
                columns.append(Column(name=item.name, measure=carried(item.measure, population=population, onto=stage,
                                                                      held=held)))
        return Source(population=stage, columns=columns)

    def definition_or_refusal(self, measure: Measure) -> Any:
        """``measure`` written out over its dataset's fields, or the refusal its use raises."""
        try:
            return self.expanded(measure)
        except MeasureTypeError as refusal:
            return refusal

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
                return column_ref(dataset.name, name=ref.name)
            raise MeasureTypeError(construct=measure, clause=_SELECT,
                                   reason=f"its metric {name!r} reads more than its dataset's fields, so its rows "
                                          "cannot be limited before it is evaluated",
                                   hint=_LIMIT_LATER)

        return map_refs(parse_expr(metric.expression), qualify)

    # ---- guards --------------------------------------------------------------------
    def emit_guards(self) -> None:
        """Each scalar subquery not unique by construction: a check that no row this query keeps reads two of its
        rows."""
        for pending in self.guards:
            filters = [*self.source.filters, *(f for f, i in self.where_filters if i != pending.conjunct)]
            native = self.native(filters=filters)
            native.metrics.append({"metric": text_of(AggCall(source=pending.count, agg="max")), "alias": "n"})
            self.owner.guards.append(Guard(queries=[*self.owner.stages, native.dump()], subquery=pending.subquery))


def _population_aliases(population: Any) -> List[str]:
    """A joined population's aliases; empty for a dataset or stage."""
    if not isinstance(population, dict):
        return []
    out = [population.get("alias") or population["dataset"]]
    for step in population.get("joins", []):
        out.extend(_population_aliases(step["relation"]) if "relation" in step
                   else [step.get("alias") or step["dataset"]])
    return out


def carried(measure: Measure, *, population: Any, onto: str, held: Optional[Dict[str, str]] = None) -> Measure:
    """``measure`` read through ``onto``, a stage or join alias carrying ``population``'s rows; ``held`` maps a field
    ``onto`` projects to its column there."""
    if measure.refused is not None or measure.definition is None:
        return measure
    aliases = _population_aliases(population)
    held = held or {}

    def through(ref: Ref | DottedRef) -> Any:
        if not isinstance(ref, DottedRef):
            return ref
        if ref.parts[0] == population:
            rest = (held[ref.parts[1]],) if len(ref.parts) == 2 and ref.parts[1] in held else ref.parts[1:]
            return ref.model_copy(update={"parts": (onto, *rest)})
        if ref.parts[0] in aliases:
            return ref.model_copy(update={"parts": (onto, *ref.parts)})
        return ref

    return measure.model_copy(update={"definition": map_refs(measure.definition, through)})


def _leading(source: Any) -> Any:
    while isinstance(source, JoinedTable):
        source = source.left
    return source


def _replaced_lead(source: Any, lead: Any) -> Any:
    if isinstance(source, JoinedTable):
        return source.model_copy(update={"left": _replaced_lead(source.left, lead)})
    return lead


def _unnest_reference(table: UnnestTable, *, kind: str, owner: Lowering) -> Tuple[str, Any]:
    """``UNNEST(…)``'s construct and its one reference; each shape it cannot be refused."""
    construct = f"UNNEST({', '.join(a.text for a in table.args)})"
    owner.extension_reading(construct, "FROM")
    if table.ordinality:
        raise UnsupportedSlayerSqlError(construct=f"{construct} WITH ORDINALITY", reason="an element's position")
    if len(table.args) != 1:
        raise UnsupportedSlayerSqlError(construct=construct, reason="UNNEST of several lists")
    tree = table.args[0].tree
    if not isinstance(tree, (Ref, DottedRef)) or tree.evaluated:
        raise UnsupportedSlayerSqlError(construct=construct, reason="UNNEST of anything but a list field or a "
                                                                    "relationship path")
    if kind in ("right", "full"):
        raise SlayerSqlRelationError(name=f"{kind.upper()} JOIN {construct}", candidates=[],
                                     reason="UNNEST joins by CROSS, INNER or LEFT JOIN")
    if table.alias is None:
        raise SlayerSqlRelationError(name=construct, candidates=[], reason="UNNEST takes an alias")
    if len(table.columns) > 1:
        raise SlayerSqlRelationError(name=construct, candidates=[], reason="UNNEST of a list names one column")
    return construct, tree


def _list_parent(source: Source, column: Column, *, tree: Any, construct: str
                 ) -> Tuple[CatalogDataset, Tuple[str, ...], str]:
    """The dataset holding list ``column``, how the statement qualifies it, and the field; a field no list is refused."""
    field = column.value.parts[-1] if isinstance(column.value, DottedRef) else None
    dataset = source.operands.get(column.alias) if column.alias is not None else source.dataset
    listed = next((f for f in dataset.listed if f.name == field), None) if dataset is not None else None
    if dataset is None or listed is None or listed.datatype != DataType.ARRAY.value or field is None:
        raise SlayerSqlRelationError(name=construct, candidates=[],
                                     reason=f"{text_of(tree)} is no list field or relationship path")
    head = tuple(n.name for n in reference_names(tree)[:-1]) or (column.alias or source.population,)
    return dataset, head, field


def _path_list(path: Path, *, table: UnnestTable, tree: Any, construct: str) -> Optional[str]:
    """The list field walked ``path`` ends at, ``None`` when it ends at a dataset, its rows; any other end, and a
    column list on a dataset's rows, is refused."""
    assert path.target is not None
    if path.member is None:
        if table.columns:
            raise SlayerSqlRelationError(name=construct, candidates=[], reason=_RELATIONSHIP_COLUMNS)
        return None
    listed = next((f for f in path.target.listed if f.name == path.member), None)
    if listed is None or listed.datatype != DataType.ARRAY.value:
        raise SlayerSqlRelationError(name=construct, candidates=[],
                                     reason=f"{text_of(tree)} is no list field or relationship path")
    return path.member


class _Operand(BaseModel):
    """One relation of a join: its native operand (a dataset or a stage) and alias, and its columns."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    name: str
    alias: str
    columns: List[Column]


class _Prebuilt(BaseModel):
    """A ``FROM`` relation already lowered: a decorrelated subquery's distinct outer tuples."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    operand: _Operand


class Tuples(BaseModel):
    """A decorrelated subquery's distinct outer tuples: the operand its ``FROM`` joins, and each key — its column
    there and the enclosing query's value it equals."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    operand: _Operand
    keys: List[Tuple[Any, OuterRef]]


def _names_read(node: Any) -> Set[str]:
    """The last name of every reference in ``node``, its subqueries' included, folded."""
    if isinstance(node, Ref):
        return {node.name.casefold()}
    if isinstance(node, DottedRef):
        return {node.parts[-1].casefold()}
    if isinstance(node, (tuple, list)):
        return {n for item in node for n in _names_read(item)}
    if isinstance(node, BaseModel):
        return {n for f in type(node).model_fields for n in _names_read(getattr(node, f))}
    return set()


class _Joining:
    """``FROM`` relations joined, lowered onto a joined population (``queries/joined-relations``)."""

    def __init__(self, owner: Lowering, *, scope: Tuple[_Cte, ...], extensions: Sequence[Dict[str, Any]] = ()) -> None:
        self.owner = owner
        self.scope = scope
        #: The query's ``EXTEND`` entries: each extends every operand of its dataset.
        self.extensions = list(extensions)
        self.columns: List[Column] = []
        self.aliases: List[str] = []
        #: Each alias of a stored dataset: that dataset.
        self.datasets: Dict[str, CatalogDataset] = {}

    async def source(self, node: JoinedTable | TableName | DerivedTable | _Prebuilt) -> Source:
        relation = await self.tree(node)
        return Source(population=relation, columns=self.columns, joined=True, operands=self.datasets)

    async def tree(self, node: Any) -> Dict[str, Any]:
        if not isinstance(node, JoinedTable):
            first = await self.operand(node)
            return {"dataset": first.name, "alias": first.alias, "joins": []}
        start = len(self.columns)
        relation = await self.tree(node.left)
        boundary = len(self.columns)
        if isinstance(node.right, JoinedTable):
            step: Dict[str, Any] = {"type": node.kind, "relation": await self.tree(node.right)}
        elif isinstance(node.right, UnnestTable):
            step = await self.unnest(node.right, kind=node.kind)
            if node.using or node.natural:
                raise SlayerSqlRelationError(name=step["alias"], candidates=[], reason="UNNEST joins ON a condition")
        else:
            right = await self.operand(node.right)
            step = {"type": node.kind, "dataset": right.name, "alias": right.alias}
        on = await self.condition(node, start=start, boundary=boundary)
        if on is not None:
            step["on"] = on
        elif step["type"] != "cross" and (node.natural or node.using):
            step["type"] = "cross" if node.kind == "inner" else node.kind
            if step["type"] != "cross":
                step["on"] = "1 = 1"
        relation["joins"].append(step)
        return relation

    async def condition(self, node: JoinedTable, *, start: int, boundary: int) -> Optional[str]:
        """The join's condition over its own operands' columns (``self.columns[start:]``, the left side's before
        ``boundary``). Each ``USING`` / ``NATURAL`` key consumes its two inputs and leads the join's columns."""
        if node.condition is not None:
            return await self.on(node.condition, columns=self.columns[start:])
        if not node.using and not node.natural:
            return None
        left, right = self.columns[start:boundary], self.columns[boundary:]
        names = list(node.using) if node.using else _shared(left, right)
        clause = "USING" if node.using else "NATURAL JOIN"
        pairs, merged, consumed = [], [], set()
        for name in names:
            lhs, rhs = self.key(name, side=left, clause=clause), self.key(name, side=right, clause=clause)
            pairs.append(f"{text_of(lhs.value)} = {text_of(rhs.value)}")
            merged.append(Column(name=lhs.name, value=_merged(lhs.value, rhs.value, kind=node.kind), merged=True))
            consumed |= {id(lhs), id(rhs)}
        rest = [c.model_copy(update={"consumed": True}) if id(c) in consumed else c for c in self.columns[start:]]
        self.columns[start:] = [*merged, *rest]
        return " AND ".join(pairs) or None

    def key(self, name: SqlName, *, side: List[Column], clause: str) -> Column:
        """``name``'s column on one side of a ``USING`` / ``NATURAL`` join; a measure is no join key."""
        found = [c for c in side if same_name(name, c.name) and not c.consumed]
        if any(c.measure is not None for c in found):
            raise MeasureTypeError(construct=name.name, clause=clause, reason="a measure is no join key",
                                   hint=_JOIN_KEY_HINT)
        if len(found) != 1:
            source = Source(population=None, columns=side, joined=True)
            if not found:
                raise unknown_column(source, name.name, reason=f"{clause} names a column one side lacks")
            raise SlayerSqlColumnError(name=name.name, candidates=[c.name for c in found], ambiguous=True,
                                       reason=f"{clause} names a column two relations of one side have")
        return found[0]

    async def on(self, expr: SqlExpr, *, columns: List[Column]) -> str:
        """An ``ON`` condition over its join's operands' ``columns``, in native terms; a measure is no join key."""
        aliases = {c.alias for c in columns}
        source = Source(population=None, columns=columns, joined=True,
                        operands={a: d for a, d in self.datasets.items() if a in aliases})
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
        binder = Binder(source, clause=_ON, reading=self.owner.reading, strings=self.owner.string_literal,
                        element=self.owner.element)
        binder.datasets = self.owner
        tree = await binder.bind(expr.tree, use)
        unread = next((a for a in use.asked if not a.qualified or len(getattr(a.node, "parts", ())) < 3), None)
        if unread is not None:  # a join condition reads the columns of its own operands
            raise await binder.unread(unread, None) or unknown_column(source, unread.written)
        self.owner.layer1(expr, _ON)
        return text_of(tree)

    async def unnest(self, table: UnnestTable, *, kind: str) -> Dict[str, Any]:
        """``UNNEST(<path>) AS alias[(column)]``: the native unnest operand over a path of an alias to its left."""
        construct, tree = _unnest_reference(table, kind=kind, owner=self.owner)
        assert table.alias is not None
        source = Source(population=None, columns=self.columns, joined=True, operands=self.datasets)
        path = await resolve_path(source=source, names=reference_names(tree), datasets=self.owner, walk=True,
                                  element=self.owner.element)
        written = text_of(tree)
        if path.column is not None:
            if path.column.measure is not None:
                raise SlayerSqlRelationError(name=construct, candidates=[], reason=f"{written} is a measure")
            _list_parent(source, path.column, tree=tree, construct=construct)
            return self.elements(table, kind=kind, unnest=text_of(path.column.value))
        assert path.relation is not None and path.relation.alias is not None and path.target is not None
        hops = (path.relation.alias, *(e.name for e in path.hops))
        listed = _path_list(path, table=table, tree=tree, construct=construct)
        if listed is not None:
            return self.elements(table, kind=kind, unnest=text_of(column_ref(*hops, name=listed)))
        alias = self.alias(table.alias.name)
        target = await self.extended(path.target)
        self.owner.claim(target, written=written)
        self.columns.extend(self.dataset_columns(target, alias=alias, qualifiers=[(table.alias,)], hidden=()))
        self.datasets[alias] = target
        return {"type": kind, "unnest": text_of(column_ref(*hops[:-1], name=hops[-1])), "alias": alias}

    def elements(self, table: UnnestTable, *, kind: str, unnest: str) -> Dict[str, Any]:
        """The unnest step reading list ``unnest``'s elements as one column."""
        assert table.alias is not None
        alias = self.alias(table.alias.name)
        name = table.columns[0].name if table.columns else alias
        self.columns.append(self.element(table, name=name, alias=alias))
        step: Dict[str, Any] = {"type": kind, "unnest": unnest, "alias": alias}
        return {**step, "column": name} if table.columns else step

    @staticmethod
    def element(table: UnnestTable, *, name: str, alias: str) -> Column:
        """The element column of ``table``, a list's ``UNNEST``."""
        assert table.alias is not None
        written = (table.alias, *table.columns[:1])
        return Column(name=name, value=column_ref(alias, name=name), qualifiers=((table.alias,),), alias=alias,
                      element=".".join(sql_name_text(n.name, quoted=n.quoted) for n in written))

    @staticmethod
    def dataset_columns(dataset: CatalogDataset, *, alias: str, qualifiers: List[Tuple[SqlName, ...]],
                        hidden: Tuple[Tuple[SqlName, ...], ...]) -> List[Column]:
        """``dataset``'s fields and measures as the columns of ``alias``."""
        unlisted, types = _unlisted_fields(dataset), _field_types(dataset)
        columns = [Column(name=f, value=column_ref(alias, name=f), qualifiers=tuple(qualifiers), hidden=hidden,
                          alias=alias, unlisted=f in unlisted, datatype=types.get(f)) for f in dataset.fields]
        held = {"qualifiers": tuple(qualifiers), "hidden": hidden, "alias": alias}
        return [*columns, *(c.model_copy(update=held) for c in _metric_columns(dataset, alias=alias))]

    async def operand(self, node: Any) -> _Operand:
        if isinstance(node, UnnestTable):
            raise SlayerSqlRelationError(name=f"UNNEST({', '.join(a.text for a in node.args)})", candidates=[],
                                         reason="UNNEST reads a path of a relation to its left")
        if isinstance(node, _Prebuilt):
            self.alias(node.operand.alias)
            self.columns.extend(node.operand.columns)
            return node.operand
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
                return self.staged(cte.source, alias=table.alias or cte.name, names=[] if table.alias is None else
                                   [(cte.name,)])
        dataset = await self.owner.dataset(table.parts, ctes=[c.name.name for c in self.scope])
        self.owner.claim(dataset, written=written_name(table.parts))
        dataset = await self.extended(dataset)
        names = self.owner.relation_names(dataset, table.parts)
        alias = self.alias(table.alias.name if table.alias is not None else dataset.name)
        qualifiers = [(table.alias,)] if table.alias is not None else names
        hidden = tuple(names) if table.alias is not None else ()
        columns = self.dataset_columns(dataset, alias=alias, qualifiers=qualifiers, hidden=hidden)
        self.datasets[alias] = dataset
        self.columns.extend(columns)
        return _Operand(name=dataset.name, alias=alias, columns=columns)

    async def extended(self, dataset: CatalogDataset) -> CatalogDataset:
        """``dataset`` with the query's ``EXTEND`` of it applied."""
        for extension in self.extensions:
            if extension["dataset"].casefold() == dataset.name.casefold():
                dataset = await self.owner.resolver.extended(dataset=dataset, extension=extension)
        return dataset

    def alias(self, name: str) -> str:
        if any(a.casefold() == name.casefold() for a in self.aliases):
            raise SlayerSqlRelationError(name=name, candidates=list(self.aliases),
                                         reason="two relations of one FROM have this name; alias one of them")
        self.aliases.append(name)
        return name

    def staged(self, inner: Source, *, alias: SqlName, names: List[Tuple[SqlName, ...]]) -> _Operand:
        """A subquery or CTE as a stage, its fields that stage's columns and its measures carried by it."""
        native_alias = self.alias(alias.name)
        stage = inner.population if self.owner.is_stage(inner.population) and not inner.filters and all(
            c.measure is not None or (isinstance(c.value, DottedRef) and c.value.parts[:-1] == (inner.population,))
            for c in inner.columns) else None
        held: Dict[str, str] = {}
        if stage is None:
            stage, keys = self._new_stage(inner, held=held)
        else:
            keys = {id(c): c.value.parts[-1] for c in inner.columns if c.measure is None}
        qualifiers = ((alias,),)
        columns = [
            Column(name=c.name, value=column_ref(native_alias, name=keys[id(c)]), qualifiers=qualifiers,
                   hidden=tuple(names), alias=native_alias, datatype=c.datatype) if c.measure is None
            else Column(name=c.name, measure=carried(carried(c.measure, population=inner.population, onto=stage,
                                                             held=held),
                                                     population=stage, onto=native_alias),
                        qualifiers=qualifiers, hidden=tuple(names), alias=native_alias)
            for c in inner.columns
        ]
        self.columns.extend(columns)
        return _Operand(name=stage, alias=native_alias, columns=columns)

    def _new_stage(self, inner: Source, *, held: Dict[str, str]) -> Tuple[str, Dict[int, str]]:
        """A new stage of ``inner``'s fields, and each field column's key in it; ``held`` gains the key holding each
        field its columns and measures read."""
        keys: Dict[int, str] = {}
        native = Native(population=inner.population, filters=[text_of(f) for f in inner.filters], distinct=False)
        for c in inner.columns:
            if c.measure is not None:
                continue
            keys[id(c)] = self.owner.key()
            native.dimensions.append({"field": text_of(c.value), "alias": keys[id(c)]})
            field = _field_of(c.value, population=inner.population)
            if field is not None:
                held.setdefault(field, keys[id(c)])  # the first projection of a field holds it
        for field in _measure_reads(inner):
            if field not in held:
                held[field] = self.owner.key()
                native.dimensions.append({"field": text_of(column_ref(inner.population, name=field)),
                                          "alias": held[field]})
        return self.owner.stage(native), keys


def _field_of(value: Any, *, population: Any) -> Optional[str]:
    """The field of ``population`` a column ``value`` reads as itself, if any."""
    if isinstance(value, DottedRef) and len(value.parts) == 2 and value.parts[0] == population and not value.evaluated:
        return value.parts[1]
    return None


def _measure_reads(inner: Source) -> List[str]:
    """The fields of ``inner``'s population its measures' definitions read, in order."""
    out: List[str] = []
    for c in inner.columns:
        if c.measure is None or c.measure.definition is None:
            continue
        for node in walk_parsed(c.measure.definition):
            field = _field_of(node, population=inner.population)
            if field is not None and field not in out:
                out.append(field)
    return out


def _shared(left: List[Column], right: List[Column]) -> List[SqlName]:
    """The column names both sides of a ``NATURAL`` join have unconsumed, in the left side's order."""
    out: List[SqlName] = []
    for c in (c for c in left if not c.consumed):
        if any(same_name(SqlName(name=c.name), r.name) for r in right if not r.consumed) and not any(
                same_name(SqlName(name=c.name), o.name) for o in out):
            out.append(SqlName(name=c.name))
    return out


def _merged(left: Any, right: Any, *, kind: str) -> Any:
    """A ``USING`` / ``NATURAL`` key's one column: the value SQL gives it under ``kind``."""
    text = merged_key(text_of(left), text_of(right), kind=kind)
    return next((side for side in (left, right) if text_of(side) == text), None) or parse_expr(text)


__all__ = ["Conversion", "Guard", "Lowering", "OutputColumn"]
