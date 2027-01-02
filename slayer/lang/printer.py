"""The SLayer SQL printer: a native query, or a list of query stages, as one statement in the canonical form."""

from __future__ import annotations

from typing import Any, Awaitable, Dict, List, Optional, Sequence, Set, Tuple, overload

from pydantic import BaseModel

from slayer.core.errors import UnsupportedSlayerSqlError
from slayer.core.enums import CAST_TYPES, DataType
from slayer.core.keys import RESERVED_SCALAR_NAMES
from slayer.core.models import DatasetRelationship
from slayer.core.query import SetQuery, SlayerQuery, fill_call_parts, query_list_entry
from slayer.core.syntax import (
    ITEM_OPTION_KEYS, SETTING_KEYS, BoolOp, Cte, DateTrunc, DottedRef, Extend, ExtendMetric, ExtendRelationship, GroupBy,
    GroupingElement, JoinedTable, Ref, SelectItem, SqlExpr, SqlName, SqlOption, SqlOptions, SqlOrderItem,
    SqlQuery, SqlSelect, TableName, TransformCall, UnnestTable, WindowCall, AggCall, AggOf, canonical_metric_text,
    Cast, Literal, ScalarCall, call_spans, parse_expr, query_words_quoted, reference_spans, render_statement,
    sql_name_text, statement_expression,
    statement_parameters, walk_parsed, text_variable_names, value_text,
)
from slayer.lang.bind import partitioned
from slayer.lang.catalog import CatalogDataset, CatalogResolver

QueryInput = SlayerQuery | Dict[str, Any]
_DEFAULTS = {k: f.get_default(call_default_factory=True) for k, f in SlayerQuery.model_fields.items()}
_RELATIONSHIP_DEFAULTS = {k: getattr(v, "value", v) for k, f in DatasetRelationship.model_fields.items()
                          if not f.is_required() for v in [f.get_default(call_default_factory=True)]}
_RELATIONSHIP_KEYS = ("join_type", "cardinality", "trusted", "description", "meta")
_METRIC_KEYS = (("label", "label"), ("description", "description"), ("datatype", "type"), ("meta", "meta"))


@overload
def to_slayer_sql(query_or_stages: QueryInput | Sequence[QueryInput], *, catalog: None = None) -> str: ...


@overload
def to_slayer_sql(query_or_stages: QueryInput | Sequence[QueryInput], *,
                  catalog: CatalogResolver) -> Awaitable[str]: ...


def to_slayer_sql(query_or_stages: QueryInput | Sequence[QueryInput], *,
                  catalog: Optional[CatalogResolver] = None) -> str | Awaitable[str]:
    """``query_or_stages`` (a query, its dict form, or stages with the final query last) as one SLayer SQL statement;
    an invalid query fails with its own validation error. Given a ``catalog`` (awaited then), each name ``FROM`` would
    capture is written out as what the query reads it as."""
    dumps = _dumps(query_or_stages)
    if catalog is None:
        return _statement(dumps, readings=[_Reading()] * len(dumps))
    return _printed_with(dumps, catalog=catalog)


async def _printed_with(dumps: List[Dict[str, Any]], *, catalog: CatalogResolver) -> str:
    readings = [await _reading(d, stages=dumps[:i], catalog=catalog) for i, d in enumerate(dumps)]
    return _statement(dumps, readings=readings)


def _dumps(query_or_stages: QueryInput | Sequence[QueryInput]) -> List[Dict[str, Any]]:
    """The queries as JSON dumps in the order they print; a set query is refused."""
    stages = list(query_or_stages) if isinstance(query_or_stages, (list, tuple)) else [query_or_stages]
    queries = [query_list_entry(s) for s in stages]
    set_query = next((q for q in queries if isinstance(q, SetQuery)), None)
    if set_query is not None:  # DEV-2570 prints set queries.
        raise UnsupportedSlayerSqlError(construct=set_query.operator, reason="printing a set query")
    return _reading_order([q.model_dump(mode="json") for q in queries])


def _statement(dumps: List[Dict[str, Any]], *, readings: List["_Reading"]) -> str:
    ctes = [Cte(name=SqlName(name=d.get("name") or f"stage_{i}"), query=_query(d, top=False, reading=r))
            for i, (d, r) in enumerate(zip(dumps[:-1], readings), start=1)]
    final = _query(dumps[-1], top=True, reading=readings[-1])
    return render_statement(final.model_copy(update={"ctes": tuple(ctes)}))


class _Relation(BaseModel):
    """A population's relations as the catalog has them: their folded column names; a named population's fields (a
    stage's every column), measures and model-scoped metrics, as spelled, and the portable formulas of those
    metrics; and each dataset name an alias of it hides with the alias whose path reaches that dataset."""

    columns: Set[str] = set()
    fields: List[str] = []
    measures: List[str] = []
    model_metrics: List[str] = []
    scoped: Dict[str, str] = {}
    hidden: Dict[str, str] = {}
    #: Each folded column name with its declared spelling.
    spellings: Dict[str, str] = {}


class _Reading(BaseModel):
    """What the catalog says of one query's names: each bare name ``FROM`` would capture that the query reads as
    something else, folded, with that thing written out; each dataset name an alias hides, folded, with the alias
    whose path reaches it."""

    names: Dict[str, str] = {}
    hidden: Dict[str, str] = {}
    #: Each folded column name of a ``FROM`` of one dataset, qualified by it: how an order key naming it is read.
    columns: Dict[str, str] = {}
    #: A named population's fields, measures and model-scoped metrics, as spelled.
    own: Optional[_Relation] = None
    #: A named dataset population, and each folded name an entry declares that is none of its columns, with the
    #: entry's expression: ``<population>.<name>`` reads that entry.
    population: Optional[str] = None
    results: Dict[str, str] = {}
    #: Each folded name a bare name may read, with its declared spelling: how a quoted one is written.
    spellings: Dict[str, str] = {}

    def written_out(self, text: str, *, own: Optional[str] = None, entry: bool = False) -> str:
        """``text``, of an entry when ``entry``, with each such name written out and each name a statement reads as a
        query quoted; ``own`` is the entry's own name, which it never reads."""
        return query_words_quoted(self._named(text, own=own, entry=entry), spellings=self.spellings)

    def _named(self, text: str, *, own: Optional[str], entry: bool) -> str:
        if not self.names and not self.hidden and not self.results:
            return text
        try:
            tree, spans = reference_spans(text)
        except ValueError:
            return text
        edits = [e for node in walk_parsed(tree) if id(node) in spans
                 for e in [self._edit(node, span=spans[id(node)], whole=len(text.rstrip()), own=own, entry=entry)]
                 if e is not None]
        for start, end, new in sorted(edits, reverse=True):
            text = f"{text[:start]}{new}{text[end:]}"
        return text

    def reads_own(self, node: Ref, *, entry: bool) -> bool:
        """Whether bare ``node`` reads the named population's own column before a name the query declares: in an
        entry its field or measure, elsewhere its field (the pre-2.0 reading, `queries/references`); a model-scoped
        metric's name never."""
        if self.own is None or _spelled(node, among=self.own.model_metrics):
            return False
        return _spelled(node, among=self.own.fields) or (entry and _spelled(node, among=self.own.measures))

    def _edit(self, node: Any, *, span: Tuple[int, int], whole: int, own: Optional[str], entry: bool
              ) -> Optional[Tuple[int, int, str]]:
        """The edit writing out ``node`` at ``span`` (``whole``: the text's length); ``None`` when it stays."""
        if isinstance(node, Ref) and not node.evaluated:
            found = None if self.reads_own(node, entry=entry) else self._declared_text(node, own=own)
            if found is None:
                return None
            return (*span, found if span == (0, whole) else _grouped(found))
        if isinstance(node, DottedRef) and node.parts[0].casefold() in self.hidden:
            return span[0], span[0], f"{self.hidden[node.parts[0].casefold()]}."
        found = self._result_text(node, own=own)
        if found is not None:
            return (*span, found if span == (0, whole) else _grouped(found))
        return None

    def _result_text(self, node: Any, *, own: Optional[str]) -> Optional[str]:
        """What ``<population>.<name>``, an entry's result name other than ``own``, names written out; ``None``
        when ``node`` is no such name."""
        if not (isinstance(node, DottedRef) and not node.evaluated and len(node.parts) == 2
                and self.population is not None and node.parts[0].casefold() == self.population.casefold()):
            return None
        name = node.parts[1].casefold()
        return None if own is not None and own.casefold() == name else self.results.get(name)

    def _declared_text(self, node: Ref, *, own: Optional[str]) -> Optional[str]:
        """What bare ``node`` names written out, a declaration other than ``own``; ``None`` when it names none."""
        name = node.name if node.quoted else node.name.casefold()
        return next((w for n, w in self.names.items() if (n == name if node.quoted else n.casefold() == name)
                     and (own is None or n.casefold() != own.casefold())), None)


async def _reading(dump: Dict[str, Any], *, stages: List[Dict[str, Any]], catalog: CatalogResolver) -> _Reading:
    """What ``catalog`` says of ``dump``'s names, it written over the earlier ``stages``."""
    population = dump.get("population")
    relation = await _from(population, stages=stages, catalog=catalog)
    columns, hidden = relation.columns, relation.hidden
    named_columns = await _column_names(dump, stages=stages, catalog=catalog)
    typed = _declared(dump, names=named_columns)
    declared = [(n, t) for n, t, _ in typed]
    # An unaliased entry's derived name: no SQL name reads it.
    derived = [(n, t) for n, t, aliased in typed if not aliased and n.casefold() not in columns]
    spellings = {**{n.casefold(): n for n, _ in reversed(declared)}, **relation.spellings}
    if not columns and not hidden and not derived:
        return _Reading(spellings=spellings)
    qualified = {c: f"{sql_name_text(population)}.{c}" for c in columns} if isinstance(population, str) else {}
    names: Dict[str, str] = {}
    captured = [(n, t) for n, t in [*declared, *relation.scoped.items()] if n.casefold() in columns]
    for name, text in [*captured, *derived]:
        if not any(n.casefold() == name.casefold() for n in names):
            names[name] = text
    own = relation if isinstance(population, str) else None
    named = population if isinstance(population, str) and _stage(population, stages=stages) is None else None
    # An entry reading ``<population>.<name>`` itself declares no such result: that is the population's column.
    results = {n.casefold(): t for n, t in reversed(declared) if named is not None and n.casefold() not in columns
               and not _reads_name(t, parts=(named, n))}
    for _ in range(len(names) + len(results)):  # a declaration reading another is written out through it
        reading = _Reading(names=names, hidden=hidden, own=own, population=named, results=results,
                           spellings=spellings)
        names = {n: reading.written_out(t, own=n, entry=True) for n, t in names.items()}
        results = {n: reading.written_out(t, own=n, entry=True) for n, t in results.items()}
    return _Reading(names=names, hidden=hidden, columns=qualified, own=own, population=named, results=results,
                    spellings=spellings)


def _reads_name(text: str, *, parts: Tuple[str, str]) -> bool:
    """Whether ``text`` reads the dotted name ``parts``, in any case."""
    folded = tuple(p.casefold() for p in parts)
    try:
        tree = _parsed(text)
    except ValueError:  # an invalid text fails where it prints
        return False
    return any(isinstance(n, DottedRef) and tuple(p.casefold() for p in n.parts) == folded
               for n in (walk_parsed(tree) if tree is not None else ()))


def _spelled(node: Ref, *, among: Sequence[str]) -> bool:
    """Whether ``node`` names one of ``among``: a double-quoted name by its exact spelling only."""
    return node.name in among if node.quoted else any(n.casefold() == node.name.casefold() for n in among)


def _grouped(text: str) -> str:
    """``text`` as an operand: parenthesised unless it is one term."""
    tree = _parsed(text)
    one = isinstance(tree, (Ref, DottedRef, AggCall, AggOf, TransformCall, WindowCall, ScalarCall, Cast, Literal))
    return text if one else f"({text})"


def _entries(dump: Dict[str, Any]) -> List[Tuple[Dict[str, Any], str]]:
    """``dump``'s dimensions, time dimensions and metrics in column order, each with its expression."""
    printed = _Printed(dump, top=True)
    return [*((d, d["field"]) for d in printed.dimensions),
            *((t, f"date_trunc('{t['granularity']}', {t['field']})") for t in printed.time_dimensions),
            *((m, m["metric"]) for m in printed.metrics)]


async def _column_names(dump: Dict[str, Any], *, stages: List[Dict[str, Any]], catalog: CatalogResolver
                        ) -> List[Optional[str]]:
    """The column name of each of ``dump``'s entries as ``catalog`` names the query's columns; ``None`` for each
    when it names them other than one per entry."""
    width = len(_entries(dump))
    try:
        names = await catalog.stage_columns({k: v for k, v in dump.items() if k not in ("filters", "order", "limit",
                                                                                         "offset", "name")},
                                            stages=list(stages))
    except Exception:  # noqa: BLE001 — a query naming nothing the catalog knows declares no name it reads
        names = []
    return list(names) if len(names) == width else [None] * width


def _declared(dump: Dict[str, Any], *, names: List[Optional[str]]) -> List[Tuple[str, str, bool]]:
    """Each name ``dump``'s entries declare (``names``: their column names), with the expression it reads (a
    declared type as a cast to it) and whether it is the entry's alias."""
    out: List[Tuple[str, str, bool]] = []
    for (entry, text), name in zip(_entries(dump), names):
        declared = entry.get("alias") or name
        tree = _parsed(text)
        if declared is None or (isinstance(tree, Ref) and tree.name.casefold() == declared.casefold()):
            continue  # an entry naming a model-scoped metric declares no name of its own
        typed = CAST_TYPES.get(DataType(entry["datatype"])) if entry.get("datatype") else None
        out.append((declared, f"CAST({text} AS {typed})" if typed is not None else text, bool(entry.get("alias"))))
    return out


async def _from(population: Any, *, stages: List[Dict[str, Any]], catalog: CatalogResolver) -> _Relation:
    """What ``catalog`` has of ``population``'s relations."""
    if population is None:
        return _Relation()
    if isinstance(population, str):
        stage = _stage(population, stages=stages)
        if stage is not None:
            earlier = stages[:stages.index(stage)]
            names = list(await catalog.stage_columns(stage, stages=earlier))
            return _Relation(columns={c.casefold() for c in names}, fields=names, spellings=_spellings_of(names))
        dataset = await _dataset(population, catalog=catalog)
        if dataset is None:
            return _Relation()
        return _Relation(columns=_columns(dataset), fields=list(dataset.fields),
                         measures=[m.name for m in dataset.measures], model_metrics=list(dataset.model_metrics),
                         scoped=dict(dataset.model_metric_expressions), spellings=_read_spellings(dataset))
    return await _joined_from(population, stages=stages, catalog=catalog)


async def _joined_from(population: Dict[str, Any], *, stages: List[Dict[str, Any]], catalog: CatalogResolver
                       ) -> _Relation:
    """``_from`` of a joined ``population``."""
    operands: List[Tuple[str, str]] = []
    _operands(population, out=operands)
    columns: Set[str] = set()
    spellings: Dict[str, str] = {}
    read: Dict[str, CatalogDataset] = {}
    for name, alias in operands:
        stage = _stage(name, stages=stages)
        if stage is not None:
            names = list(await catalog.stage_columns(stage, stages=stages[:stages.index(stage)]))
            columns |= {c.casefold() for c in names}
            spellings = {**_spellings_of(names), **spellings}
            continue
        dataset = await _dataset(name, catalog=catalog)
        if dataset is not None:
            columns |= _columns(dataset)
            spellings = {**_read_spellings(dataset), **spellings}
            read[alias] = dataset
    return _Relation(columns=columns, hidden=_hidden(operands, read=read, stages=stages), spellings=spellings)


def _hidden(operands: List[Tuple[str, str]], *, read: Dict[str, CatalogDataset], stages: List[Dict[str, Any]]
            ) -> Dict[str, str]:
    """Each dataset name an alias hides, folded, with the one alias whose dataset reaches it."""
    hidden: Dict[str, str] = {}
    for name, alias in operands:
        if alias.casefold() == name.casefold() or _stage(name, stages=stages) is not None:
            continue
        reaching = [a for a, d in read.items() if any(name.casefold() in (e.to.casefold(), e.name.casefold())
                                                      for e in d.traversal)]
        if len(reaching) == 1:
            hidden[name.casefold()] = reaching[0]
    return hidden


def _operands(relation: Dict[str, Any], *, out: List[Tuple[str, str]]) -> None:
    """Each dataset or stage operand of joined ``relation`` with its alias, in order."""
    out.append((relation["dataset"], relation.get("alias") or relation["dataset"]))
    for step in relation.get("joins") or []:
        if step.get("relation") is not None:
            _operands(step["relation"], out=out)
        elif step.get("dataset") is not None:
            out.append((step["dataset"], step.get("alias") or step["dataset"]))


def _stage(name: str, *, stages: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """The stage ``name`` names, its case ignored as a native query ignores it; ``None`` when none does."""
    return next((s for s in stages if (s.get("name") or "").casefold() == name.casefold()), None)


def _columns(dataset: CatalogDataset) -> Set[str]:
    return set(_dataset_spellings(dataset))


def _dataset_spellings(dataset: CatalogDataset) -> Dict[str, str]:
    """Each folded field and measure name of ``dataset``, with its declared spelling."""
    return _spellings_of([*dataset.fields, *(m.name for m in dataset.measures)])


def _read_spellings(dataset: CatalogDataset) -> Dict[str, str]:
    """``_dataset_spellings`` with the model-scoped metrics ``dataset`` reads, its own names first."""
    return {**_spellings_of(dataset.model_metrics), **_dataset_spellings(dataset)}


def _spellings_of(names: Sequence[str]) -> Dict[str, str]:
    """Each folded name of ``names``, with its first spelling."""
    return {n.casefold(): n for n in reversed(names)}


async def _dataset(name: str, *, catalog: CatalogResolver) -> Optional[CatalogDataset]:
    """The one dataset bare ``name`` names in ``catalog``, if any, its case ignored as a native query ignores it."""
    found = [(m, d) for m in await catalog.models() if not m.alias for d in m.datasets if d.casefold() == name.casefold()]
    return await catalog.dataset(model=found[0][0], name=found[0][1]) if len(found) == 1 else None


def _reading_order(dumps: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """The stages in list order, each after the stages it reads as its population; the final query last."""
    *stages, final = dumps
    left = list(stages)
    out: List[Dict[str, Any]] = []
    while left:
        names = {(s.get("name") or "").casefold() for s in left}
        ready = next((s for s in left if not {r.casefold() for r in _stage_reads(s)} & names), left[0])
        out.append(ready)
        left.remove(ready)
    return [*out, final]


def _stage_reads(dump: Dict[str, Any]) -> Set[str]:
    """The names a dumped stage reads a relation by: its population's, each dataset it extends or relates to, and
    each relation a path of its text passes through."""
    out = _reads(dump.get("population"))
    for extension in dump.get("extensions") or []:
        out |= {extension["dataset"], *(r["to"] for r in extension.get("relationships") or [])}
    for text in _Printed(dump, top=True).texts():
        try:
            tree = _parsed(text)
        except ValueError:  # an invalid text fails where it prints
            continue
        out |= {p for n in (walk_parsed(tree) if tree is not None else ()) if isinstance(n, DottedRef)
                for p in n.parts[:-1]}
    return out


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
    """``text``'s tree: as a native query reads it, else (a placeholder standing where a literal is checked) as the
    statement it prints as reads it; ``None`` when neither reads it."""
    try:
        return parse_expr(text)
    except ValueError:
        return statement_expression(statement_parameters(text))


def _column_name(text: str) -> str:
    """The result column a select item written ``text`` gets with no alias."""
    tree = _parsed(text)
    if isinstance(tree, DottedRef):
        return tree.parts[-1]
    if isinstance(tree, Ref):
        return tree.name
    return text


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


class _Printed:
    """One query's select items, clauses and settings, read off its JSON dump."""

    def __init__(self, dump: Dict[str, Any], *, top: bool, reading: Optional[_Reading] = None) -> None:
        self.dump = dump
        self.top = top
        self.reading = reading or _Reading()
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
                *(f[0] for f in self.fills if f is not None and f[0] is not None),
                *(m["metric"] for m in self.metrics), *self.filters, *(o["field"] for o in self.order)]

    def items(self) -> List[SelectItem]:
        out = self.reading.written_out
        items = [self.item(out(d["field"], own=d.get("alias"), entry=True), d,
                           [("label", d.get("label")),
                            ("dimension", True if isinstance(_parsed(d["field"]), DateTrunc) else None)])
                 for d in self.dimensions]
        items += [self.item(self.truncated(t), t, [("label", t.get("label")), ("date_range", t.get("date_range"))])
                  for t in self.time_dimensions]
        items += [self.item(_counted_once(out(m["metric"], own=m.get("alias"), entry=True)), m,
                            [(key, m.get(field)) for field, key in _METRIC_KEYS])
                  for m in self.metrics]
        return items

    def truncated(self, entry: Dict[str, Any]) -> str:
        """Time dimension ``entry`` as its ``date_trunc`` call, its names written out."""
        field = self.reading.written_out(entry["field"], own=entry.get("alias"), entry=True)
        return f"date_trunc('{entry['granularity']}', {field})"

    @staticmethod
    def item(text: str, entry: Dict[str, Any], options: List[Tuple[str, Any]]) -> SelectItem:
        alias = entry.get("alias")
        order = {k: i for i, k in enumerate(ITEM_OPTION_KEYS)}
        return SelectItem(expr=_expr(statement_parameters(text)), alias=SqlName(name=alias) if alias else None,
                          options=_options(sorted(options, key=lambda kv: order[kv[0]])))

    def clauses(self) -> Tuple[Optional[SqlExpr], Optional[SqlExpr], Optional[SqlExpr]]:
        """The filter conjuncts split by syntax: ``WHERE`` the row-level ones, ``QUALIFY`` those reading a window (and,
        beside a window over aggregates, the aggregate ones, which a native filter applies after it), ``HAVING`` the
        others."""
        windowed = any(_window_over_aggregates(t) for t in map(_parsed, self.texts()) if t is not None)
        clauses: Dict[str, List[str]] = {"where": [], "having": [], "qualify": []}
        for text in map(self.reading.written_out, self.filters):
            tree = _parsed(text)
            wrapped = _is_bool(tree, "and") or (_is_bool(tree, "or") and len(self.filters) > 1)
            printed = statement_parameters(_counted_once(text))
            clauses[_clause(tree, windowed=windowed)].append(f"({printed})" if wrapped else printed)
        where, having, qualify = (_expr(" AND ".join(c)) if c else None for c in clauses.values())
        return where, having, qualify

    def group_by(self) -> Optional[GroupBy]:
        keys = len(self.dimensions) + len(self.time_dimensions)
        if keys and any(self.fills):
            texts = [*(self.reading.written_out(d["field"], own=d.get("alias"), entry=True) for d in self.dimensions),
                     *(self.truncated(t) for t in self.time_dimensions)]
            return GroupBy(elements=tuple(
                GroupingElement(kind="key", expr=_expr(str(i)))
                if fill is None else GroupingElement(
                    kind="key", expr=_expr(text), fill=True,
                    fill_field=None if fill[0] is None else _expr(self.reading.written_out(fill[0].strip(), entry=True)))
                for i, (text, fill) in enumerate(zip(texts, self.fills), start=1)))
        if not self.metrics:
            return None
        if keys:
            return _ordinals(keys)
        unread = not all(_looks_aggregate(_parsed(self.reading.written_out(m["metric"], own=m.get("alias"), entry=True)))
                         for m in self.metrics)
        return GroupBy() if unread else None

    def order_by(self) -> Tuple[SqlOrderItem, ...]:
        return tuple(SqlOrderItem(expr=_expr(statement_parameters(_counted_once(self.ordered(o["field"])))),
                                  descending=o.get("direction") == "desc",
                                  nulls=o.get("nulls") or "default") for o in self.order)

    def ordered(self, field: str) -> str:
        """An order key with its names written out; one that is a bare name only when a column of ``FROM`` has it,
        qualified as the query reads it: ``ORDER BY`` reads an alias first. An alias another item's column shares is
        written as that item's position."""
        tree = _parsed(field)
        if isinstance(tree, Ref) and not tree.evaluated:
            placed = self.field_or_position(tree)
            if placed is not None:
                return placed
            if tree.quoted:
                return field
            folded = tree.name.casefold()
            if folded in self.reading.columns and not self.reading.reads_own(tree, entry=False) \
                    and any(n.casefold() == folded for n in self.reading.names):
                return self.reading.written_out(field)  # a declared name, read before the population's measure
            return query_words_quoted(self.reading.columns.get(folded, field), spellings=self.reading.spellings)
        return self.reading.written_out(field)

    def field_or_position(self, tree: Ref) -> Optional[str]:
        """Bare order key ``tree`` as a named population's field (read before an alias), else as the position of an
        alias another item's column shares; ``None`` when it is neither."""
        own = self.reading.own
        folded = tree.name.casefold()
        if own is not None and not tree.quoted and folded in self.reading.columns \
                and any(f.casefold() == folded for f in own.fields):
            return self.reading.columns[folded]
        outputs = self.outputs()
        if sum((o == tree.name) if tree.quoted else o.casefold() == folded for _, o in outputs) > 1:
            position = next((i for i, (alias, _) in enumerate(outputs, start=1) if alias == tree.name), None)
            if position is not None:
                return str(position)
        return None

    def outputs(self) -> List[Tuple[Optional[str], str]]:
        """Each select item's alias, if any, and its column name, in select order."""
        entries = [*((d, d["field"]) for d in self.dimensions), *((t, t["field"]) for t in self.time_dimensions),
                   *((m, m["metric"]) for m in self.metrics)]
        out: List[Tuple[Optional[str], str]] = []
        for entry, text in entries:
            out.append((entry.get("alias"), entry.get("alias") or _column_name(text)))
        return out

    def string_typed(self, variables: Dict[str, Any]) -> Dict[str, Any]:
        """``variables``, each the query reads only inside a string literal as the text it binds there: its literal
        prints as the bare placeholder."""
        quoted = set(text_variable_names(self.texts()))
        return {n: value_text(n, v) if n in quoted and not isinstance(v, (list, tuple)) else v
                for n, v in variables.items()}

    def settings(self) -> Optional[SqlOptions]:
        """Every setting not at its default, ``name`` on the outermost query only."""
        fields: List[Tuple[str, Any]] = []
        for key in SETTING_KEYS:
            value = self.dump.get(key)
            if key not in _DEFAULTS or key == "distinct_dimension_values" or (key == "name" and not self.top) \
                    or value == _DEFAULTS.get(key):
                value = None
            if key == "variables" and isinstance(value, dict):
                value = self.string_typed(value)
            fields.append((key, value))
        return _options(fields)


def _looks_aggregate(node: Any) -> bool:
    """Whether ``node`` aggregates, read from its syntax alone."""
    if isinstance(node, (AggOf, TransformCall)):
        return True
    if isinstance(node, (Ref, DottedRef)):
        return node.evaluated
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
    return any(_looks_aggregate(c) for c in children)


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


#: Stands for the ``i``-th aggregation call while the rest of an expression prints.
_MARK = "zzslayeragg{}"


def _counted_once(text: str) -> str:
    """``text`` with each outermost aggregation call as ``AGG(<call>)``, a window over one and a transform of one
    staying outside it; a per-partition aggregate is a row value, left as written. The rest is copied as written."""
    tree = _parsed(text)
    if tree is None or isinstance(tree, (Ref, DottedRef)):
        return text
    calls: List[AggCall] = []
    _marked(tree, calls, mark=_MARK)
    if not calls:
        return text
    spans = _call_spans(text, calls)
    if spans is None:
        return _rendered(text, tree)
    for start, end in sorted(spans, reverse=True):
        text = f"{text[:start]}AGG({text[start:end]}){text[end:]}"
    return text


def _filter_paren(text: str, end: int) -> Optional[int]:
    """The offset of the parenthesis opening a ``FILTER`` clause (any case) written from ``end``; ``None`` when none
    is."""
    i = len(text) - len(text[end:].lstrip())
    if text[i:i + 6].casefold() != "filter":
        return None
    j = len(text) - len(text[i + 6:].lstrip())
    return j if text[j:j + 1] == "(" else None


def _call_spans(text: str, calls: List[AggCall]) -> Optional[List[Tuple[int, int]]]:
    """Where each of ``calls`` is written in ``text``, its ``FILTER`` clause included; ``None`` when one is not
    found."""
    spans = sorted(call_spans(text), key=lambda c: c.start)
    out: List[Tuple[int, int]] = []
    for call in calls:
        wanted = canonical_metric_text(call.model_copy(update={"filter": None}))
        found = next((c for c in spans if not any(s <= c.start < e for s, e in out)
                      and _same_call(text[c.start:c.end], wanted)), None)
        if found is None:
            return None
        end = found.end
        paren = _filter_paren(text, end) if call.filter is not None else None
        if paren is not None:
            end = _closing(text, paren)
            if end is None:
                return None
        out.append((found.start, end))
    return out


def _same_call(written: str, wanted: str) -> bool:
    try:
        return canonical_metric_text(parse_expr(written)) == wanted
    except ValueError:
        return False


def _closing(text: str, paren: int) -> Optional[int]:
    """The offset just past the parenthesis closing the one at ``paren``, quotes skipped."""
    depth, i, quote = 0, paren, None
    while i < len(text):
        c = text[i]
        if quote is not None:
            quote = None if c == quote else quote
        elif c in "'\"":
            quote = c
        elif c == "(":
            depth += 1
        elif c == ")":
            depth -= 1
            if depth == 0:
                return i + 1
        i += 1
    return None


def _rendered(text: str, tree: Any) -> str:
    """``tree`` rendered with each outermost aggregation call inside ``AGG``."""
    mark = _MARK
    while mark.format("") in text:  # a name the query's own text does not hold
        mark = f"z{mark}"
    calls: List[AggCall] = []
    marked = _marked(tree, calls, mark=mark)
    out = canonical_metric_text(marked)
    for i, call in reversed(list(enumerate(calls))):  # the longer index first: mark 1 is a prefix of mark 10
        out = out.replace(mark.format(i), f"AGG({canonical_metric_text(call)})")
    return out


def _marked(node: Any, calls: List[AggCall], *, mark: str) -> Any:
    # An aggregation named like a library function prints bare: the statement reads it as the one its dataset declares.
    if isinstance(node, AggCall) and node.agg.upper() not in ("METRIC", "GROUPING") and not partitioned(node) \
            and node.agg.lower() not in RESERVED_SCALAR_NAMES:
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


def _query(dump: Dict[str, Any], *, top: bool, reading: _Reading) -> SqlQuery:
    printed = _Printed(dump, top=top, reading=reading)
    where, having, qualify = printed.clauses()
    population = dump.get("population")
    select = SqlSelect(
        distinct=not printed.metrics and dump.get("distinct_dimension_values", True),
        items=tuple(printed.items()),
        source=_relation(population) if population is not None else None,
        where=where, group_by=printed.group_by(), having=having, qualify=qualify,
    )
    # An extension adding nothing has no spelling and no effect.
    extensions = [e for e in dump.get("extensions") or [] if e.get("metrics") or e.get("relationships")]
    return SqlQuery(extensions=tuple(_extension(e) for e in extensions), body=select,
                    order_by=printed.order_by(), limit=dump.get("limit"), offset=dump.get("offset"),
                    settings=printed.settings())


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
