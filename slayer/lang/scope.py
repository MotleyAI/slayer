"""The relation a statement reads: its columns in native terms, and how a written name resolves to one."""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Protocol, Sequence, Tuple

from pydantic import BaseModel, ConfigDict

from slayer.core.enums import DATE_PART_ALIASES, DataType, DatePart
from slayer.core.errors import SlayerSqlColumnError
from slayer.core.names import close_match
from slayer.core.spine_names import TIME_SPINE_DATASET
from slayer.core.syntax import DottedRef, Ref, SqlName, sql_name_text
from slayer.lang.catalog import CatalogDataset, CatalogRelationship
from slayer.lang.guesses import guess_text
from slayer.lang.readings import read, reading

#: The member of a list field naming its elements.
ELEMENTS = "value"


class Measure(BaseModel):
    """A measure column's meaning: its aggregate ``definition`` over the population's rows, in native terms, or the
    error ``refused`` raises when it cannot be evaluated here."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    name: str
    definition: Any = None
    refused: Optional[Exception] = None
    #: The dataset whose metric ``definition`` reads, where it is one: what ``PER`` writes it out from.
    dataset: Optional[CatalogDataset] = None

    def evaluated(self) -> Any:
        if self.refused is not None:
            raise self.refused
        return self.definition


class Column(BaseModel):
    """A column: a field (its row-level native ``value``) or a ``measure``. In a join, ``qualifiers`` name its relation
    (``hidden`` the names its alias hides) and ``alias`` is that relation's native alias; a ``merged`` column is a
    ``USING`` / ``NATURAL`` key, read only unqualified, and a ``consumed`` one an input of such a key, read only
    qualified."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    name: str
    value: Any = None
    measure: Optional[Measure] = None
    qualifiers: Tuple[Tuple[SqlName, ...], ...] = ()
    hidden: Tuple[Tuple[SqlName, ...], ...] = ()
    alias: Optional[str] = None
    merged: bool = False
    consumed: bool = False
    #: A column of an enclosing query joined in: read only where no column of the query's own has the name.
    outer: bool = False
    #: A dataset metric whose formula holds no aggregate: a per-row value, listed after the fields.
    metric: bool = False
    #: A hidden field or measure: left out of an error's listing, still a guess.
    unlisted: bool = False
    #: A field's type (a ``DataType`` value), where known.
    datatype: Optional[str] = None
    #: An ``UNNEST``'s element: how the statement reads it.
    element: Optional[str] = None


class Source(BaseModel):
    """A bound relation: the native population its rows come from (a dataset or a stage; ``None`` without ``FROM``),
    its columns, its columns by native name (a stage's), the row filters its subqueries applied (native trees), the
    query-local relationships they read by, the names a native query reaches from it, the qualifiers naming it and the
    names its alias hides; ``composed`` when it is a subquery read in place rather than a dataset or a stage."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    population: Any = None
    dataset: Optional[CatalogDataset] = None
    columns: List[Column]
    native: List[Column] = []
    filters: List[Any] = []
    relationships: List[Dict[str, Any]] = []
    reachable: List[str] = []
    qualifiers: List[Tuple[SqlName, ...]] = []
    hidden: List[Tuple[SqlName, ...]] = []
    #: A join of relations: each column carries the qualifiers naming its relation.
    joined: bool = False
    #: In a join, each alias of a stored dataset: that dataset.
    operands: Dict[str, CatalogDataset] = {}
    composed: bool = False

    def named(self, alias: Optional[SqlName], *, names: Sequence[Tuple[SqlName, ...]]) -> "Source":
        """This relation under ``alias`` when given (hiding ``names``), else under ``names``; a join read in place is
        one relation then, each column named by that qualifier alone."""
        qualifiers, hidden = ([(alias,)], list(names)) if alias is not None else (list(names), [])
        update: Dict[str, Any] = {"qualifiers": qualifiers, "hidden": hidden}
        if self.joined and alias is not None:
            update["columns"] = [c if c.outer else c.model_copy(update={"qualifiers": tuple(qualifiers), "hidden": ()})
                                 for c in self.columns]
        return self.model_copy(update=update)


class Resolved(BaseModel):
    """What a written reference names: a ``column`` (``native`` when found by its native name), or the ``rest`` of a
    dotted name after a qualifier (``qualified``) or none, for the caller to judge; in a join, ``alias`` is the relation
    the qualifier names."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    column: Optional[Column] = None
    native: bool = False
    rest: Tuple[SqlName, ...] = ()
    alias: Optional[str] = None
    qualified: bool = False
    #: The relation name heading it that an alias hides in this query.
    hidden: Optional[Tuple[SqlName, ...]] = None
    #: How many queries out its column is read: 0 for this query's.
    depth: int = 0


def same_name(written: SqlName, name: str) -> bool:
    """Whether ``written`` names ``name``: exactly when quoted, ignoring case otherwise."""
    return written.name == name if written.quoted else written.name.casefold() == name.casefold()


def reference_names(node: Ref | DottedRef) -> Tuple[SqlName, ...]:
    if isinstance(node, Ref):
        return (SqlName(name=node.name, quoted=node.quoted),)
    return tuple(SqlName(name=p, quoted=node.quoted_at(i)) for i, p in enumerate(node.parts))


def written_name(names: Sequence[SqlName]) -> str:
    """``names`` joined; a quoted ``*`` stays quoted, so it never reads as the row wildcard."""
    return ".".join(sql_name_text(n.name, quoted=True) if n.quoted and n.name == "*" else n.name for n in names)


def _prefixed(names: Sequence[SqlName], qualifier: Sequence[SqlName]) -> bool:
    return len(names) > len(qualifier) and all(
        same_name(w, q.name) if not q.quoted else (w.name == q.name) for w, q in zip(names, qualifier))


def qualifier_of(source: Source, names: Sequence[SqlName]) -> Optional[Tuple[SqlName, ...]]:
    """The longest qualifier of ``source`` that ``names`` starts with."""
    return next((q for q in sorted(source.qualifiers, key=len, reverse=True) if _prefixed(names, q)), None)


def _relation_qualifier(source: Source, names: Sequence[SqlName]) -> Optional[Tuple[SqlName, ...]]:
    """The longest qualifier of a relation of ``source`` that ``names`` starts with."""
    if not source.joined:
        return qualifier_of(source, names)
    qualifiers = {q for c in source.columns for q in c.qualifiers}
    return next((q for q in sorted(qualifiers, key=len, reverse=True) if _prefixed(names, q)), None)


def _hidden_by(source: Source, names: Sequence[SqlName]) -> Optional[Tuple[SqlName, ...]]:
    """The relation name heading ``names`` that an alias of ``source`` hides."""
    hidden = [h for c in source.columns for h in c.hidden] if source.joined else source.hidden
    return next((h for h in hidden if _prefixed(names, h)), None)


def hidden_name(source: Source, hidden: Sequence[SqlName], *, written: str) -> SlayerSqlColumnError:
    """``written``, headed by a relation name its alias hides: no guess is made from a dotted name."""
    return SlayerSqlColumnError(name=written, candidates=[c.name for c in source.columns if not c.unlisted],
                                reason=f"{written_name(hidden)!r} is named by its alias here")


def find_column(source: Source, name: SqlName, *, written: str) -> Optional[Column]:
    """The column ``name`` names, its exact spelling first; ``None`` when none does. Raises ``SlayerSqlColumnError``
    when several do."""
    if source.joined:
        return _joined_column(source, name, written=written)
    found = [c for c in source.columns if same_name(name, c.name)]
    exact = [c for c in found if c.name == name.name]
    if len(found) > 1 and len(exact) == 1:
        return exact[0]
    if len(found) > 1:
        raise SlayerSqlColumnError(name=written, candidates=[c.name for c in source.columns], ambiguous=True,
                                   reason=f"the column {written!r} is ambiguous: the relation has {len(found)} of that name")
    return found[0] if found else None


def unknown_column(source: Source, written: str, reason: Optional[str] = None, *, name: Optional[str] = None,
                   among: Optional[Sequence[Column]] = None, also: Sequence[str] = ()) -> SlayerSqlColumnError:
    """``written``, naming no column: the relation's listed columns, and a guess for its last segment ``name`` among
    ``among`` (the columns an unqualified name reads, by default) and ``also``."""
    readable = among if among is not None else [c for c in source.columns if not (source.joined and c.consumed)]
    guess = close_match(name=name if name is not None else written, candidates=[*(c.name for c in readable), *also])
    return SlayerSqlColumnError(name=written, candidates=[c.name for c in source.columns if not c.unlisted],
                                reason=reason, suggestion=guess_text(sql_name_text(guess) if guess else None))


def _joined_column(source: Source, name: SqlName, *, written: str) -> Optional[Column]:
    """An unqualified name in a join: the one column of that name no ``USING`` / ``NATURAL`` key consumed, the query's
    own before an enclosing query's."""
    found = [c for c in source.columns if not c.consumed and same_name(name, c.name)]
    found = [c for c in found if not c.outer] or found
    if len(found) > 1:
        candidates = [f"{written_name(c.qualifiers[0])}.{c.name}" if c.qualifiers else c.name for c in found]
        raise SlayerSqlColumnError(name=written, candidates=candidates, ambiguous=True,
                                   reason=f"the column {written!r} is ambiguous: {', '.join(candidates)} each have it")
    return found[0] if found else None


def _resolve_joined(source: Source, names: Tuple[SqlName, ...], *, written: str) -> Resolved:
    qualifier = _relation_qualifier(source=source, names=names)
    if qualifier is not None:
        return _resolve_qualified(source, names, qualifier=qualifier, written=written)
    hidden = _hidden_by(source=source, names=names)
    if hidden is not None:
        return Resolved(rest=tuple(names), hidden=hidden)
    if len(names) == 1:
        column = _joined_column(source, names[0], written=written)
        return Resolved(column=column) if column is not None else Resolved(rest=(names[0],))
    return Resolved(rest=tuple(names))


def _resolve_qualified(source: Source, names: Tuple[SqlName, ...], *, qualifier: Tuple[SqlName, ...],
                       written: str) -> Resolved:
    """``names`` headed by a joined relation's ``qualifier``: that relation's column, or an unresolved rest."""
    own = sorted((c for c in source.columns if qualifier in c.qualifiers), key=lambda c: c.outer)
    rest = names[len(qualifier):]
    if len(rest) > 1:
        return Resolved(rest=tuple(rest), alias=own[0].alias if own else None, qualified=True)
    found = [c for c in own if same_name(names[-1], c.name)]
    found = [c for c in found if not c.outer] or found
    exact = [c for c in found if c.name == names[-1].name]
    found = exact if len(found) > 1 and len(exact) == 1 else found
    if len(found) > 1:
        raise SlayerSqlColumnError(name=written, candidates=[c.name for c in own], ambiguous=True,
                                   reason=f"the column {written!r} is ambiguous: the relation has {len(found)} "
                                          "of that name")
    if not found:
        return _unfound_member(source=source, names=names, own=own, rest=rest)
    return Resolved(column=found[0])


def _unfound_member(source: Source, names: Tuple[SqlName, ...], *, own: List[Column],
                    rest: Tuple[SqlName, ...]) -> Resolved:
    """A member no column of the relation names: a list element's ``value`` is read as the element, any other
    member of an element refused, else an unresolved rest."""
    element = next((c for c in own if c.element is not None), None)
    if element is None:
        return Resolved(rest=tuple(rest), alias=own[0].alias if own else None, qualified=True)
    refused = element_member(source=source, names=names, column=element)
    if not same_name(names[-1], ELEMENTS) or element.element is None:
        raise refused
    read(refused.carrying(reading(written=".".join(_spelled(names)), read_as=element.element)))
    return Resolved(column=element)


def relation_qualifier(source: Source, names: Sequence[SqlName]) -> Optional[Tuple[SqlName, ...]]:
    """The longest qualifier of a relation of ``source`` that ``names`` starts with."""
    return _relation_qualifier(source=source, names=names)


def own_columns(source: Source, names: Sequence[SqlName]) -> Optional[List[Column]]:
    """The columns of the relation of ``source`` whose qualifier heads ``names``; ``None`` when none does."""
    qualifier = _relation_qualifier(source=source, names=names)
    if qualifier is None:
        return None
    return [c for c in source.columns if not source.joined or qualifier in c.qualifiers]


def refuse_hidden(source: Source, names: Sequence[SqlName], *, written: str) -> None:
    """Refuse ``names`` headed by a relation name its alias hides."""
    hidden = _hidden_by(source=source, names=names)
    if hidden is not None:
        raise hidden_name(source=source, hidden=hidden, written=written)


def resolve(source: Source, node: Ref | DottedRef, *, outer: Optional["OuterScope"] = None) -> Resolved:
    """Resolve ``node`` in ``source``: a qualifier then a column (or a stage column by native name), a bare column, or
    an unresolved rest. A name headed by a relation name its alias hides is the column of the query of ``outer`` whose
    relation has that name, and refused when none has."""
    names = reference_names(node)
    found = _resolve_names(source=source, names=names)
    if found.hidden is None:
        return found
    hit = resolve_outer(outer, node)
    if hit is None:
        raise hidden_name(source=source, hidden=found.hidden, written=written_name(names))
    return Resolved(column=hit[0], depth=hit[1])


def _resolve_names(source: Source, names: Tuple[SqlName, ...]) -> Resolved:
    written = written_name(names)
    if source.joined:
        return _resolve_joined(source, names, written=written)
    qualifier = qualifier_of(source, names)
    if qualifier is not None:
        rest = names[len(qualifier):]
        if len(rest) > 1:
            return Resolved(rest=tuple(rest), qualified=True)
        column = find_column(source, names[-1], written=written)
        if column is not None:
            return Resolved(column=column)
        native = next((c for c in source.native if same_name(names[-1], c.name)), None)
        if native is None:
            return Resolved(rest=tuple(rest), qualified=True)
        return Resolved(column=native, native=True)
    hidden = _hidden_by(source=source, names=names)
    if hidden is not None:
        return Resolved(rest=tuple(names), hidden=hidden)
    if len(names) == 1:
        column = find_column(source, names[0], written=written)
        return Resolved(column=column) if column is not None else Resolved(rest=(names[0],))
    return Resolved(rest=tuple(names))


class OuterScope(BaseModel):
    """The relation of the query enclosing a subquery, and that query's own enclosing scope."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    source: Source
    parent: Optional["OuterScope"] = None


def resolve_outer(outer: Optional[OuterScope], node: Ref | DottedRef) -> Optional[Tuple[Column, int]]:
    """The column of an enclosing query ``node`` names and how many levels out it is; ``None`` when none does."""
    depth, names = 1, reference_names(node)
    while outer is not None:
        column = _resolve_names(source=outer.source, names=names).column
        if column is not None:
            return column, depth
        outer, depth = outer.parent, depth + 1
    return None


def typed(source: Source, value: Any) -> Optional[str]:
    """The type of the column of ``source`` whose value ``value`` is, where known."""
    return next((c.datatype for c in source.columns if c.measure is None and c.value == value), None)


_TIMESTAMPS = (DataType.DATETIME.value, DataType.DATETIME_TZ.value)
_DATE_BUCKETS = ("year", "quarter", "month", "week", "day")
_TIME_OF_DAY = frozenset({DatePart.HOUR, DatePart.MINUTE, DatePart.SECOND, DatePart.MILLISECOND})


def field_member(*, source: Source, names: Tuple[SqlName, ...], element: str = "e",
                 lists: bool = True) -> Optional[SlayerSqlColumnError]:
    """``names``, naming no column, as a member of the field its leading part names: refused with the field's fix by
    its type, a list's elements read as ``element``; ``None`` when the leading part names no field (or, without
    ``lists``, a list)."""
    if len(names) < 2:
        return None
    try:
        column = _resolve_names(source=source, names=names[:-1]).column
    except SlayerSqlColumnError:
        return None
    if column is None or column.measure is not None or not lists and column.datatype == DataType.ARRAY.value:
        return None
    if column.element is not None:
        return element_member(source=source, names=names, column=column)
    field, member = written_name(names[:-1]), names[-1].name
    kind = {DataType.ARRAY.value: "a list", DataType.DATE.value: "a date"}.get(column.datatype or "") or (
        "a timestamp" if column.datatype in _TIMESTAMPS else None)
    reason = f"{field!r} is {kind} and has no member {member!r}" if kind else f"{field!r} has no member {member!r}"
    spelled = ".".join(sql_name_text(n.name, quoted=n.quoted) for n in names[:-1])
    return SlayerSqlColumnError(name=written_name(names), candidates=[c.name for c in source.columns if not c.unlisted],
                                reason=reason, suggestion=_member_fix(datatype=column.datatype, field=spelled,
                                                                      member=member, element=element))


def element_member(source: Source, names: Sequence[SqlName], *, column: Column) -> SlayerSqlColumnError:
    """``names``, a member read off the ``UNNEST`` element ``column``: the element is read by its own name."""
    return SlayerSqlColumnError(
        name=written_name(names), candidates=[c.name for c in source.columns if not c.unlisted],
        reason=f"{written_name(names[:-1])!r} is an UNNEST alias and has no member {names[-1].name!r}",
        suggestion=f"{column.element} is the list's element itself: read {column.element}.")


def _member_fix(*, datatype: Optional[str], field: str, member: str, element: str) -> Optional[str]:
    if datatype == DataType.ARRAY.value:
        return f"Read its elements with CROSS JOIN UNNEST({field}) AS {element} in FROM."
    if datatype not in (DataType.DATE.value, *_TIMESTAMPS):
        return None
    unit = member.lower()
    date = datatype == DataType.DATE.value
    if unit in _DATE_BUCKETS or not date and unit in ("hour", "minute", "second"):
        return f"Group by date_trunc('{unit}', {field})."
    part = DATE_PART_ALIASES.get(unit) or next((p for p in DatePart if p.value == unit), None)
    if part is None or date and part in _TIME_OF_DAY:
        return None
    return f"Read it with date_part('{unit}', {field})."


class Datasets(Protocol):
    """The stored datasets a path reads beyond the relations in scope."""

    async def named(self, name: SqlName) -> Optional[CatalogDataset]:
        """The one dataset bare ``name`` names for the statement, if any."""
        ...

    async def reached(self, relationship: CatalogRelationship) -> CatalogDataset:
        """The dataset ``relationship`` reaches."""
        ...


class Relation(BaseModel):
    """A relation in scope read from a stored dataset: its native ``alias`` in a join, the ``qualifier`` a statement
    names it by, and that ``dataset``."""

    model_config = ConfigDict(frozen=True)

    alias: Optional[str] = None
    qualifier: Tuple[SqlName, ...]
    dataset: CatalogDataset

    def spelled(self, *segments: str) -> str:
        """The path ``segments`` take from this relation, as a statement writes it."""
        return ".".join((*(sql_name_text(n.name, quoted=n.quoted) for n in self.qualifier), *segments))


class Path(BaseModel):
    """What a dotted path names: a ``column`` of a relation in scope, else the ``relation`` it starts at and the
    segments ``rest`` past it. Once walked: the relationships ``rest`` takes (``hops``), the dataset they reach
    (``target``), and the field or measure of it the last segment names (``member``), if it names one."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    column: Optional[Column] = None
    relation: Optional[Relation] = None
    rest: Tuple[SqlName, ...] = ()
    hops: Tuple[CatalogRelationship, ...] = ()
    target: Optional[CatalogDataset] = None
    member: Optional[str] = None


def relations(source: Source) -> List[Relation]:
    """The relations of ``source`` read from a stored dataset."""
    if source.composed:
        return []
    if not source.joined:
        dataset = source.dataset
        if dataset is None or source.population != dataset.name or not source.qualifiers:
            return []
        return [Relation(qualifier=source.qualifiers[0], dataset=dataset)]
    out: List[Relation] = []
    for alias, dataset in source.operands.items():
        qualifier = next((c.qualifiers[0] for c in source.columns if c.alias == alias and c.qualifiers and not c.outer),
                         None)
        if qualifier is not None:
            out.append(Relation(alias=alias, qualifier=qualifier, dataset=dataset))
    return out


def _spelled(names: Sequence[SqlName]) -> List[str]:
    return [sql_name_text(n.name, quoted=n.quoted) for n in names]


async def resolve_path(source: Source, names: Tuple[SqlName, ...], *, datasets: Datasets, walk: bool = False,
                       element: str = "e", also: Sequence[str] = (), lenient: bool = False) -> Path:
    """``names`` by the one order of a dotted path: a column; a path from an alias or a relation name; a member of a
    field, refused with the field's fix; a path headed by a dataset one relation of ``source`` reaches. With ``walk``
    (an ``UNNEST`` path) the segments past the relation are resolved too; ``also`` joins the guess of a path naming
    nothing; ``lenient``, such a path is returned with no relation."""
    written = written_name(names)
    path = _started(source=source, names=names, written=written)
    if path.column is not None:
        return path
    relation = path.relation
    member = field_member(source=source, names=names, element=element) if relation is None or len(path.rest) > 1 \
        else None
    if member is not None:
        raise member
    if relation is None:
        relation = await _reaching(source=source, names=names, datasets=datasets, also=also, lenient=lenient)
        if relation is None:
            return path
    path = path.model_copy(update={"relation": relation})
    return await _walked(path=path, datasets=datasets, written=written) if walk else path


def _started(source: Source, names: Tuple[SqlName, ...], *, written: str) -> Path:
    """The column ``names`` names, else the relation whose alias or name heads them and the rest; no relation for
    names no qualifier heads."""
    qualifier = _relation_qualifier(source=source, names=names)
    if qualifier is None:
        found = _resolve_names(source=source, names=names)
        if found.hidden is not None:
            raise hidden_name(source=source, hidden=found.hidden, written=written)
        return Path(column=found.column, rest=names)
    own = [c for c in source.columns if not source.joined or qualifier in c.qualifiers]
    rest = names[len(qualifier):]
    if len(rest) == 1 and any(same_name(rest[0], c.name) for c in own):
        return Path(column=_resolve_names(source=source, names=names).column)
    alias = next((c.alias for c in own if not c.outer), None)
    relation = next((r for r in relations(source) if not source.joined or r.alias == alias), None)
    if relation is None:
        raise unknown_column(source, written, name=names[-1].name, among=own)
    return Path(relation=relation, rest=rest)


async def _reaching(source: Source, names: Tuple[SqlName, ...], *, datasets: Datasets,
                    also: Sequence[str], lenient: bool = False) -> Optional[Relation]:
    """The one relation of ``source`` with a declared relationship, on either side, to the dataset heading ``names``;
    every other head is refused, save (``lenient``) one that names nothing known here: ``None``."""
    head, written, scope = names[0], written_name(names), relations(source)
    rest = _spelled(names[1:])
    named = await datasets.named(head)
    readings = [(r, e.name) for r in scope for e in r.dataset.relationships if same_name(head, e.to)]
    readings += [(r, e.name) for r in scope if named is not None for e in named.relationships
                 if e.to == r.dataset.name and e.model == r.dataset.model]
    if len(readings) == 1:
        return readings[0][0]
    listed = [c.name for c in source.columns if not c.unlisted]
    if readings:
        spelled = [r.spelled(sql_name_text(hop), *rest) for r, hop in readings]
        raise SlayerSqlColumnError(name=written, candidates=spelled, ambiguous=True,
                                   reason=f"the path {written!r} is ambiguous: {', '.join(spelled)} each read it")
    if named is not None or same_name(head, TIME_SPINE_DATASET):
        raise SlayerSqlColumnError(name=written, candidates=listed,
                                   reason=f"no relation of FROM has a relationship to {head.name!r}")
    owners = [r for r in scope if any(same_name(head, e.name) for e in r.dataset.relationships)]
    if owners:
        fixes = [r.spelled(*_spelled(names)) for r in owners]
        refused = SlayerSqlColumnError(name=written, candidates=listed,
                                       reason=f"{head.name!r} is a relationship, read from its relation",
                                       suggestion=f"Write {' or '.join(fixes)}.")
        if len(owners) > 1:
            raise refused
        read(refused.carrying(reading(written=".".join(_spelled(names)), read_as=fixes[0])))
        return owners[0]
    if lenient:
        return None
    raise unknown_column(source, written, name=names[-1].name, also=also)


def _members(dataset: CatalogDataset) -> Tuple[List[str], List[str]]:
    """``dataset``'s fields and measures: those an error lists, and all of them."""
    hidden = {f.name for f in dataset.listed if f.hidden} | {m.name for m in dataset.measures if m.hidden}
    every = [*dataset.fields, *(m.name for m in dataset.measures)]
    return [n for n in every if n not in hidden], every


async def _walked(path: Path, *, datasets: Datasets, written: str) -> Path:
    """``path`` with each segment past its relation resolved: a hop by its relationship's name or by the name of the
    dataset it reaches, the last segment also as a field or measure of the dataset reached before it."""
    relation = path.relation
    assert relation is not None
    current, hops = relation.dataset, []
    for i, name in enumerate(path.rest):
        # A relationship's own name precedes a dataset's, as natively.
        edges = [e for e in current.traversal if e.named and same_name(name, e.name)] or [
            e for e in current.traversal if same_name(name, e.to)]
        if len(edges) > 1:
            before, after = [sql_name_text(h.name) for h in hops], _spelled(path.rest[i + 1:])
            spelled = [relation.spelled(*before, sql_name_text(e.name), *after) for e in edges]
            raise SlayerSqlColumnError(name=written, candidates=spelled, ambiguous=True,
                                       reason=f"the path {written!r} is ambiguous: {', '.join(spelled)} each read it")
        if edges:
            hops.append(edges[0])
            current = await datasets.reached(edges[0])
            continue
        listed, every = _members(current)
        if i < len(path.rest) - 1:
            raise SlayerSqlColumnError(name=written, candidates=listed,
                                       reason=f"{name.name!r} names no relationship of {current.name!r}")
        member = next((n for n in every if same_name(name, n)), None)
        if member is None:
            guess = close_match(name=name.name, candidates=every)
            raise SlayerSqlColumnError(name=written, candidates=listed,
                                       suggestion=guess_text(sql_name_text(guess) if guess else None))
        return path.model_copy(update={"hops": tuple(hops), "target": current, "member": member})
    return path.model_copy(update={"hops": tuple(hops), "target": current})
