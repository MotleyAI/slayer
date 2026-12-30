"""The relation a statement reads: its columns in native terms, and how a written name resolves to one."""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Sequence, Tuple

from pydantic import BaseModel, ConfigDict

from slayer.core.enums import DATE_PART_ALIASES, DataType, DatePart
from slayer.core.errors import SlayerSqlColumnError
from slayer.core.names import close_match
from slayer.core.syntax import DottedRef, Ref, SqlName, sql_name_text
from slayer.lang.catalog import CatalogDataset
from slayer.lang.guesses import guess_text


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


def same_name(written: SqlName, name: str) -> bool:
    """Whether ``written`` names ``name``: exactly when quoted, ignoring case otherwise."""
    return written.name == name if written.quoted else written.name.casefold() == name.casefold()


def reference_names(node: Ref | DottedRef) -> Tuple[SqlName, ...]:
    if isinstance(node, Ref):
        return (SqlName(name=node.name, quoted=node.quoted),)
    return tuple(SqlName(name=p, quoted=node.quoted_at(i)) for i, p in enumerate(node.parts))


def written_name(names: Sequence[SqlName]) -> str:
    return ".".join(n.name for n in names)


def _prefixed(names: Sequence[SqlName], qualifier: Sequence[SqlName]) -> bool:
    return len(names) > len(qualifier) and all(
        same_name(w, q.name) if not q.quoted else (w.name == q.name) for w, q in zip(names, qualifier))


def qualifier_of(source: Source, names: Sequence[SqlName]) -> Optional[Tuple[SqlName, ...]]:
    """The longest qualifier of ``source`` that ``names`` starts with."""
    return next((q for q in sorted(source.qualifiers, key=len, reverse=True) if _prefixed(names, q)), None)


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
    qualifiers = {q for c in source.columns for q in c.qualifiers}
    qualifier = next((q for q in sorted(qualifiers, key=len, reverse=True) if _prefixed(names, q)), None)
    if qualifier is not None:
        return _resolve_qualified(source, names, qualifier=qualifier, written=written)
    hidden = next((h for c in source.columns for h in c.hidden if _prefixed(names, h)), None)
    if hidden is not None:
        raise unknown_column(source, written, reason=f"{written_name(hidden)!r} is named by its alias here")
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
        element = next((c for c in own if c.element is not None), None)
        if element is not None:
            raise element_member(source, names, column=element)
        raise unknown_column(source, written, name=names[-1].name, among=own)
    return Resolved(column=found[0])


def refuse_hidden(source: Source, names: Sequence[SqlName], *, written: str) -> None:
    """Refuse ``names`` headed by a relation name its alias hides."""
    for hidden in source.hidden:
        if _prefixed(names, hidden):
            raise unknown_column(source, written, reason=f"{written_name(hidden)!r} is named by its alias here")


def resolve(source: Source, node: Ref | DottedRef) -> Resolved:
    """Resolve ``node`` in ``source``: a qualifier then a column (or a stage column by native name), a bare column, or
    an unresolved rest."""
    return _resolve_names(source=source, names=reference_names(node))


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
            raise unknown_column(source, written, name=names[-1].name)
        return Resolved(column=native, native=True)
    refuse_hidden(source, names, written=written)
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
    depth = 1
    while outer is not None:
        column = resolve(outer.source, node).column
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
        return element_member(source, names, column=column)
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
