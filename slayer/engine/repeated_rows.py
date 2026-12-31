"""Rows a join may have repeated, and the duplicate-sensitive aggregations reading them (queries/joined-relations)."""

from __future__ import annotations

from typing import Dict, List, Mapping, Optional, Sequence, Tuple

from pydantic import BaseModel, ConfigDict

from slayer.core.enums import duplicate_sensitive
from slayer.core.errors import PartKind, QueryPart, RepeatedRowsError
from slayer.core.keys import FieldKey, FieldSqlKey, ValueKey, walk_value_keys
from slayer.core.models import RepeatedRows, SlayerDataset
from slayer.core.names import match_name
from slayer.core.query import SlayerQuery
from slayer.core.refs import key_display
from slayer.core.syntax import AggCall, DottedRef, TransformCall, canonical_metric_text, map_refs, parse_expr, walk_parsed
from slayer.core.warnings import RepeatedRowsWarning, repeated_rows_text

def read_repeated(key: ValueKey, *, root: SlayerDataset, paths: bool = False) -> Optional[RepeatedRows]:
    """The rows a join may have repeated that row-level ``key`` reads from ``root`` — a joined relation's aliases', or
    a stage's columns remembering them — with how ``key`` is read over the joined relation. With ``paths``, a row a
    relationship path reaches counts too: it is read once per row of ``root`` reaching it (``joined`` is empty)."""
    if root.repetition is not None:
        rows = root.repetition.repeated(frozenset(a for k in walk_value_keys(key) if (a := _alias_read(k, root=root))))
        return None if rows is None else rows.model_copy(update={"read": key_display(key)})
    found = next((root.repeated_rows[k.leaf] for k in walk_value_keys(key)
                  if isinstance(k, FieldKey) and not k.path and k.leaf in root.repeated_rows), None)
    if found is None:
        reached = next((k.path for k in walk_value_keys(key) if isinstance(k, (FieldKey, FieldSqlKey)) and k.path),
                       None) if paths else None
        return None if reached is None else RepeatedRows(alias=".".join(str(t) for t in reached), joined="",
                                                         condition="", read=key_display(key))
    if isinstance(key, FieldKey) and not key.path:
        return found
    return found.model_copy(update={"read": ""})  # computed over the stage: no one reading of the relation spells it


def _alias_read(key: ValueKey, *, root: SlayerDataset) -> Optional[str]:
    """The alias of joined relation ``root`` whose rows ``key`` reads, if any."""
    if not isinstance(key, (FieldKey, FieldSqlKey)):
        return None
    if key.path:
        token = key.path[0]
        return token if isinstance(token, str) and token in root.joined_aliases else None
    leaf = key.leaf if isinstance(key, FieldKey) else key.field_name
    return next((a for a, held in root.joined_columns.items() if leaf in (held.identity, *held.fields.values())), None)


def stage_repeated(fields: Mapping[str, ValueKey], *, root: Optional[SlayerDataset],
                   paths: bool = False) -> Dict[str, RepeatedRows]:
    """The fields of a raw-row stage over ``root`` (each one's key in ``fields``) that read rows a join may have
    repeated; with ``paths``, or a relationship path has reached."""
    if root is None:
        return {}
    return {name: rows for name, key in fields.items()
            if (rows := read_repeated(key, root=root, paths=paths)) is not None}


def set_repeated(branches: Sequence[Tuple[Mapping[str, RepeatedRows], Sequence[str], bool]], *, fields: Sequence[str],
                 operation: str, keeps_all: bool) -> Dict[str, RepeatedRows]:
    """The fields of set operation ``operation`` that remember repeated rows, by position in each branch (``(its
    fields remembering them, its field names, whether its rows are distinct)``): a ``union all``'s where any branch
    does, an ``intersect all``'s where any does and no branch's rows are distinct, an ``except all``'s where its
    first does; none when it keeps distinct rows."""
    if not keeps_all or (operation == "intersect" and any(distinct for _, _, distinct in branches)):
        return {}
    out: Dict[str, RepeatedRows] = {}
    for own, names, _ in branches[:1] if operation == "except" else branches:
        for field, name in zip(fields, names):
            if name in own:
                out.setdefault(field, own[name])
    return out


class RepeatedRead(BaseModel):
    """A duplicate-sensitive aggregation of a query over rows a join may have repeated: its ``part``, its text as the
    query wrote it, the rows it reads, and its fix."""

    model_config = ConfigDict(frozen=True)

    part: QueryPart
    aggregation: str
    rows: RepeatedRows
    fix: str

    def text(self) -> str:
        return repeated_rows_text(aggregation=self.aggregation, location=self.part.native(), alias=self.rows.alias,
                                  joined=self.rows.joined, condition=self.rows.condition, fix=self.fix)

    def warning(self) -> RepeatedRowsWarning:
        return RepeatedRowsWarning(aggregation=self.aggregation, location=self.part.native(), alias=self.rows.alias,
                                   joined=self.rows.joined, condition=self.rows.condition, fix=self.fix,
                                   entry=self.part)

    def refusal(self) -> RepeatedRowsError:
        error = RepeatedRowsError(summary=self.text(), part=self.part, suggestion=self.fix)
        error.repeated = self.warning()  # another language restates it
        return error


def repeated_reads(query: SlayerQuery, *, population: str, fields: Mapping[str, RepeatedRows]) -> List[RepeatedRead]:
    """Each duplicate-sensitive aggregation of ``query`` reading a field of its population (spelled ``population``)
    that remembers rows a join may have repeated (``fields``)."""
    if not fields:
        return []
    out: List[RepeatedRead] = []
    for part, text in _parts(query):
        try:
            parsed = parse_expr(text)
        except ValueError:
            continue  # its own bind reports it
        for node in walk_parsed(parsed):
            read = _repeated_read(node, part=part, population=population, fields=fields)
            # One warning per aggregation, at its first place.
            if read is not None and all(r.aggregation != read.aggregation for r in out):
                out.append(read)
    return out


def _repeated_read(node: object, *, part: QueryPart, population: str,
                   fields: Mapping[str, RepeatedRows]) -> Optional[RepeatedRead]:
    """``node`` as a duplicate-sensitive aggregation reading a field that remembers repeated rows, if it is one."""
    if not isinstance(node, AggCall) or node.distinct or not duplicate_sensitive(node.agg):
        return None
    found = next((f for r in _source_refs(node) if (f := _stage_field(r, population=population, fields=fields))), None)
    if found is None:
        return None
    over = _over_the_relation(node, population=population, fields=fields)
    written = "the same aggregation" if over is None else canonical_metric_text(over)
    fix = (f"Write {written} in a query whose population is the joined relation: there it counts each row of the "
           f"aliases it reads once.")
    return RepeatedRead(part=part, aggregation=canonical_metric_text(node), rows=fields[found], fix=fix)


def _parts(query: SlayerQuery) -> List[Tuple[QueryPart, str]]:
    """Each entry of ``query`` holding expression text, placed."""
    stage = query.name
    out: List[Tuple[QueryPart, str]] = []
    for i, m in enumerate(query.metrics or []):
        out.append((QueryPart(kind=PartKind.METRICS, name=m.alias or m.metric, stage=stage, index=i), m.metric))
    for i, d in enumerate(query.dimensions or []):
        out.append((QueryPart(kind=PartKind.DIMENSIONS, name=d.alias or d.field, stage=stage, index=i), d.field))
    for i, f in enumerate(query.filter_conditions):
        out.append((QueryPart(kind=PartKind.FILTERS, name=f, stage=stage, index=i), f))
    for i, o in enumerate(query.order or []):
        if o.raw_expression:
            out.append((QueryPart(kind=PartKind.ORDER, name=o.raw_expression, stage=stage, index=i), o.raw_expression))
    return out


def _source_refs(node: AggCall) -> List[DottedRef]:
    """The references ``node``'s source reads, a nested aggregation's left to it."""
    nested = {id(n) for t in walk_parsed(node.source) if isinstance(t, (AggCall, TransformCall))
              for n in walk_parsed(t)}
    return [n for n in walk_parsed(node.source) if isinstance(n, DottedRef) and id(n) not in nested]


def _stage_field(ref: DottedRef, *, population: str, fields: Mapping[str, RepeatedRows]) -> Optional[str]:
    if len(ref.parts) != 2 or match_name(name=ref.parts[0], declared=[population], quoted=ref.quoted_at(0)) is None:
        return None
    return match_name(name=ref.parts[1], declared=list(fields), quoted=ref.quoted_at(1))


def _over_the_relation(node: AggCall, *, population: str, fields: Mapping[str, RepeatedRows]) -> Optional[AggCall]:
    """``node`` with each field of ``population`` read as the joined relation writes it; ``None`` when one of them
    has no such reading."""
    unread: List[DottedRef] = []

    def respell(ref):
        if not isinstance(ref, DottedRef) or match_name(name=ref.parts[0], declared=[population],
                                                        quoted=ref.quoted_at(0)) is None:
            return ref
        found = _stage_field(ref, population=population, fields=fields)
        if found is None or not fields[found].read:
            unread.append(ref)
            return ref
        return parse_expr(fields[found].read)
    over = node.model_copy(update={"source": map_refs(node.source, respell)})
    return None if unread else over


def refuse_or_warn(reads: Sequence[RepeatedRead], *, mode: Optional[str]) -> List[RepeatedRowsWarning]:
    """The warnings of ``reads``; under ``to_many_handling: "error"`` the first one's refusal."""
    if reads and mode == "error":
        raise reads[0].refusal()
    return [r.warning() for r in reads]
