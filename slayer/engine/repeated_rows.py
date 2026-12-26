"""Rows a join may have repeated, and the duplicate-sensitive aggregations reading them (queries/joined-relations)."""

from __future__ import annotations

from typing import Dict, List, Mapping, Optional, Sequence, Tuple

from pydantic import BaseModel, ConfigDict

from slayer.core.enums import normalize_aggregation_name
from slayer.core.errors import PartKind, QueryPart, RepeatedRowsError, SlayerError
from slayer.core.keys import FieldKey, FieldSqlKey, ValueKey, walk_value_keys
from slayer.core.models import RepeatedRows, SlayerDataset
from slayer.core.names import match_name
from slayer.core.query import SlayerQuery
from slayer.core.refs import key_display
from slayer.core.syntax import AggCall, DottedRef, TransformCall, canonical_metric_text, map_refs, parse_expr, walk_parsed
from slayer.core.warnings import RepeatedRowsWarning, repeated_rows_text

#: The aggregations a repeated row cannot change (every other one, a custom one included, is duplicate-sensitive).
DUPLICATE_INSENSITIVE = frozenset({
    "min", "max", "count_distinct", "count_distinct_approx", "sum_distinct", "avg_distinct", "first", "last",
    "collect",
})


def read_repeated(key: ValueKey, *, root: SlayerDataset) -> Optional[RepeatedRows]:
    """The rows a join may have repeated that row-level ``key`` reads from ``root`` — a joined relation's aliases', or
    a stage's columns remembering them — with how ``key`` is read over the joined relation."""
    if root.repetition is not None:
        rows = root.repetition.repeated(frozenset(a for k in walk_value_keys(key) if (a := _alias_read(k, root=root))))
        return None if rows is None else rows.model_copy(update={"read": key_display(key)})
    return next((root.repeated_rows[k.leaf] for k in walk_value_keys(key)
                 if isinstance(k, FieldKey) and not k.path and k.leaf in root.repeated_rows), None)


def _alias_read(key: ValueKey, *, root: SlayerDataset) -> Optional[str]:
    """The alias of joined relation ``root`` whose rows ``key`` reads, if any."""
    if not isinstance(key, (FieldKey, FieldSqlKey)):
        return None
    if key.path:
        token = key.path[0]
        return token if isinstance(token, str) and token in root.joined_aliases else None
    leaf = key.leaf if isinstance(key, FieldKey) else key.field_name
    return next((a for a, held in root.joined_columns.items() if leaf in (held.identity, *held.fields.values())), None)


def stage_repeated(fields: Mapping[str, ValueKey], *, root: Optional[SlayerDataset]) -> Dict[str, RepeatedRows]:
    """The columns of a raw-row stage over ``root`` (each column's key in ``fields``) that read rows a join may have
    repeated."""
    if root is None:
        return {}
    return {name: rows for name, key in fields.items() if (rows := read_repeated(key, root=root)) is not None}


def union_repeated(branches: Sequence[Tuple[Mapping[str, RepeatedRows], Sequence[str]]], *,
                   columns: Sequence[str]) -> Dict[str, RepeatedRows]:
    """The columns of a ``union all`` whose column at the same position in a branch (``(its columns remembering
    repeated rows, its column names)``) remembers repeated rows."""
    out: Dict[str, RepeatedRows] = {}
    for own, names in branches:
        for column, name in zip(columns, names):
            if name in own:
                out.setdefault(column, own[name])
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
                                  joined=self.rows.joined, join=self.rows.join, fix=self.fix)

    def warning(self) -> RepeatedRowsWarning:
        return RepeatedRowsWarning(aggregation=self.aggregation, location=self.part.native(), alias=self.rows.alias,
                                   joined=self.rows.joined, join=self.rows.join, fix=self.fix, entry=self.part)

    def refusal(self) -> RepeatedRowsError:
        return RepeatedRowsError(summary=self.text(), part=self.part, suggestion=self.fix)


def repeated_reads(query: SlayerQuery, *, population: str, columns: Mapping[str, RepeatedRows]) -> List[RepeatedRead]:
    """Each duplicate-sensitive aggregation of ``query`` reading a column of its population (spelled ``population``)
    that remembers rows a join may have repeated (``columns``)."""
    if not columns:
        return []
    out: List[RepeatedRead] = []
    for part, text in _parts(query):
        try:
            parsed = parse_expr(text)
        except (SlayerError, ValueError):
            continue  # its own bind reports it
        for node in walk_parsed(parsed):
            if not isinstance(node, AggCall) or node.distinct or \
                    normalize_aggregation_name(node.agg) in DUPLICATE_INSENSITIVE:
                continue
            found = next((c for r in _source_refs(node) if (c := _column(r, population=population, columns=columns))),
                         None)
            if found is None:
                continue
            over = canonical_metric_text(_over_the_join(node, population=population, columns=columns))
            fix = (f"Write {over} in a query whose population is the joined relation: there it counts each row of the "
                   f"aliases it reads once.")
            out.append(RepeatedRead(part=part, aggregation=canonical_metric_text(node), rows=columns[found], fix=fix))
    return out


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


def _column(ref: DottedRef, *, population: str, columns: Mapping[str, RepeatedRows]) -> Optional[str]:
    if len(ref.parts) != 2 or match_name(name=ref.parts[0], declared=[population], quoted=ref.quoted_at(0)) is None:
        return None
    return match_name(name=ref.parts[1], declared=list(columns), quoted=ref.quoted_at(1))


def _over_the_join(node: AggCall, *, population: str, columns: Mapping[str, RepeatedRows]) -> AggCall:
    """``node`` with each column of ``population`` read as the joined relation writes it."""
    def respell(ref):
        column = _column(ref, population=population, columns=columns) if isinstance(ref, DottedRef) else None
        return ref if column is None or not columns[column].read else parse_expr(columns[column].read)
    return node.model_copy(update={"source": map_refs(node.source, respell)})


def refuse_or_warn(reads: Sequence[RepeatedRead], *, mode: Optional[str]) -> List[RepeatedRowsWarning]:
    """The warnings of ``reads``; under ``to_many_handling: "error"`` the first one's refusal."""
    if reads and mode == "error":
        raise reads[0].refusal()
    return [r.warning() for r in reads]
