"""Parse an OSI ``Dataset.source`` into its physical components.

``source`` is either a dotted physical identifier (``[catalog.]db.schema.table``,
optionally quoted per segment), a raw SQL query, or a structured ``{kind: table,
identifier: [...]}`` whose parts are exact names. The identifier form is read
with the datasource dialect's identifier rules, table-last / schema-second-last /
database-the-rest; the query form is carried through to SLayer sql-mode.

The parsed ``database`` is currently dropped — every dataset binds to the
importer's ``--datasource``. ``resolve_datasource`` is the stubbed extension
point for future per-database routing.
"""

from __future__ import annotations

import re
import threading
from collections import OrderedDict
from collections.abc import Callable
from typing import Any

import sqlglot
from pydantic import BaseModel
from sqlglot import exp
from sqlglot.errors import SqlglotError

from slayer.core.errors import DatasetSourceError
from slayer.core.models import SlayerDataset
from slayer.core.source_names import (
    PLAIN_PART, bare_part, identifier_quotes, is_bare_call, looks_like_query, name_parts, ossie_spelling, slayer_spelling,
)
from slayer.core.source_measures import MeasureRelation, UnsupportedMeasureRelation
from slayer.sql.dialects import SqlDialect

class ParsedSource(BaseModel):
    """A parsed OSI dataset source."""

    database: str | None = None
    schema_name: str | None = None
    schema_quoted: bool = False
    table: str | None = None
    table_quoted: bool = False
    query: str | None = None
    is_query: bool = False


def table_identifier(source: Any) -> list[str] | None:
    """A structured ``source``'s name parts, outermost first; ``None`` for a string source."""
    if isinstance(source, BaseModel):
        source = source.model_dump()
    if not isinstance(source, dict):
        return None
    parts = source.get("identifier")
    return [str(p) for p in parts] if isinstance(parts, list) else []


def _structured(parts: list[str]) -> ParsedSource:
    """A structured source's parts as a parsed source, each part exact."""
    return ParsedSource(database=".".join(parts[:-2]) or None if len(parts) >= 3 else None,
                        schema_name=parts[-2] if len(parts) >= 2 else None, schema_quoted=True,
                        table=parts[-1] if parts else None, table_quoted=True)


def parse_source(source: Any, *, dialect: SqlDialect | None = None) -> ParsedSource:
    """Parse an OSI ``Dataset.source``: a string, an identifier read with ``dialect`` (default: Postgres), or a
    structured table source; a bare function call raises ``DatasetSourceError``."""
    parts_of = table_identifier(source)
    if parts_of is not None:
        return _structured(parts_of)
    read = dialect.sqlglot_name if dialect else None
    if is_bare_call(source.strip(), read=read):
        raise DatasetSourceError(source=source.strip())
    if looks_like_query(source, read=read):
        return ParsedSource(is_query=True, query=source.strip())
    try:
        parts = exp.to_table(source.strip(), dialect=read).parts
    except SqlglotError:
        parts = []
    if not parts:
        return ParsedSource(is_query=True, query=source.strip())

    table = parts[-1]
    schema = parts[-2] if len(parts) >= 2 else None
    database = ".".join(p.name for p in parts[:-2]) if len(parts) >= 3 else None
    return ParsedSource(database=database, schema_name=schema.name if schema else None,
                        schema_quoted=bool(schema and schema.args.get("quoted")), table=table.name,
                        table_quoted=bool(table.args.get("quoted")))


def ossie_source(sql_table: str, *, dialect: SqlDialect | None = None) -> str:
    """A SLayer table name as an Ossie ``source`` naming the same table (``source_names.ossie_spelling``)."""
    return ossie_spelling(sql_table, read=dialect.sqlglot_name if dialect else None)


def _fold(dialect: SqlDialect | None) -> Callable[[str], str]:
    return dialect.unquoted_identifier if dialect is not None else str.lower


def _plain(dialect: SqlDialect | None) -> re.Pattern[str]:
    return dialect.plain_identifier if dialect is not None else PLAIN_PART


def table_name(parts: list[str], *, dialect: SqlDialect | None = None) -> str:
    """The ``sql_table`` naming exactly the table ``parts``: a part quoted only where SLayer would not read it
    unquoted as itself."""
    read, fold, plain = dialect.sqlglot_name if dialect else None, _fold(dialect), _plain(dialect)
    return ".".join(exp.Identifier(this=p, quoted=not (bare_part(p, plain=plain) and fold(p) == p)).sql(dialect=read)
                    for p in parts)


def structured_source(sql_table: str, *, dialect: SqlDialect | None = None) -> dict[str, Any] | None:
    """The structured ``source`` naming the table ``sql_table`` reads as: a quoted part, or an unquoted one holding an
    upper-case letter, as written; any other unquoted part as the database folds it; ``None`` when it does not read
    as a name."""
    read = dialect.sqlglot_name if dialect else None
    parts = name_parts(sql_table.strip(), read=read)
    if parts is None:
        return None
    quotes = identifier_quotes(read)
    fold = _fold(dialect)
    names = [p[1:-1].replace(quotes[p[0]] * 2, quotes[p[0]]) if quoted else p if any(c.isupper() for c in p)
             else fold(p) for p, quoted in parts]
    return {"kind": "table", "identifier": names}


def source_table(source: Any, *, dialect: SqlDialect | None = None) -> str:
    """A table-form Ossie ``source`` as the ``sql_table`` SLayer's table-name rule reads as the same table: a string
    read by Ossie's identifier rule (an unquoted part folded as the database folds it, every other part as written),
    a structured one by its parts."""
    parts_of = table_identifier(source)
    if parts_of is not None:
        return table_name(parts_of, dialect=dialect)
    return slayer_spelling(source, read=dialect.sqlglot_name if dialect else None, fold=_fold(dialect),
                           plain=_plain(dialect))


#: The most recent sources' verdicts, by (table, query, dialect class): a verdict depends on nothing else.
_RELATIONS_CACHE_SIZE = 256
_RELATIONS: OrderedDict[tuple[str | None, str | None, type], MeasureRelation | UnsupportedMeasureRelation] = (
    OrderedDict())
_RELATIONS_LOCK = threading.Lock()


def _source_relation(
    *, sql_table: str | None, sql: str | None, dialect: SqlDialect,
) -> MeasureRelation | UnsupportedMeasureRelation:
    key = (sql_table, sql, type(dialect))
    with _RELATIONS_LOCK:
        found = _RELATIONS.get(key)
        if found is not None:
            _RELATIONS.move_to_end(key)
            return found
    try:
        tree = exp.to_table(sql_table, dialect=dialect.sqlglot_name) if sql_table else sqlglot.parse_one(
            sql or "", dialect=dialect.sqlglot_name)
    except SqlglotError:
        verdict = UnsupportedMeasureRelation(reason="its source does not parse as a table name or a query")
    else:
        verdict = dialect.measure_relation(tree)
    with _RELATIONS_LOCK:
        found = _RELATIONS.setdefault(key, verdict)
        _RELATIONS.move_to_end(key)
        while len(_RELATIONS) > _RELATIONS_CACHE_SIZE:
            _RELATIONS.popitem(last=False)
    return found


def measure_relation_of(dataset: SlayerDataset, *, dialect: SqlDialect) -> MeasureRelation | UnsupportedMeasureRelation:
    """The measure relation ``dataset``'s source is on ``dialect``'s engine, else why it is not one."""
    if dataset.source_queries or not dataset.source:
        return UnsupportedMeasureRelation(
            reason="its source is a query over other datasets, whose values are already evaluated")
    return _source_relation(sql_table=dataset.source_table(dialect), sql=dataset.source_query(dialect), dialect=dialect)


def resolve_datasource(database: str | None, default: str) -> str:
    """Map an OSI dataset's ``database`` to a SLayer datasource name.

    Stubbed extension point: for now the parsed database is dropped
    and every dataset binds to ``default`` (the importer's ``--datasource``). A
    future version can route different OSI databases to different SLayer
    datasources here without reworking the converter.
    """
    return default
