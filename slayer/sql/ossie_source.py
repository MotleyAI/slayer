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
from sqlglot.dialects.dialect import Dialect
from sqlglot.errors import SqlglotError

from slayer.core.errors import DatasetSourceError
from slayer.core.models import SlayerDataset
from slayer.core.source_measures import MeasureRelation, UnsupportedMeasureRelation
from slayer.sql.dialects import SqlDialect

_SELECT_RE = re.compile(r"\bselect\b", re.IGNORECASE)


class ParsedSource(BaseModel):
    """A parsed OSI dataset source."""

    database: str | None = None
    schema_name: str | None = None
    schema_quoted: bool = False
    table: str | None = None
    table_quoted: bool = False
    query: str | None = None
    is_query: bool = False


def _quote_pairs(quotes: Any) -> dict[str, str]:
    """A tokenizer quote table as opener → closer."""
    out: dict[str, str] = {}
    for quote in quotes:
        opener, closer = quote if isinstance(quote, tuple) else (quote, quote)
        out[opener] = closer
    return out


def _span_end(s: str, i: int, *, close: str, backslash: bool) -> int:
    """Where the quoted span whose body starts at ``i`` ends: just past ``close``, or the end of ``s``."""
    while i < len(s):
        if backslash and s[i] == "\\":
            i += 2  # the escaped character stays inside the literal
        elif not s.startswith(close, i):
            i += 1
        elif len(close) == 1 and s[i + 1:i + 2] == close:  # a doubled closing quote escapes it
            i += 2
        else:
            return i + len(close)
    return len(s)


def _outside_quotes(s: str, *, read: str | None, strings: bool = False) -> str:
    """``s`` with its quoted identifier spans (``read``'s identifier quotes) removed, and its string literals too
    when ``strings``."""
    tokenizer = Dialect.get_or_raise(read).tokenizer_class
    identifiers = _quote_pairs(tokenizer.IDENTIFIERS)
    literals = _quote_pairs(tokenizer.QUOTES) if strings else {}
    # Longest opener first, so a triple-quoted literal is not read as three; an identifier quote wins a tie.
    opens = sorted({**literals, **identifiers}.items(), key=lambda pair: -len(pair[0]))
    backslash = "\\" in tokenizer.STRING_ESCAPES
    out: list[str] = []
    i = 0
    while i < len(s):
        opener = next(((o, c) for o, c in opens if s.startswith(o, i)), None)
        if opener is None:
            out.append(s[i])
            i += 1
        else:
            i = _span_end(s, i + len(opener[0]), close=opener[1],
                          backslash=backslash and opener[0] not in identifiers)
    return "".join(out)


#: A function call written alone: ``name(…)``, the name possibly qualified.
_BARE_CALL_RE = re.compile(r"[A-Za-z_][\w$]*(?:\.[A-Za-z_][\w$]*)*\s*\(.*\)", re.DOTALL)
#: ``VALUES (…)``: a query, not a call.
_VALUES_RE = re.compile(r"values\b", re.IGNORECASE)


def _is_bare_call(s: str, *, read: str | None) -> bool:
    unquoted = _outside_quotes(s, read=read, strings=True)
    return (bool(_BARE_CALL_RE.fullmatch(unquoted)) and not _VALUES_RE.match(unquoted)
            and not _SELECT_RE.search(unquoted))


def _looks_like_query(s: str, *, read: str | None) -> bool:
    stripped = s.strip()
    # A quoted identifier segment like "My Select" or `Order Items` is not a query.
    unquoted = _outside_quotes(stripped, read=read)
    return stripped.startswith("(") or any(ch.isspace() for ch in unquoted) or bool(_SELECT_RE.search(unquoted))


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
    if _is_bare_call(source.strip(), read=read):
        raise DatasetSourceError(source=source.strip())
    if _looks_like_query(source, read=read):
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


def _identifier_quotes(read: str | None) -> dict[str, str]:
    pairs = [q if isinstance(q, tuple) else (q, q) for q in Dialect.get_or_raise(read).tokenizer_class.IDENTIFIERS]
    return dict(pairs)


def _parts(name: str, *, read: str | None) -> list[tuple[str, bool]] | None:
    """``name``'s dot-separated parts as written, each with whether it is quoted; ``None`` when a quote is unclosed or
    a part is empty."""
    quotes = _identifier_quotes(read)
    parts: list[tuple[str, bool]] = []
    current: list[str] = []
    close: str | None = None
    i = 0
    while i < len(name):
        ch = name[i]
        if close is not None:
            current.append(ch)
            if ch == close and name[i + 1:i + 2] == close:
                current.append(close)
                i += 1
            elif ch == close:
                close = None
        elif ch in quotes and not current:
            close = quotes[ch]
            current.append(ch)
        elif ch == ".":
            parts.append(("".join(current), False))
            current = []
        else:
            current.append(ch)
        i += 1
    if close is not None:
        return None
    parts.append(("".join(current), False))
    out = [(p, bool(p) and p[0] in quotes and p[-1] == quotes[p[0]] and len(p) > 1) for p, _ in parts]
    return None if any(not p for p, _ in out) else out


def ossie_source(sql_table: str, *, dialect: SqlDialect | None = None) -> str:
    """A stored ``sql_table`` as an Ossie ``source`` naming the same table: each part SLayer's table-name rule reads
    exactly (an unquoted part holding an upper-case letter) quoted, every other part as written."""
    read = dialect.sqlglot_name if dialect else None
    stripped = sql_table.strip()
    parts = _parts(stripped, read=read)
    if parts is None:
        return stripped
    quote = next(iter(_identifier_quotes(read).items()))
    out = [p if quoted or not any(c.isupper() for c in p) else f"{quote[0]}{p.replace(quote[1], quote[1] * 2)}{quote[1]}"
           for p, quoted in parts]
    return ".".join(out)


def _fold(dialect: SqlDialect | None) -> Callable[[str], str]:
    return dialect.unquoted_identifier if dialect is not None else str.lower


def table_name(parts: list[str], *, dialect: SqlDialect | None = None) -> str:
    """The ``sql_table`` naming exactly the table ``parts``: a part quoted only where SLayer would not read it
    unquoted as itself."""
    read, fold = dialect.sqlglot_name if dialect else None, _fold(dialect)
    return ".".join(exp.Identifier(this=p, quoted=not (_PLAIN.fullmatch(p) and fold(p) == p)).sql(dialect=read)
                    for p in parts)


def structured_source(sql_table: str, *, dialect: SqlDialect | None = None) -> dict[str, Any] | None:
    """The structured ``source`` naming the table ``sql_table`` reads as: a quoted part, or an unquoted one holding an
    upper-case letter, as written; any other unquoted part as the database folds it; ``None`` when it does not read
    as a name."""
    read = dialect.sqlglot_name if dialect else None
    parts = _parts(sql_table.strip(), read=read)
    if parts is None:
        return None
    quotes = _identifier_quotes(read)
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
    stripped = source.strip()
    parts = _parts(stripped, read=dialect.sqlglot_name if dialect else None)
    if parts is None:
        return stripped
    fold = dialect.unquoted_identifier if dialect is not None else str.lower
    return ".".join(_exact(p) if quoted else p if not any(c.isupper() for c in p) else fold(p) for p, quoted in parts)


_PLAIN = re.compile(r"[A-Za-z_]\w*", re.ASCII)


def _exact(part: str) -> str:
    """A quoted part as ``sql_table`` spells it: unquoted when SLayer reads that spelling exactly (a plain identifier
    holding an upper-case letter), else as written."""
    inner = part[1:-1]
    return inner if _PLAIN.fullmatch(inner) and any(c.isupper() for c in inner) else part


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
    if dataset.source_queries or not (dataset.sql_table or dataset.sql):
        return UnsupportedMeasureRelation(
            reason="its source is a query over other datasets, whose values are already evaluated")
    return _source_relation(sql_table=dataset.sql_table, sql=dataset.sql, dialect=dialect)


def resolve_datasource(database: str | None, default: str) -> str:
    """Map an OSI dataset's ``database`` to a SLayer datasource name.

    Stubbed extension point: for now the parsed database is dropped
    and every dataset binds to ``default`` (the importer's ``--datasource``). A
    future version can route different OSI databases to different SLayer
    datasources here without reworking the converter.
    """
    return default
