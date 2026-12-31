"""How a dataset's ``source`` text reads: a table name or a query, and a table name in SLayer's table-name rule and in
Ossie's identifier rule (``read``: a sqlglot dialect name, ``None`` its default; ``fold``: how it folds an unquoted
name)."""

from __future__ import annotations

import functools
import re
from collections.abc import Callable
from typing import Any

from sqlglot import exp
from sqlglot.dialects.dialect import Dialect
from sqlglot.errors import SqlglotError

_SELECT_RE = re.compile(r"\bselect\b", re.IGNORECASE)
#: A function call written alone: ``name(…)``, the name possibly qualified.
_BARE_CALL_RE = re.compile(r"[A-Za-z_][\w$]*(?:\.[A-Za-z_][\w$]*)*\s*\(.*\)", re.DOTALL)
#: ``VALUES (…)``: a query, not a call.
_VALUES_RE = re.compile(r"values\b", re.IGNORECASE)
#: A plain identifier part: written bare, read exactly once folded.
PLAIN_PART = re.compile(r"[A-Za-z_]\w*", re.ASCII)


def _quote_pairs(quotes: Any) -> dict[str, str]:
    """A tokenizer quote table as opener → closer."""
    out: dict[str, str] = {}
    for quote in quotes:
        opener, closer = quote if isinstance(quote, tuple) else (quote, quote)
        out[opener] = closer
    return out


def identifier_quotes(read: str | None) -> dict[str, str]:
    """``read``'s identifier quotes, opener → closer, its preferred one first."""
    return _quote_pairs(Dialect.get_or_raise(read).tokenizer_class.IDENTIFIERS)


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


def outside_quotes(s: str, *, read: str | None, strings: bool = False) -> str:
    """``s`` with its quoted identifier spans (``read``'s identifier quotes) removed, and its string literals too
    when ``strings``."""
    return _outside_quotes(s=s, read=read, strings=strings)


@functools.lru_cache(maxsize=16)
def _outside_quotes(*, s: str, read: str | None, strings: bool) -> str:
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


def is_bare_call(s: str, *, read: str | None) -> bool:
    """Whether ``s`` is a function call written alone (neither a table name nor a query)."""
    unquoted = outside_quotes(s, read=read, strings=True)
    return (bool(_BARE_CALL_RE.fullmatch(unquoted)) and not _VALUES_RE.match(unquoted)
            and not _SELECT_RE.search(unquoted))


def looks_like_query(s: str, *, read: str | None) -> bool:
    """Whether ``s`` reads as a query, not a table name."""
    stripped = s.strip()
    # A quoted identifier segment like "My Select" or `Order Items` is not a query.
    unquoted = outside_quotes(stripped, read=read)
    return stripped.startswith("(") or any(ch.isspace() for ch in unquoted) or bool(_SELECT_RE.search(unquoted))


def name_parts(name: str, *, read: str | None) -> list[tuple[str, bool]] | None:
    """``name``'s dot-separated parts as written, each with whether it is quoted; ``None`` when a quote is unclosed or
    a part is empty."""
    quotes = identifier_quotes(read)
    parts: list[str] = []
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
            parts.append("".join(current))
            current = []
        else:
            current.append(ch)
        i += 1
    if close is not None:
        return None
    parts.append("".join(current))
    out = [(p, bool(p) and p[0] in quotes and p[-1] == quotes[p[0]] and len(p) > 1) for p in parts]
    return None if any(not p for p, _ in out) else out


def ossie_spelling(table: str, *, read: str | None) -> str:
    """SLayer table name ``table`` as Ossie's identifier rule reads the same table: each part SLayer's table-name rule
    reads exactly (an unquoted part holding an upper-case letter) quoted, every other part as written."""
    stripped = table.strip()
    parts = name_parts(stripped, read=read)
    if parts is None:
        return stripped
    opener, closer = next(iter(identifier_quotes(read).items()))
    return ".".join(p if quoted or not any(c.isupper() for c in p) else f"{opener}{p.replace(closer, closer * 2)}{closer}"
                    for p, quoted in parts)


def bare_part(part: str, *, plain: Callable[[str], bool] | None = None) -> bool:
    """Whether ``part`` can be written bare: a plain identifier part that the database (``plain``) reads unquoted."""
    return PLAIN_PART.fullmatch(part) is not None and (plain is None or plain(part))


def _exact(part: str, *, plain: Callable[[str], bool] | None) -> str:
    """A quoted part as a SLayer table name spells it: unquoted when SLayer reads that spelling exactly (a bare
    part holding an upper-case letter), else as written."""
    inner = part[1:-1]
    return inner if bare_part(inner, plain=plain) and any(c.isupper() for c in inner) else part


def slayer_spelling(source: str, *, read: str | None, fold: Callable[[str], str] = str.lower,
                    plain: Callable[[str], bool] | None = None) -> str:
    """Ossie table-name ``source`` as SLayer's table-name rule reads the same table: an unquoted part folded as the
    database folds it, every other part as written (``plain``: the names the database reads unquoted)."""
    stripped = source.strip()
    parts = name_parts(stripped, read=read)
    if parts is None:
        return stripped
    return ".".join(_exact(p, plain=plain) if quoted else p if not any(c.isupper() for c in p) else fold(p)
                    for p, quoted in parts)


def table_query(table: str) -> str:
    """The query reading every row of table name ``table``."""
    try:
        relation = exp.to_table(table.strip())
    except SqlglotError:
        relation = exp.to_table(exp.to_identifier(table.strip(), quoted=True).sql())
    return exp.select(exp.Star()).from_(relation).sql()
