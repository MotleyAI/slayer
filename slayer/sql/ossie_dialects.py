"""Pick one SQL candidate per Ossie expression, read it, and render it for the target datasource."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Sequence, Set as AbstractSet
from typing import Any, Protocol, TypeVar

import sqlglot
from pydantic import BaseModel
from sqlglot import exp
from sqlglot.errors import SqlglotError

from slayer.core.enums import BUILTIN_AGGREGATIONS, GRANULARITY_NAMES, normalize_aggregation_name
from slayer.core.errors import UnknownFunctionError
from slayer.core.ossie_expression import OSIExpression
from slayer.core.syntax import AggCall, parse_expr, walk_parsed
from slayer.sql.dialects import SQLGLOT_NAMES, ossie_token

__all__ = ["ANSI_SQL", "OSSIE_SQL", "PORTABLE_READER", "Candidate", "Translation", "expression_digest",
           "field_translation", "is_native", "metric_translation", "ossie_token", "read", "reader_for", "render",
           "source_digest"]

OSSIE_SQL = "OSSIE_SQL_2026"
ANSI_SQL = "ANSI_SQL"
# Ossie's portable function set (IFF, ZEROIFNULL, DATEADD, STARTSWITH, ||) reads as Snowflake.
PORTABLE_READER = "snowflake"
# Each SLayer dialect's Ossie token: its sqlglot name, upper-cased.
_READERS: dict[str, str] = {name.upper(): name for name in SQLGLOT_NAMES}


class _Dialected(Protocol):
    @property
    def dialect(self) -> str: ...

    @property
    def expression(self) -> str: ...


_Entry = TypeVar("_Entry", bound=_Dialected)


class Candidate(BaseModel):
    """One expression text and the dialect token it is declared in."""

    dialect: str
    text: str


def _token(dialect: str) -> str:
    return dialect.strip().upper()


def reader_for(dialect: str) -> str | None:
    """The sqlglot read dialect for an Ossie dialect token, or ``None`` when it is not readable SQL."""
    token = _token(dialect)
    if token in (OSSIE_SQL, ANSI_SQL):
        return PORTABLE_READER
    return _READERS.get(token)


def _native(dialect: str, target: str) -> bool:
    return _token(dialect) not in (OSSIE_SQL, ANSI_SQL) and reader_for(dialect) == target


class Translation(BaseModel):
    """The candidate a load translates an expression from and its text, or why each candidate was skipped."""

    candidate: Candidate | None = None
    text: str | None = None
    dialects: list[str] = []
    target: str | None = None
    skipped: list[str] = []

    @property
    def reason(self) -> str:
        """Why no candidate is left (meaningful only when ``candidate`` is ``None``)."""
        on = f" on {self.target}" if self.target else ""
        found = ", ".join(self.dialects) or "none"
        return f"has no readable SQL expression{on} (dialects: {found}): {'; '.join(self.skipped) or 'none given'}"


def _translation_order(entries: Sequence[_Entry], *, target: str | None) -> list[_Entry]:
    """``ANSI_SQL``, the entries for ``target`` (an Ossie token, if given), then the rest as written."""
    first = [e for e in entries if _token(e.dialect) == ANSI_SQL]
    own = [e for e in entries if target is not None and _token(e.dialect) == _token(target) and e not in first]
    return [*first, *own, *(e for e in entries if e not in first and e not in own)]


def _unrecognised_calls(tree: exp.Expr) -> list[str]:
    return list(dict.fromkeys(f.name for f in tree.find_all(exp.Anonymous, exp.AnonymousAggFunc)))


def _translate(entries: Sequence[_Dialected], *, target: str | None,
               check: Callable[[Candidate, exp.Expr], tuple[str | None, str | None]]) -> Translation:
    """The first candidate ``check`` gives a text for; ``check`` returns ``(text, skip reason)``."""
    out = Translation(dialects=list(dict.fromkeys(_token(e.dialect) for e in entries)),
                      target=_token(target) if target else None)
    unread = [e.dialect for e in entries if reader_for(e.dialect) is None]
    if unread:
        out.skipped.append(f"{', '.join(dict.fromkeys(unread))}: not SQL SLayer reads")
    for entry in _translation_order([e for e in entries if reader_for(e.dialect) is not None], target=target):
        candidate = Candidate(dialect=_token(entry.dialect), text=entry.expression)
        try:
            tree = read(candidate)
        except SqlglotError:
            out.skipped.append(f"the {candidate.dialect} entry does not parse as {candidate.dialect} SQL")
            continue
        text, skip = check(candidate, tree)
        if text is not None:
            return out.model_copy(update={"candidate": candidate, "text": text})
        out.skipped.append(f"the {candidate.dialect} entry {skip}")
    return out


def field_translation(entries: Sequence[_Dialected], *, target: str) -> Translation:
    """A field entry translated to ``target`` (an Ossie token): ``ANSI_SQL``, then the rest as written; one read in
    another dialect than ``target``'s that calls a function its reader does not recognise is skipped."""
    target_reader = reader_for(target)

    def check(candidate: Candidate, tree: exp.Expr) -> tuple[str | None, str | None]:
        if target_reader is None:
            return candidate.text, None
        unknown = _unrecognised_calls(tree) if reader_for(candidate.dialect) != target_reader else []
        if unknown:
            return None, f"calls {', '.join(unknown)}, which the {candidate.dialect} reader does not recognise"
        return render(candidate, tree, target=target_reader), None

    return _translate([e for e in entries if _token(e.dialect) != _token(target)], target=target, check=check)


def _unknown_aggregations(parsed: Any, *, declared: AbstractSet[str]) -> list[str]:
    return list(dict.fromkeys(
        n.agg for n in walk_parsed(parsed) if isinstance(n, AggCall) and n.library_error is None
        and normalize_aggregation_name(n.agg) not in BUILTIN_AGGREGATIONS and n.agg.lower() not in GRANULARITY_NAMES
        and n.agg.casefold() not in declared))


def metric_translation(entries: Sequence[_Dialected], *, target: str | None = None,
                       aggregations: Iterable[str] = ()) -> Translation:
    """The portable text a load gives a metric with no ``sql``: ``ANSI_SQL`` or the ``target`` entry as written, else
    another entry rendered as Ossie SQL; a text SLayer cannot read, or calling a function it does not know (neither
    built in nor among ``aggregations``, the datasets' declared ones), is skipped."""
    declared = {a.casefold() for a in aggregations}

    def check(candidate: Candidate, tree: exp.Expr) -> tuple[str | None, str | None]:
        verbatim = candidate.dialect == ANSI_SQL or (target is not None and candidate.dialect == _token(target))
        text = candidate.text if verbatim else render(candidate, tree, target=PORTABLE_READER)
        try:
            parsed = parse_expr(text)
        except UnknownFunctionError as exc:
            return None, f"calls {exc.name}, which SLayer does not know"
        except ValueError as exc:
            return None, f"is not an expression SLayer reads: {exc}"
        unknown = _unknown_aggregations(parsed, declared=declared)
        if unknown:
            return None, f"calls {', '.join(unknown)}, which SLayer does not know"
        return text, None

    return _translate(entries, target=target, check=check)


def read(candidate: Candidate) -> exp.Expr:
    """Parse ``candidate`` with its dialect's reader; raises ``SqlglotError``."""
    return sqlglot.parse_one(candidate.text, read=reader_for(candidate.dialect))


def is_native(candidate: Candidate, *, target: str) -> bool:
    """Whether ``candidate`` is written in the target's own dialect (kept verbatim)."""
    return _native(candidate.dialect, target)


def render(candidate: Candidate, tree: exp.Expr, *, target: str) -> str:
    """Target-native text verbatim, anything else rendered in the target dialect."""
    return candidate.text if is_native(candidate, target=target) else tree.sql(dialect=target)


def _normalized(text: str, reader: str | None) -> str:
    if reader is None:
        return text.strip()
    try:
        tree = sqlglot.parse_one(text, read=reader)
    except SqlglotError:
        return text.strip()
    try:
        return tree.sql(dialect=reader)
    except Exception:  # noqa: BLE001 — the reader's generator fails on some trees it parses; print them dialect-neutrally
        return tree.sql()


def expression_digest(expression: OSIExpression) -> list[Any]:
    """An Ossie expression with each text normalized through its own reader."""
    return [
        _normalized(expression.sql, PORTABLE_READER) if expression.sql else None,
        [[d.dialect.strip().upper(), _normalized(d.expression, reader_for(d.dialect))] for d in expression.nonportable_dialects],
    ]


def source_digest(source: Any, *, reader: str) -> Any:
    """A dataset ``source`` normalized: a string through ``reader``, a structured one as its kind and parts."""
    if isinstance(source, BaseModel):
        source = source.model_dump()
    if isinstance(source, dict):
        return [source.get("kind"), list(source.get("identifier") or [])]
    return _normalized(str(source), reader)
