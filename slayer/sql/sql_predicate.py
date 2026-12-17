"""SQL-mode predicate validator for dataset-side filters.

``DatasetField.filter`` and each entry of ``SlayerDataset.filters`` are SQL-mode
expressions: arbitrary SQL function calls and operators are accepted
(``json_extract``, ``coalesce``, ``CASE WHEN``, dialect-specific operators
like Postgres ``@>`` / ``ILIKE ANY``, MySQL ``<=>``); SLayer DSL
constructs (aggregation references, transform calls, raw ``OVER (...)``)
are rejected with a clear actionable error.

This validator does **not** invoke sqlglot. It only
checks that no DSL construct is present. Full sqlglot parsing — with
the appropriate ``read=<dialect>`` — happens at SQL generation time
where the dataset's datasource (and therefore its dialect) is known.
This avoids the false-rejection failure mode where a Postgres-specific
operator like ``payload @> '{"k":1}'`` fails sqlglot's generic grammar
at construction time even though it's perfectly valid against the
dataset's actual backend.
"""
from __future__ import annotations

import re

import sqlglot
from pydantic import BaseModel, Field
from sqlglot import exp
from sqlglot.errors import SqlglotError
from sqlglot.tokenizer_core import TokenType
from sqlglot.tokens import Tokenizer

from slayer.core.names import qualified_reference

import slayer.core.enums


class ParsedFilter(BaseModel):
    """A validated SQL-mode predicate ready for SQL generation."""
    sql: str = Field(description="SQL WHERE condition, e.g. \"status = 'completed'\"")
    fields: list[str] = Field(description="Field names referenced in the filter")


_STRING_LITERAL_RE = re.compile(r"'(?:[^'\\]|\\.)*'")
# A Mode-B colon aggregation (``revenue:sum``, ``*:count``); never a ``::`` cast or a ``:name`` bind.
_COLON_AGG_RE = re.compile(r"(?<![\w.*:])(\*|[a-zA-Z_]\w*(?:\.[a-zA-Z_]\w*)*(?:\.\*)?):(?!:)[a-zA-Z_]\w*")

_DSL_TRANSFORM_CALL_RE = re.compile(
    r"\b(" + "|".join(sorted(slayer.core.enums.ALL_TRANSFORMS, key=len, reverse=True)) + r")\s*\(",
    re.IGNORECASE,
)


def _strip_string_literals(expression: str) -> str:
    """Return ``expression`` with every string literal replaced by ``''`` so
    further regex scans don't false-match identifiers inside literals."""
    return _STRING_LITERAL_RE.sub("''", expression)


def _reject_dsl_constructs(expression: str) -> None:
    """Raise if the SQL-mode predicate contains a SLayer DSL construct."""
    stripped = _strip_string_literals(expression)
    agg_match = _COLON_AGG_RE.search(stripped)
    if agg_match is not None:
        raise ValueError(
            f"SQL-mode filter cannot contain a SLayer aggregation reference "
            f"({agg_match.group(0)!r}). Aggregations are a DSL construct — "
            f"put them in a query filter (`SlayerQuery.filters`) or in a "
            f"`DatasetMetric.expression`. The filter was: {expression!r}"
        )
    tx_match = next((m for m in _DSL_TRANSFORM_CALL_RE.finditer(stripped) if not _windowed_call(stripped, m.end())),
                    None)
    if tx_match is not None:
        raise ValueError(
            f"SQL-mode filter cannot contain SLayer transform calls "
            f"({tx_match.group(1)!r}). Transforms are a DSL construct — "
            f"put them in a query filter (`SlayerQuery.filters`) or in a "
            f"`DatasetMetric.expression`. The filter was: {expression!r}"
        )


_OVER_RE = re.compile(r"\s*over\s*\(", re.IGNORECASE)


def _windowed_call(text: str, opened: int) -> bool:
    """Whether the call whose ``(`` ends at ``opened`` is followed by ``OVER (``: a SQL window, not a transform."""
    depth = 1
    for i in range(opened, len(text)):
        depth += (text[i] == "(") - (text[i] == ")")
        if depth == 0:
            return _OVER_RE.match(text, i + 1) is not None
    return False


def _bare_field_refs(expression: str) -> list[str]:
    """Best-effort extraction of the column references of a SQL-mode predicate, each spelled as a Mode-B reference;
    none when generic SQL does not parse it. Serves validation only (the ``schema_drift`` check)."""
    try:
        parsed = sqlglot.parse_one(expression)
    except (SqlglotError, ValueError):
        return _token_refs(expression)
    return [qualified_reference(*(p.name for p in col.parts)) for col in parsed.find_all(exp.Column)]


def _token_refs(expression: str) -> list[str]:
    """The dotted names of ``expression``'s tokens, a call's head skipped: the references of SQL that generic SQL does
    not parse (a dialect operator such as ``@>``)."""
    try:
        tokens = Tokenizer().tokenize(expression)
    except SqlglotError:
        return []
    names = (TokenType.VAR, TokenType.IDENTIFIER)
    refs: list[str] = []
    i = 0
    while i < len(tokens):
        if tokens[i].token_type not in names:
            i += 1
            continue
        parts = [tokens[i].text]
        while i + 2 < len(tokens) and tokens[i + 1].token_type is TokenType.DOT and tokens[i + 2].token_type in names:
            parts.append(tokens[i + 2].text)
            i += 2
        i += 1
        if i >= len(tokens) or tokens[i].token_type is not TokenType.L_PAREN:
            refs.append(qualified_reference(*parts))
    return refs


def parse_sql_predicate(expression: str) -> ParsedFilter:
    """Validate a SQL-mode predicate string and return a :class:`ParsedFilter`.

    Pre-rejects DSL constructs (aggregation references, transform calls). Does NOT invoke sqlglot —
    full dialect-aware SQL parsing happens at generation time.

    The ``ParsedFilter.sql`` field is the original ``expression`` unchanged;
    ``fields`` is a best-effort extraction of its column references, used only for validation (see
    :func:`_bare_field_refs`).
    """
    _reject_dsl_constructs(expression)
    return ParsedFilter(sql=expression, fields=_bare_field_refs(expression))
