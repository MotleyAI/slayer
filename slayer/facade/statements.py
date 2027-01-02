"""What both wire protocols do around a statement: splitting a string of several, the error code of a failure,
and the connection's conformance."""

from __future__ import annotations

from collections.abc import Iterator, Mapping

from sqlglot.dialects.postgres import Postgres
from sqlglot.tokenizer_core import TokenType

from slayer.core.enums import Conformance
from slayer.core.errors import (
    SetOperationError, SlayerError, SlayerSqlColumnError, SlayerSqlOptionError, SlayerSqlRelationError, SlayerSqlSyntaxError,
    SlayerSqlValueError, SubqueryCardinalityError, UnknownConformanceError, UnsupportedSlayerSqlError,
)
from slayer.core.ossie_conformance import ConformanceChoice, parse_sql_conformance
from slayer.facade.errors import TranslationError
from slayer.lang import DEPRECATED_SETTING, SESSION_SETTINGS, session_option

#: The session setting, and the Flight SQL call header, that select a connection's conformance.
CONFORMANCE_SETTING = "slayer.conformance"
CONFORMANCE_HEADER = "x-slayer-conformance"

SQLSTATE_SYNTAX_ERROR = "42601"
SQLSTATE_UNDEFINED_TABLE = "42P01"
SQLSTATE_AMBIGUOUS_TABLE = "42P09"
SQLSTATE_UNDEFINED_COLUMN = "42703"
SQLSTATE_AMBIGUOUS_COLUMN = "42702"
SQLSTATE_DATATYPE_MISMATCH = "42804"
SQLSTATE_CARDINALITY_VIOLATION = "21000"
SQLSTATE_INVALID_PARAMETER_VALUE = "22023"
SQLSTATE_FEATURE_NOT_SUPPORTED = "0A000"
SQLSTATE_REFUSED = "42000"
SQLSTATE_DEPRECATED_FEATURE = "01P01"

#: A refusal's SQLSTATE by its class, the most specific first; any other refusal is ``SQLSTATE_REFUSED``.
_SQLSTATE_BY_CLASS: tuple[tuple[type[BaseException], str], ...] = (
    (SlayerSqlSyntaxError, SQLSTATE_SYNTAX_ERROR),
    (SetOperationError, SQLSTATE_DATATYPE_MISMATCH),
    (SubqueryCardinalityError, SQLSTATE_CARDINALITY_VIOLATION),
    (SlayerSqlOptionError, SQLSTATE_INVALID_PARAMETER_VALUE),
    (SlayerSqlValueError, SQLSTATE_INVALID_PARAMETER_VALUE),
    (UnknownConformanceError, SQLSTATE_INVALID_PARAMETER_VALUE),
    (UnsupportedSlayerSqlError, SQLSTATE_FEATURE_NOT_SUPPORTED),
)


def refusal_sqlstate(error: BaseException) -> str | None:
    """The SQLSTATE of a statement SLayer refused, by the error's type; ``None`` for a database's own error."""
    if isinstance(error, TranslationError):
        return error.sqlstate
    if isinstance(error, SlayerSqlRelationError):
        return SQLSTATE_AMBIGUOUS_TABLE if error.ambiguous else SQLSTATE_UNDEFINED_TABLE
    if isinstance(error, SlayerSqlColumnError):
        return SQLSTATE_AMBIGUOUS_COLUMN if error.ambiguous else SQLSTATE_UNDEFINED_COLUMN
    for kind, code in _SQLSTATE_BY_CLASS:
        if isinstance(error, kind):
            return code
    return SQLSTATE_REFUSED if isinstance(error, SlayerError) else None


def conformance_choice(value: str) -> ConformanceChoice:
    """``value`` as a conformance a connection takes, in any letter case, ``ossie-l2`` read as ``ossie``; raises
    ``UnknownConformanceError`` naming ``slayer`` and ``ossie``."""
    return parse_sql_conformance(value)


def deprecation_text(choice: ConformanceChoice) -> str | None:
    """What a connection reports of a deprecated conformance spelling; ``None`` when there is none."""
    if choice.deprecated is None:
        return None
    return (f"conformance {choice.deprecated!r} is deprecated and will be removed in SLayer 3.0; use conformance "
            f"{Conformance.OSSIE.value!r} instead")


DEFAULT_CONFORMANCE = Conformance.SLAYER.value
#: The prefix of a Postgres-wire session setting that defaults a query setting.
SESSION_PREFIX = "slayer."


def is_session_default(name: str) -> bool:
    """Whether session setting ``name`` defaults a query setting: ``slayer.<setting>`` but the conformance."""
    lowered = name.lower()
    return lowered.startswith(SESSION_PREFIX) and lowered != CONFORMANCE_SETTING


def check_session_default(name: str, value: str) -> None:
    """Refuse session setting ``name`` = ``value`` when it defaults a query setting with a name or value refused
    (``SlayerSqlOptionError``); an unset (empty) value is taken."""
    if not is_session_default(name):
        return
    key = name.lower().removeprefix(SESSION_PREFIX)
    if value != "" or key not in SESSION_SETTINGS:
        session_option(key, value)


def session_defaults(settings: Mapping[str, str]) -> dict[str, str]:
    """Each query setting ``settings`` set a default for, with its text."""
    out = {name.lower().removeprefix(SESSION_PREFIX): value for name, value in settings.items()
           if is_session_default(name) and value != ""}
    # The deprecated setting reads nothing: a statement carries it only while it is on, to be warned of it.
    if DEPRECATED_SETTING in out and session_option(DEPRECATED_SETTING, out[DEPRECATED_SETTING]).value is not True:
        del out[DEPRECATED_SETTING]
    return out


def _option_words(options: str) -> list[str]:
    """``options`` split at whitespace as Postgres splits it: a backslash keeps the next character in its word."""
    words: list[str] = []
    word: list[str] | None = None
    characters = iter(options)
    for c in characters:
        if c.isspace():
            if word is not None:
                words.append("".join(word))
            word = None
            continue
        word = [] if word is None else word
        word.append(next(characters, "") if c == "\\" else c)
    return words if word is None else [*words, "".join(word)]


def startup_settings(options: str | None) -> dict[str, str]:
    """The settings of a Postgres ``options`` startup parameter: each ``-c name=value`` and ``--name=value``."""
    words = _option_words(options or "")
    found: dict[str, str] = {}
    for i, word in enumerate(words):
        if word == "-c" and i + 1 < len(words):
            name, assigned, value = words[i + 1].partition("=")
        elif word.startswith("--"):
            name, assigned, value = word[2:].partition("=")
            name = name.replace("-", "_")
        else:
            continue
        if name and assigned:
            found[name.lower()] = value
    return found


# ---- lexical spans ----------------------------------------------------------------
def _quoted_end(sql: str, i: int, *, backslash: bool = False) -> int:
    """Past the quoted span opening at ``i``: its quote doubled is an escape, as is a backslash in an ``E'…'``."""
    quote, n = sql[i], len(sql)
    i += 1
    while i < n:
        if backslash and sql[i] == "\\":
            i += 2
        elif sql[i] != quote:
            i += 1
        elif i + 1 < n and sql[i + 1] == quote:
            i += 2
        else:
            return i + 1
    return n


def _block_comment(sql: str, i: int) -> tuple[int, bool]:
    """Past the ``/* … */`` comment opening at ``i``, and whether it closes; Postgres comments nest."""
    depth, i, n = 1, i + 2, len(sql)
    while i < n and depth:
        pair = sql[i:i + 2]
        depth += (pair == "/*") - (pair == "*/")
        i += 2 if pair in ("/*", "*/") else 1
    return i, not depth


def _line_comment_end(sql: str, i: int) -> int:
    """Past the ``--`` comment opening at ``i``: it ends at a line feed or a carriage return, as in Postgres."""
    while i < len(sql) and sql[i] not in "\r\n":
        i += 1
    return min(i + 1, len(sql))


def _dollar_quoted_end(sql: str, i: int) -> int | None:
    """Past the ``$tag$ … $tag$`` body opening at ``i``; ``None`` when none opens there (``$1``, ``name$1``)."""
    if i > 0 and (sql[i - 1].isalnum() or sql[i - 1] == "_"):
        return None
    j, n = i + 1, len(sql)
    while j < n and (sql[j].isalnum() or sql[j] == "_"):
        j += 1
    if j >= n or sql[j] != "$" or sql[i + 1:i + 2].isdigit():
        return None
    tag = sql[i:j + 1]
    end = sql.find(tag, j + 1)
    return n if end < 0 else end + len(tag)


def _span_end(sql: str, i: int) -> int | None:
    """Past the string, quoted identifier, dollar-quoted body, comment or word opening at ``i``; ``None`` for a
    character of plain code."""
    c, pair = sql[i], sql[i:i + 2]
    if pair == "--":
        return _line_comment_end(sql, i)
    if pair == "/*":
        return _block_comment(sql, i)[0]
    if c in "Ee" and pair.endswith("'"):
        return _quoted_end(sql, i + 1, backslash=True)
    if c in "'\"":
        return _quoted_end(sql, i)
    if c == "$":
        return _dollar_quoted_end(sql, i)
    if c.isalpha() or c == "_":  # a word, so ``name$1`` holds no placeholder
        j = i + 1
        while j < len(sql) and (sql[j].isalnum() or sql[j] in "_$"):
            j += 1
        return j
    return None


def _code(sql: str) -> Iterator[int]:
    """The offset of each character of ``sql`` outside strings, quoted names, dollar-quoted bodies, comments and
    words."""
    i = 0
    while i < len(sql):
        end = _span_end(sql, i)
        if end is None:
            yield i
            i += 1
        else:
            i = end


def _blank(sql: str) -> bool:
    """Whether ``sql`` holds no statement: only whitespace and closed comments."""
    i = 0
    while i < len(sql):
        if sql[i].isspace():
            i += 1
        elif sql[i:i + 2] == "--":
            i = _line_comment_end(sql, i)
        elif sql[i:i + 2] == "/*":
            i, closed = _block_comment(sql, i)
            if not closed:  # a syntax error, reported as one
                return False
        else:
            return False
    return True


def split_statements(sql: str) -> list[str]:
    """The statements of ``sql``, split at each ``;`` of its code; each keeps its exact text."""
    cuts = [i for i in _code(sql) if sql[i] == ";"]
    spans = [sql[a + 1:b] for a, b in zip([-1, *cuts], [*cuts, len(sql)])]
    return [span for span in spans if not _blank(span)]


def spaced_placeholders(sql: str) -> str:
    """``sql`` with a space around each ``$N`` of its code: sqlglot's tokeniser, which only routes, misreads one
    set against punctuation (``($1,$2)``). A data statement is handed on as the client wrote it."""
    out, at = [], 0
    for i in _code(sql):
        if sql[i] != "$" or i < at:
            continue
        j = i + 1
        while j < len(sql) and sql[j].isdigit():
            j += 1
        if j > i + 1:
            out += [sql[at:i], " ", sql[i:j], " "]
            at = j
    return "".join(out) + sql[at:]


#: The object-identifier type names (``oid``, ``regtype``, …), as sqlglot's Postgres tokeniser knows them.
_OBJECT_IDENTIFIER_TYPES = frozenset(
    word.lower() for word, kind in Postgres.Tokenizer.KEYWORDS.items() if kind is TokenType.OBJECT_IDENTIFIER)


def object_identifier_arrays_as_uint(sql: str) -> str:
    """``sql`` with each object-identifier array type of its code (``oid[]``, ``regtype[]``) spelt ``UINT[]``, the
    unsigned 32-bit integer an OID is: sqlglot, which only routes, reads no array of them, and no Postgres client
    spells ``UINT``. A data statement is handed on as the client wrote it."""
    out, at = [], 0
    for i in _code(sql):
        span = _object_identifier_array(sql, i) if sql[i] == "[" and i >= at else None
        if span is not None:
            out += [sql[at:span[0]], "UINT[]"]
            at = span[1]
    return "".join(out) + sql[at:]


def _object_identifier_array(sql: str, bracket: int) -> tuple[int, int] | None:
    """The span of the object-identifier array type whose ``[`` is at ``bracket``; ``None`` for any other ``[``."""
    close = bracket + 1
    while close < len(sql) and sql[close].isspace():
        close += 1
    if sql[close:close + 1] != "]":
        return None
    end = bracket
    while end > 0 and sql[end - 1].isspace():
        end -= 1
    start = end
    while start > 0 and (sql[start - 1].isalnum() or sql[start - 1] in "_$"):
        start -= 1
    if sql[start:end].lower() not in _OBJECT_IDENTIFIER_TYPES or sql[start - 1:start] == '"':
        return None
    return start, close + 1


#: The schema the Postgres wire advertised for a datasource without ``postgres_schema``.
PUBLIC_SCHEMA = "public"


def schema_aliases(postgres_schemas: Mapping[str, str | None]) -> dict[str, list[str]]:
    """The schema names a wire protocol advertised before its schemas were models, each with the datasources it
    covered: a datasource's ``postgres_schema``, else ``public``."""
    found: dict[str, list[str]] = {}
    for source, schema in postgres_schemas.items():
        found.setdefault(schema or PUBLIC_SCHEMA, []).append(source)
    return found
