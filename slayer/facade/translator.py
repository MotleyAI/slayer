"""Statement routing for the wire protocols (Arrow Flight SQL, Postgres).

``translate`` tells a wire protocol which statements it answers itself: a transaction opening, a connection probe, a
write (refused), a no-op, a catalog query. Every other statement is a data statement, returned as the text the client
sent: SLayer SQL reads and converts it. sqlglot only classifies here; text it cannot parse is a data statement.
"""

from __future__ import annotations

import datetime
import logging
import re
from collections.abc import Callable, Sequence
from contextvars import ContextVar
from decimal import Decimal
from typing import Any, Protocol

import sqlglot
import sqlglot.errors
import sqlglot.expressions as exp
from pydantic import BaseModel, ConfigDict
from sqlglot.expressions.core import Expression
from sqlglot.tokenizer_core import TokenType

from slayer.facade.catalog import FacadeCatalog
from slayer.facade.catalog_sql import executor_for, is_catalog_only
from slayer.facade.errors import READ_ONLY_MESSAGE, SQLSTATE_READ_ONLY, TranslationError
from slayer.facade.probe_queries import match_probe
from slayer.facade.rows import RowBatch
from slayer.facade.statements import spaced_placeholders

logger = logging.getLogger(__name__)

_IN_FACADE_PARSE: ContextVar[bool] = ContextVar("slayer_facade_parse", default=False)
_COMMAND_FALLBACK_MARKER = "Falling back to parsing as a 'Command'"


class _SuppressCommandFallbackWarning(logging.Filter):
    """Suppress sqlglot's generic-``Command`` fallback warning while ``translate``
    parses — that fallback is the expected path for facade traffic. Engine/user
    parse paths keep the warning."""

    def filter(self, record: logging.LogRecord) -> bool:
        return not (
            _IN_FACADE_PARSE.get() and _COMMAND_FALLBACK_MARKER in record.getMessage()
        )


logging.getLogger("sqlglot").addFilter(_SuppressCommandFallbackWarning())


# --- session-setting capture ------------------------------------------------


class SetSettingOp(BaseModel):
    """A ``SET <name> = <value>`` / ``set_config(...)`` capture (name lowercased);
    the Postgres facade mutates its per-connection map, Flight ignores it."""

    name: str
    value: str


class ResetSettingOp(BaseModel):
    """``RESET <name>`` (``name`` set) or ``RESET ALL`` (``reset_all=True``)."""

    name: str | None = None
    reset_all: bool = False


class ProbeMatcherOutcome(BaseModel):
    """Postgres-facade probe result: a row batch plus any pending session-setting
    mutation (from ``set_config(...)``). Flight's matcher returns a bare
    ``RowBatch``; the translator accepts either."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    batch: RowBatch
    settings_mutation: SetSettingOp | None = None


ProbeMatcher = Callable[
    [Expression], RowBatch | ProbeMatcherOutcome | None,
]


# --- result types (tagged union via subclassing) -----------------------------


class TranslatorResult(BaseModel):
    """Base for every translator outcome. Handlers ``isinstance``-dispatch."""

    model_config = ConfigDict(arbitrary_types_allowed=True)


class ProbeResult(TranslatorResult):
    """A whitelisted connection probe matched. ``settings_mutation`` carries a
    ``set_config`` hint (pg facade applies it on Execute, not Describe); Flight
    leaves it ``None``."""

    batch: RowBatch
    settings_mutation: SetSettingOp | None = None


class InfoSchemaResult(TranslatorResult):
    """``SELECT ... FROM INFORMATION_SCHEMA.<TABLE>`` matched."""

    batch: RowBatch


class PgCatalogResult(TranslatorResult):
    """An injected catalog matcher (e.g. ``pg_catalog.*``) matched."""

    batch: RowBatch


class NoOpResult(TranslatorResult):
    """``BEGIN`` / ``COMMIT`` / ``ROLLBACK`` / ``SET`` / ``SHOW`` — empty success.

    ``command_tag`` is the facade-neutral verb the pg facade uses to drive its
    transaction state machine and pick the ``CommandComplete`` tag. ``set_setting``
    / ``reset_setting`` carry captured SET/RESET intent. All PG-facade-only;
    Flight ignores them.
    """

    command_tag: str | None = None
    set_setting: SetSettingOp | None = None
    reset_setting: ResetSettingOp | None = None

class DataStatement(TranslatorResult):
    """A data statement: ``sql`` is the text the client sent, unchanged, for SLayer SQL to read."""

    sql: str


# SQL reserved words Metabase v0.62 uses as unquoted column aliases in its
# captured corpus (e.g. ``AS select``, ``AS update``, ``AS delete`` in the
# table-privileges CTE). sqlglot rejects these without quotes; we
# preprocess by quoting them on a parse-fail retry.
_KEYWORD_ALIAS_QUOTE = re.compile(
    r"\b(AS)\s+(select|update|insert|delete|create|drop|alter|grant|revoke)\b",
    re.IGNORECASE,
)


def _quote_keyword_aliases(sql: str) -> str:
    """Quote unquoted SQL-keyword aliases. ``AS select`` → ``AS "select"``."""
    return _KEYWORD_ALIAS_QUOTE.sub(
        lambda m: f'{m.group(1)} "{m.group(2)}"', sql,
    )


def _object_identifier_arrays_as_uint(sql: str, *, dialect: str | None) -> str:
    """``sql`` with each object-identifier array type (``oid[]``, ``regtype[]``) spelt ``UINT[]``, the unsigned 32-bit
    integer an OID is: sqlglot reads no array of them, and no Postgres client spells ``UINT``."""
    if "[" not in sql:
        return sql
    try:
        tokens = sqlglot.Dialect.get_or_raise(dialect).tokenize(sql)
    except sqlglot.errors.SqlglotError:
        return sql
    out, at = [], 0
    for first, opening, closing in zip(tokens, tokens[1:], tokens[2:]):
        if (first.token_type is TokenType.OBJECT_IDENTIFIER and opening.token_type is TokenType.L_BRACKET
                and closing.token_type is TokenType.R_BRACKET):
            out += [sql[at:first.start], "UINT[]"]
            at = closing.end + 1
    return "".join(out) + sql[at:]


def _parse_with_keyword_alias_fallback(
    sql: str, *, dialect: str | None,
) -> Expression | None:
    """Parse ``sql`` with sqlglot. On failure, retry once with unquoted
    SQL keyword aliases auto-quoted — Metabase's table-privileges CTE
    (corpus #8) uses ``AS select`` / ``AS update`` / ``AS delete`` which
    sqlglot rejects, but Postgres accepts. ``None`` when both attempts fail."""
    sql = _object_identifier_arrays_as_uint(sql, dialect=dialect)
    try:
        return sqlglot.parse_one(sql, dialect=dialect)  # pyright: ignore[reportReturnType] — parse_one's Expr TypeVar
    except sqlglot.errors.SqlglotError:
        retry_sql = _quote_keyword_aliases(sql)
        if retry_sql == sql:
            return None
        try:
            return sqlglot.parse_one(retry_sql, dialect=dialect)  # pyright: ignore[reportReturnType] — parse_one's Expr TypeVar
        except sqlglot.errors.SqlglotError:
            return None


# --- main entry point --------------------------------------------------------


def _is_start_transaction(node: Expression) -> bool:
    """`START TRANSACTION` parses oddly: sqlglot sees `START` as a column and
    `TRANSACTION` as an alias. Match that pattern explicitly."""
    if not isinstance(node, exp.Alias):
        return False
    body = node.this
    if not isinstance(body, exp.Column):
        return False
    body_name = (
        str(body.this.this) if hasattr(body.this, "this") else str(body.this)
    ).upper()
    alias_name = str(node.alias).upper()
    return body_name == "START" and alias_name == "TRANSACTION"


def _extract_set_setting(parsed: exp.Set) -> SetSettingOp | None:
    """Extract a ``SetSettingOp`` from a clean ``SET <name> = <value>`` /
    ``SET <name> TO <value>`` AST. Returns ``None`` for multi-item SETs or
    SetItem shapes whose body isn't a single ``EQ(Column(Identifier), rhs)``
    pair — those are silently no-op'd by the caller.

    Dotted custom names (``SET myapp.user_id
    = '42'``) parse as ``Column(table='myapp', name='user_id')``;
    reconstruct the dotted form so ``SHOW myapp.user_id`` round-trips.
    """
    items = parsed.args.get("expressions") or []
    if len(items) != 1:
        return None
    item = items[0]
    body = item.this if hasattr(item, "this") else None
    if not isinstance(body, exp.EQ):
        return None
    lhs = body.this
    rhs = body.expression
    if not isinstance(lhs, exp.Column):
        return None
    # LHS is the setting name — Postgres GUC names are case-insensitive; we
    # normalise to lowercase. For multi-part `a.b.c.name` shapes (custom
    # GUCs like `myapp.user_id` or `my.app.user_id`) reconstruct the full
    # dotted form via lhs.parts (Codex round 4 F2). Bare names have a
    # single part and produce the same string as `lhs.name`.
    name = ".".join(part.name for part in lhs.parts).lower()
    value = _extract_setting_value(rhs)
    if value is None:
        return None
    return SetSettingOp(name=name, value=value)


def _extract_setting_value(rhs: Expression | None) -> str | None:
    """Return the string value of a ``SET`` rhs node, robust across the
    parser's literal vs. identifier vs. variable encodings:

    - ``Literal(this='UTF8', is_string=True)`` → ``'UTF8'``
    - ``Var(this='UTF8')``                      → ``'UTF8'`` (unquoted form
       pgjdbc emits for `SET client_encoding TO UTF8`)
    - ``Var(this='DEFAULT')``                   → ``'DEFAULT'`` (treated as
       literal string; users wanting reset semantics use ``RESET``)
    - ``Column`` / ``Identifier``               → name
    - ``Cast(this=<literal-like>)``             → recurse one level (Codex
       round 4 F3: after extended-protocol bind substitution the rhs may
       arrive as ``'foo'::text``)

    Returns ``None`` for shapes we don't recognise so the caller can decide
    to silently no-op the SET rather than store a malformed value.
    """
    if rhs is None:
        return None
    if isinstance(rhs, exp.Cast):
        return _extract_setting_value(rhs.this)
    # Signed numeric literals — `SET extra_float_digits = -1` parses as
    # `Neg(Literal(1))` (Codex round 5 F2). Recurse and prefix the sign.
    if isinstance(rhs, exp.Neg):
        inner = _extract_setting_value(rhs.this)
        return f"-{inner}" if inner is not None else None
    # A bare hyphenated word (``SET slayer.conformance = ossie-l2``) parses as a subtraction.
    if isinstance(rhs, exp.Sub):
        left, right = _extract_setting_value(rhs.this), _extract_setting_value(rhs.expression)
        return f"{left}-{right}" if left is not None and right is not None else None
    if isinstance(rhs, exp.Literal):
        return str(rhs.this)
    if isinstance(rhs, exp.Var):
        return str(rhs.this)
    if isinstance(rhs, exp.Identifier):
        return str(rhs.this)
    if isinstance(rhs, exp.Column):
        return rhs.name
    return None


def _extract_reset_setting(parsed: exp.Command) -> ResetSettingOp | None:
    """Extract ``RESET <name>`` or ``RESET ALL`` intent from an ``exp.Command``
    root. Returns ``None`` for the bare ``RESET`` spelling — defensive
    fallback (drivers don't emit this in practice).

    Multi-word names (``RESET TIME ZONE`` / ``RESET SESSION AUTHORIZATION``)
    are returned with internal whitespace preserved and lowercased; the
    Postgres facade's ``_apply_reset_setting`` alias-resolves them via the
    same ``_SHOW_ALIASES`` table that ``SHOW`` consults.
    """
    expr = parsed.expression
    if expr is None:
        return None
    # Mirror the pattern used by ``_show_setting_name`` for robustness across
    # sqlglot's various expression shapes.
    raw = expr.this if hasattr(expr, "this") else expr
    name = str(raw).strip().strip("'\"")
    if name.upper() == "ALL":
        return ResetSettingOp(reset_all=True)
    # Collapse multi-word names into a single-space lowercase form so the
    # facade can apply the alias table (`"TIME ZONE"` → `"time zone"` →
    # `"timezone"`).
    name = re.sub(r"\s+", " ", name).lower()
    return ResetSettingOp(name=name)


# Single-identifier-or-dotted-chain validation regex (single quantifier on
# identifier chars; the optional dotted-tail uses one bounded `*` segment —
# safe from ReDoS / S5852). Used below to validate the name half of a
# Command-form SET after the value has been peeled off by plain string ops.
# Accepts both `application_name` and `myapp.user_id` shapes to stay
# consistent with the exp.Set path's lhs.parts reconstruction (Codex
# round 5 F3).
_COMMAND_SET_NAME_RE = re.compile(r"[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*")


def _command_expression_text(expr) -> str:
    """Extract raw text from a Command's ``expression`` slot (which sqlglot
    sometimes carries as a bare ``str`` and sometimes as a node)."""
    if isinstance(expr, str):
        return expr
    if hasattr(expr, "this"):
        return str(expr.this)
    return str(expr)


def _extract_command_form_set(parsed: exp.Command) -> SetSettingOp | None:
    """For an ``exp.Command(this='SET', expression='<raw>')`` root, try to
    parse the raw expression text into a ``(name, value)`` pair.

    Returns ``None`` for shapes the spec cuts: multi-word names
    (``SET TIME ZONE 'UTC'``), ``SET SESSION CHARACTERISTICS …``, no
    value, etc. Implementation uses plain string operations rather than
    a multi-segment regex to keep clear of catastrophic backtracking
    (Sonar S5852).
    """
    expr = parsed.expression
    if expr is None:
        return None
    raw = _command_expression_text(expr).strip().rstrip(";").strip()
    if not raw:
        return None
    # Find the first separator on the original raw so internal whitespace
    # inside captured values is preserved (Codex round 4 F1). `=` wins over
    # ` TO ` so `SET x = TO_DATE(...)` never accidentally splits on TO.
    # The TO match uses `\sTO\s` with case-insensitive matching: each `\s`
    # is a single-char (bounded) match — no ReDoS risk under S5852, and it
    # accepts tab / newline separators the round-2 regex did.
    eq_idx = raw.find("=")
    if eq_idx != -1:
        name = raw[:eq_idx].strip()
        value = raw[eq_idx + 1:].strip()
    else:
        to_match = re.search(r"\sTO\s", raw, flags=re.IGNORECASE)
        if to_match is None:
            return None
        name = raw[:to_match.start()].strip()
        value = raw[to_match.end():].strip()
    if not name or not value:
        return None
    if not _COMMAND_SET_NAME_RE.fullmatch(name):
        return None
    return SetSettingOp(name=name.lower(), value=value)


def _classify_noop_root(parsed: Expression) -> NoOpResult | None:
    """Classify SET/SHOW/BEGIN/COMMIT/ROLLBACK roots into a NoOpResult with a
    facade-neutral ``command_tag``; ``None`` if not a no-op root.

    Also extracts the parsed-out ``SET <name> = <value>`` and
    ``RESET <name>`` / ``RESET ALL`` shapes onto ``set_setting`` /
    ``reset_setting`` for the Postgres facade to apply per-connection.
    """
    if isinstance(parsed, exp.Transaction):
        return NoOpResult(command_tag="BEGIN")
    if isinstance(parsed, exp.Commit):
        return NoOpResult(command_tag="COMMIT")
    if isinstance(parsed, exp.Rollback):
        return NoOpResult(command_tag="ROLLBACK")
    if isinstance(parsed, exp.Set):
        return NoOpResult(
            command_tag="SET", set_setting=_extract_set_setting(parsed),
        )
    if _is_start_transaction(parsed):
        return NoOpResult(command_tag="START TRANSACTION")
    if isinstance(parsed, exp.Command):
        verb = str(parsed.this).upper() if parsed.this else ""
        # "SET" covers spellings sqlglot cannot parse into exp.Set, e.g.
        # pgjdbc's setTransactionIsolation() emitting `SET SESSION
        # CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL ...`. We
        # acknowledge but do not capture (set_setting stays None) since
        # the rhs isn't a clean (name, value) pair.
        if verb == "RESET":
            return NoOpResult(
                command_tag="RESET",
                reset_setting=_extract_reset_setting(parsed),
            )
        if verb == "SET":
            # also try to extract a (name, value) pair
            # from the Command-form fallback so spellings like
            # `SET search_path = public, extensions` round-trip through
            # SHOW. Multi-word names (`SET TIME ZONE 'UTC'`) and
            # session-characteristics spellings deliberately don't match
            # the regex and remain silent no-ops.
            return NoOpResult(
                command_tag="SET",
                set_setting=_extract_command_form_set(parsed),
            )
        if verb in {"SHOW", "USE"}:
            return NoOpResult(command_tag=verb)
    return None


def _unwrap_probe(
    probe: "RowBatch | ProbeMatcherOutcome",
) -> ProbeResult:
    """Normalise a probe matcher's return value into a ``ProbeResult``.

    ``ProbeMatcher`` may return either a bare ``RowBatch`` (Flight default)
    or a ``ProbeMatcherOutcome`` (Postgres facade, carrying an optional
    session-setting mutation hint from ``set_config``). Both shapes
    collapse into ``ProbeResult`` here so the dispatcher's branch count
    stays low (Sonar S3776).
    """
    if isinstance(probe, ProbeMatcherOutcome):
        return ProbeResult(
            batch=probe.batch, settings_mutation=probe.settings_mutation,
        )
    return ProbeResult(batch=probe)


# Transaction-open statements. sqlglot's postgres dialect parses bare ``BEGIN``
# / ``START TRANSACTION`` but REJECTS the characteristic forms Metabase emits
# (``BEGIN READ ONLY``, ``START TRANSACTION ISOLATION LEVEL …``). The facade is
# read-only, so every variant is a no-op that just opens a transaction; we
# recognise them BEFORE the parse to avoid the parse error entirely.
#
# The characteristic run uses a POSSESSIVE quantifier (``[^;]*+``) so the
# engine can't backtrack into it when the trailing ``;?\s*$`` fails to match.
# The prior ``(?:\s+[^;]*?)?\s*;?\s*$`` form had ``\s`` matched by both the
# lazy inner class and the trailing ``\s*``, so a crafted long whitespace run
# before a mid-string ``;`` drove O(n²) backtracking on the asyncio loop —
# stalling every connection (SonarCloud ReDoS finding, PR #221).
_TX_START_RE = re.compile(
    r"^\s*START\s+TRANSACTION\b[^;]*+;?\s*$",
    re.IGNORECASE | re.DOTALL,
)
_TX_BEGIN_RE = re.compile(
    r"^\s*BEGIN\b(?:\s+(?:WORK|TRANSACTION))?[^;]*+;?\s*$",
    re.IGNORECASE | re.DOTALL,
)


_DISCARD_RE = re.compile(r"DISCARD\s++(ALL|PLANS|SEQUENCES|TEMP|TEMPORARY)", re.IGNORECASE)


def _classify_discard(sql: str) -> NoOpResult | None:
    """``DISCARD …``: a no-op; ``DISCARD ALL`` also resets every session setting, as ``RESET ALL`` does."""
    match = _DISCARD_RE.fullmatch(sql.strip().removesuffix(";").rstrip())
    if match is None:
        return None
    what = match.group(1).upper()
    return NoOpResult(command_tag=f"DISCARD {what}",
                      reset_setting=ResetSettingOp(reset_all=True) if what == "ALL" else None)


def _classify_transaction_open(sql: str) -> NoOpResult | None:
    """Recognise ``BEGIN`` / ``START TRANSACTION`` (with optional
    characteristics like ``READ ONLY`` / ``ISOLATION LEVEL …``) pre-parse.

    Returns a ``NoOpResult`` opening a transaction, or ``None`` when the
    statement isn't a transaction-open. ``COMMIT`` / ``ROLLBACK`` / ``END``
    parse fine on their own and are handled by ``_classify_noop_root``.
    """
    if _TX_START_RE.match(sql):
        return NoOpResult(command_tag="START TRANSACTION")
    if _TX_BEGIN_RE.match(sql):
        return NoOpResult(command_tag="BEGIN")
    return None

class CatalogSqlExecutorProtocol(Protocol):
    """What runs a catalog query."""

    def execute(self, *, parsed: Expression, sql: str) -> RowBatch: ...


class Routed(BaseModel):
    """Statement ``sql`` as the wire reads it to route it: its sqlglot tree (``None`` when sqlglot cannot parse it)
    and whether SLayer SQL answers it (a data statement) or the wire itself."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    sql: str
    parsed: Expression | None = None
    data: bool = False

    @property
    def parameters(self) -> int:
        """How many values a statement the wire answers takes: its highest ``$N``."""
        nodes = self.parsed.find_all(exp.Parameter) if self.parsed is not None else ()
        return max((int(n.name) for n in nodes if str(n.name).isdigit()), default=0)


def route(sql: str, *, dialect: str | None = None, probe_matcher: ProbeMatcher | None = None) -> Routed:
    """Classify ``sql`` without answering it."""
    if _classify_transaction_open(sql) is not None or _classify_discard(sql) is not None:
        return Routed(sql=sql)
    parsed = parse_routed(sql, dialect=dialect)
    if parsed is None:
        return Routed(sql=sql, data=True)
    return Routed(sql=sql, parsed=parsed, data=not _wire_answers(parsed, probe_matcher or match_probe))


#: Verbs of a statement sqlglot reads only as a command that writes (``CREATE LOCAL TEMPORARY TABLE …``).
_WRITE_VERBS = frozenset({"CREATE", "DROP", "ALTER", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "COPY", "GRANT",
                          "REVOKE"})


def _is_write(parsed: Expression) -> bool:
    """A write or DDL statement, ``SELECT … INTO`` included."""
    if isinstance(parsed, exp.Select) and parsed.args.get("into") is not None:
        return True
    if isinstance(parsed, exp.Command) and str(parsed.this or "").upper() in _WRITE_VERBS:
        return True
    return isinstance(parsed, (exp.Insert, exp.Update, exp.Delete, exp.Merge, exp.TruncateTable, exp.Create,
                               exp.Drop, exp.Alter, exp.Comment))


def _wire_answers(parsed: Expression, probe_matcher: ProbeMatcher) -> bool:
    """Whether the wire answers ``parsed`` itself: a probe, a write (refused), a no-op or a catalog query."""
    return (probe_matcher(parsed) is not None or _is_write(parsed) or _classify_noop_root(parsed) is not None
            or is_catalog_only(parsed))


def parameter_node(value: Any) -> Expression:
    """Bound value ``value`` as the literal node of a routed statement's tree."""
    if isinstance(value, Expression):
        return value
    if value is None:
        return exp.null()
    if isinstance(value, bool):
        return exp.true() if value else exp.false()
    if isinstance(value, (int, float, Decimal)):
        return exp.Literal.number(str(value))
    if isinstance(value, datetime.datetime):
        kind = "TIMESTAMPTZ" if value.tzinfo is not None else "TIMESTAMP"
        return exp.cast(exp.Literal.string(value.isoformat(sep=" ")), kind)
    if isinstance(value, datetime.date):
        return exp.cast(exp.Literal.string(value.isoformat()), "DATE")
    if isinstance(value, datetime.time):
        return exp.cast(exp.Literal.string(value.isoformat()), "TIME")
    if isinstance(value, list):
        return exp.Array(expressions=[parameter_node(item) for item in value])
    return exp.Literal.string(str(value))


def bound(parsed: Expression, parameters: Sequence[Any]) -> Expression:
    """``parsed`` with each ``$N`` replaced by the literal node of ``parameters[N - 1]``; a ``$N`` past them stays."""
    def bind(node: Expression) -> Expression:
        if isinstance(node, exp.Parameter) and str(node.name).isdigit() and 0 < int(node.name) <= len(parameters):
            return parameter_node(parameters[int(node.name) - 1])
        return node

    return parsed.copy().transform(bind)


def translate(
    sql: str,
    catalog: FacadeCatalog,
    *,
    dialect: str | None = None,
    probe_matcher: ProbeMatcher | None = None,
    catalog_sql_executor: (
        "CatalogSqlExecutorProtocol | Callable[[], CatalogSqlExecutorProtocol] | None"
    ) = None,
    parameters: Sequence[Any] | None = None,
) -> TranslatorResult:
    """Route statement ``sql``: the result names what answers it.

    ``dialect`` is passed to the sqlglot parser only. ``probe_matcher`` overrides the default probe whitelist.
    ``catalog_sql_executor`` runs a catalog query (a zero-argument factory is called only for one); without it the
    process-cached executor over ``catalog`` does. ``parameters`` are the values bound to the ``$N`` of a statement
    the wire answers, each a literal node of its tree (a sqlglot node is taken as it is).

    Raises ``TranslationError`` for a write, and for a catalog query that fails.
    """
    tx_open = _classify_transaction_open(sql) or _classify_discard(sql)
    if tx_open is not None:
        return tx_open
    parsed = parse_routed(sql, dialect=dialect)
    if parsed is None:
        return DataStatement(sql=sql)
    matcher = probe_matcher or match_probe
    if not _wire_answers(parsed, matcher):
        return DataStatement(sql=sql)
    if parameters:
        parsed = bound(parsed, parameters)
    probe = matcher(parsed)
    if probe is not None:
        return _unwrap_probe(probe)
    if _is_write(parsed):
        raise TranslationError(READ_ONLY_MESSAGE, sqlstate=SQLSTATE_READ_ONLY)
    noop = _classify_noop_root(parsed)
    if noop is not None:
        return noop
    if catalog_sql_executor is None:
        return InfoSchemaResult(batch=executor_for(catalog).execute(parsed=parsed, sql=sql))
    # A zero-argument factory defers the executor's construction to catalog queries.
    executor = catalog_sql_executor() if callable(catalog_sql_executor) else catalog_sql_executor
    return PgCatalogResult(batch=executor.execute(parsed=parsed, sql=sql))


def parse_routed(sql: str, *, dialect: str | None) -> Expression | None:
    """``sql`` parsed for routing; ``None`` when sqlglot cannot read it (it is then a data statement)."""
    token = _IN_FACADE_PARSE.set(True)
    try:
        return _parse_with_keyword_alias_fallback(spaced_placeholders(sql), dialect=dialect)
    finally:
        _IN_FACADE_PARSE.reset(token)
