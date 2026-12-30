"""PostgresDialect: the reference meaning of the portable library."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import datetime
from zoneinfo import ZoneInfo
from typing import TYPE_CHECKING, Any, ClassVar, Optional

import sqlalchemy as sa
import sqlalchemy.event as sa_event
from pydantic import Field
from sqlalchemy.engine.url import URL
from sqlglot import exp
from sqlglot.expressions.datatypes import DType
from sqlglot.expressions.core import Expr, Expression
from sqlglot.dialects.dialect import Dialect as SqlglotDialect
from sqlglot.generator import Generator
from sqlglot.tokenizer_core import Token, TokenType

from slayer.core.enums import DataType, TypeKind
from slayer.core.json_path import JsonPath
from slayer.core.keys import CastKey, ScalarCallKey
from slayer.core.regex_pattern import RegexPattern, RegexReplacement, parse_regex
from slayer.sql.dialects.base import (
    GeneratorPin, ParsePin, binary_date_delta, binop,
    CorrelatedReads,
    ArrayAggOrder,
    fresh_name,
    CONSTANT_INPUT,
    PORTABLE_LIBRARY,
    SET_TRANSACTION_READ_ONLY,
    TIME_OF_DAY_TEXT,
    IdentifierFolding,
    ReadOnlyEngineArgs,
    TransactionMode,
    set_statement,
    NativeFn,
    ListFn,
    ServerProfile,
    SqlDialect,
    TextFn,
    anon,
    as_text,
    case,
    is_empty_array,
    is_not_null,
    is_null,
    lit,
    operand_copy,
    ordinal_elements,
    pad_fill,
    at_time_zone,
    iso_text,
)
from slayer.sql.dialects.clock_calls import ClockCall, ClockReading
from slayer.sql.dialects.patterns import POSTGRES, RegexFlavour
from slayer.sql.dialects.reflection import (
    ResultColumnType,
    TableLocation,
    all_of,
    call,
    col,
    eq_literal,
    relation,
    result_column_type_of_name,
)

if TYPE_CHECKING:
    from slayer.core.models import DatasourceConfig

_NUMERIC_OID = 1700
_TEXT_ARRAY_OID = 1009
_JSON_ARRAY_OIDS = (199, 3807)  # json[], jsonb[]

# Every transaction read-only from connection start: libpq's ``options``, else a settings argument per driver.
_READ_ONLY_OPTION = "-c default_transaction_read_only=on"
_READ_ONLY_SETTINGS = {"default_transaction_read_only": "on"}
_OPTIONS_DRIVERS = frozenset({"psycopg", "psycopg_async", "psycopg2"})
_SETTINGS_ARGUMENTS = {"asyncpg": "server_settings", "pg8000": "startup_params"}

# Drivers that begin each transaction ``READ ONLY`` under SQLAlchemy's ``postgresql_readonly``.
_READONLY_OPTION_DRIVERS = frozenset({"psycopg", "psycopg_async", "psycopg2", "asyncpg"})

# Drivers whose transaction start ``begin_read_only`` replaces.
_SWAPPED_BEGIN_DRIVERS = frozenset({"pg8000"})

# ``pg_type`` OIDs → canonical type names.
_PG_TYPE_NAMES: dict[int, str] = {
    16: "boolean", 17: "bytea", 18: '"char"', 20: "bigint", 21: "smallint", 23: "integer", 25: "text",
    26: "oid", 114: "json", 142: "xml", 650: "cidr", 700: "real", 701: "double precision", 790: "money",
    869: "inet", 1000: "boolean[]", 1005: "smallint[]", 1007: "integer[]", 1009: "text[]",
    1015: "character varying[]", 1016: "bigint[]", 1021: "real[]", 1022: "double precision[]",
    1042: "character", 1043: "character varying", 1082: "date", 1083: "time",
    1114: "timestamp without time zone", 1184: "timestamp with time zone", 1186: "interval",
    1231: "numeric[]", 1266: "time with time zone", 1560: "bit", 1562: "bit varying", 1700: "numeric",
    2950: "uuid", 3802: "jsonb", 199: "json[]", 1001: "bytea[]", 1014: "character[]",
    1115: "timestamp without time zone[]", 1182: "date[]", 1185: "timestamp with time zone[]", 2951: "uuid[]",
    3807: "jsonb[]",
}


def describe_pg_cursor_column(description_row: Sequence[Any]) -> ResultColumnType | None:
    """A psycopg description row by OID; ``numeric`` carries its typmod; an unknown OID is unnamed TEXT."""
    code = description_row[1]
    if not isinstance(code, int):
        return None
    name = _PG_TYPE_NAMES.get(code)
    if name is None:
        return ResultColumnType(type=DataType.STRING)
    precision, scale = description_row[4], description_row[5]
    if code == _NUMERIC_OID and precision is not None and scale is not None:
        name = f"numeric({precision},{scale})"
    return result_column_type_of_name(name)


#: The first Postgres major version with ``pg_input_is_valid``.
_PG_INPUT_IS_VALID_SINCE = (16, 0, 0)
#: The first Postgres major version with ``ANY_VALUE``.
_PG_ANY_VALUE_SINCE = (16, 0, 0)
#: The first Postgres major version with ``regexp_count``.
_PG_REGEXP_COUNT_SINCE = (15, 0, 0)
#: Functions whose rendering reads the server version.
_PROFILED_FUNCTIONS = frozenset({"json_value", "regexp_count"})
#: The array type both lists of ``contains_any`` / ``contains_all`` are read as, by element type.
_CANONICAL_ARRAYS_BY_KIND = {
    TypeKind.TEXT: "TEXT[]", TypeKind.INT: "BIGINT[]", TypeKind.DECIMAL: "NUMERIC[]", TypeKind.DOUBLE: "DOUBLE PRECISION[]",
    TypeKind.BOOLEAN: "BOOLEAN[]", TypeKind.DATE: "DATE[]", TypeKind.TIMESTAMP: "TIMESTAMP[]",
}
_CANONICAL_ARRAYS = {t: _CANONICAL_ARRAYS_BY_KIND[t.kind] for t in DataType if t.kind in _CANONICAL_ARRAYS_BY_KIND}


def _mode_value(node: Expression) -> Expression:
    """``ANY_VALUE(x)`` as ``mode() WITHIN GROUP (ORDER BY x)``: a non-NULL value of any sortable type, arrays included."""
    if not isinstance(node, exp.AnyValue):
        return node
    return exp.WithinGroup(this=exp.Mode(), expression=exp.Order(expressions=[
        exp.Ordered(this=node.this.copy(), nulls_first=False)]))


def _server_version(number: int) -> tuple[int, int, int]:
    """``server_version_num`` as ``(major, minor, patch)``: ``MMmmpp`` before 10, ``MM00mm`` after."""
    if number < 100000:
        return number // 10000, number // 100 % 100, number % 100
    return number // 10000, number % 10000, 0


def _numeric(value: Expression) -> Expression:
    """``value`` as ``numeric``: a number literal already converts, a ``DECIMAL`` cast already is."""
    if (isinstance(value, exp.Literal) and value.is_number) or (
            isinstance(value, exp.Cast) and value.to.is_type(exp.DataType.Type.DECIMAL)):
        return value
    return exp.cast(value.copy(), "DECIMAL")


def _cast_log_arg_to_numeric(node: Expression) -> Expression:
    """A based ``LOG(b, x)`` has only the ``numeric`` overload: cast both (Postgres has no ``log2``)."""
    if not isinstance(node, exp.Log) or node.args.get("expression") is None:
        return node
    node.set("this", _numeric(node.this))
    node.set("expression", _numeric(node.expression))
    return node


def _cast_round_arg_to_numeric(node: exp.Expression) -> exp.Expression:
    """Wrap the first arg of a 2-arg ``ROUND`` / ``TRUNC`` in ``CAST(... AS DECIMAL)``.

    Postgres has no ``round(double precision, integer)`` overload — only
    ``round(numeric, integer)``, and likewise ``trunc`` — so a 2-arg round over a DOUBLE expression
    fails without an explicit numeric cast. 1-arg round (``round(double)``)
    is fine and left alone. Idempotent: skips when the arg is already cast to
    a numeric/decimal type.
    """
    if not isinstance(node, (exp.Round, exp.Trunc)):
        return node
    decimals = node.args.get("decimals")
    if decimals is None:  # 1-arg round — no overload problem.
        return node
    inner = node.this
    if isinstance(inner, exp.Cast):
        cast_to = inner.to
        if isinstance(cast_to, exp.DataType) and cast_to.this in (
            exp.DataType.Type.DECIMAL,
            exp.DataType.Type.BIGDECIMAL,
        ):
            return node  # already numeric-cast — idempotent.
    node.set("this", exp.cast(inner.copy(), "DECIMAL"))
    return node


def _jsonb_parts(value: Expression, path: JsonPath) -> tuple[Expression, list[Expression]]:
    """``value`` as JSONB and ``path`` as its key arguments."""
    already = isinstance(value, exp.Cast) and value.to.is_type(exp.DataType.Type.JSONB)
    doc = value.copy() if already else exp.Cast(this=value.copy(), to=exp.DataType.build("JSONB"))
    return doc, [lit(str(step)) for step in path.steps]


def _constant(value: Expression) -> bool:
    """The outermost ``TRY_CAST`` input's own tag (``walk`` is breadth-first), so a nested cast's never counts."""
    return next((bool(node.meta[CONSTANT_INPUT]) for node in value.walk() if CONSTANT_INPUT in node.meta), False)


PG_SYSTEM_SCHEMAS = frozenset({"information_schema", "pg_catalog", "pg_toast"})
PG_SYSTEM_SCHEMA_PREFIXES = ("pg_temp_", "pg_toast_temp_")


#: Meta key of a ``money`` field's ``numeric`` read.
_MONEY_READ = "slayer_money_read"

#: Postgres's special date/time inputs read from the clock, by their day offset.
_SPECIAL_DAYS = {"now": 0, "today": 0, "tomorrow": 1, "yesterday": -1}


def _cast_reading(to: exp.DataType) -> ClockReading:
    if to.is_type(exp.DataType.Type.DATE):
        return "date"
    if to.is_type(exp.DataType.Type.TIME, exp.DataType.Type.TIMETZ):
        return "time"
    return "timestamp"


_Render = Callable[[Generator, Expr], str]


def _interval_sum(gen: Generator, expression: Expr, original: _Render) -> str:
    """``x + INTERVAL '<n> <unit>'`` (``INTERVAL '1 <unit>' * n`` for a computed ``n``), parenthesised as an operand."""
    if isinstance(expression, exp.TsOrDsAdd):
        return original(gen, expression)
    unit = expression.args.get("unit")
    amount = expression.expression.unnest()
    if isinstance(amount, exp.Neg) and isinstance(amount.this, exp.Literal) and amount.this.is_number:
        amount = exp.Literal.number(f"-{amount.this.name}")
    if isinstance(amount, exp.Interval):
        interval: Expr = amount
    elif amount.is_number or amount.is_string:
        interval = exp.Interval(this=exp.Literal.string(amount.to_py()), unit=unit)
    else:
        interval = binop(exp.Mul, left=exp.Interval(this=exp.Literal.number(1), unit=unit), right=amount)
    return binary_date_delta(gen, expression=expression, binary=binop(exp.Add, left=expression.this, right=interval))


def _cardinality(gen: Generator, expression: Expr, original: _Render) -> str:
    """``CARDINALITY(a)`` for a length of no dimension: ``ARRAY_LENGTH(a, 1)`` is NULL for an empty array."""
    return gen.func("CARDINALITY", expression.this) if not expression.expression else original(gen, expression)


def _row(gen: Generator, expression: Expr, _original: _Render) -> str:
    """``ROW(…)``: Postgres has no named struct literal."""
    fields = expression.expressions
    if any(isinstance(e, (exp.PropertyEQ, exp.Alias)) for e in fields):
        gen.unsupported("PostgreSQL does not support named structs")
    return gen.func("ROW", *[e.expression if isinstance(e, exp.PropertyEQ) else e.unalias() for e in fields])


#: Tokens an ``@`` operand runs over: Postgres binds a prefix operator looser than arithmetic.
_OPERAND_TOKENS = frozenset({
    TokenType.VAR, TokenType.IDENTIFIER, TokenType.NUMBER, TokenType.STRING, TokenType.NULL, TokenType.TRUE,
    TokenType.FALSE, TokenType.PARAMETER, TokenType.PLACEHOLDER, TokenType.PLUS, TokenType.DASH, TokenType.STAR,
    TokenType.SLASH, TokenType.MOD, TokenType.CARET, TokenType.DOT, TokenType.DCOLON,
})
_OPENERS = {TokenType.L_PAREN: TokenType.R_PAREN, TokenType.L_BRACKET: TokenType.R_BRACKET,
            TokenType.CASE: TokenType.END}


def _operand_end(*, tokens: list[Token], at: int) -> int:
    """The text offset just past the operand of the ``@`` at token ``at``."""
    closers: list[TokenType] = []
    end, i = tokens[at].end + 1, at + 1
    while i < len(tokens):
        kind = tokens[i].token_type
        if kind is TokenType.VAR and i == at + 1 and tokens[i].text.upper() == "CASE":  # a parameter's name to sqlglot
            kind = TokenType.CASE
        if closers and kind is closers[-1]:
            closers.pop()
        elif kind in _OPENERS:
            closers.append(_OPENERS[kind])
        elif not closers and kind not in _OPERAND_TOKENS and tokens[i - 1].token_type is not TokenType.DCOLON:
            break
        end, i = tokens[i].end + 1, i + 1
    return end


def _absolute_values(sql: str, parse: Callable[[str], list[Expr | None]]) -> list[Expr | None]:
    """``sql`` parsed with each ``@ x`` as ``ABS(x)``, Postgres's prefix operator, where sqlglot reads a parameter."""
    tokens = SqlglotDialect.get_or_raise("postgres").tokenize(sql) if "@" in sql else []
    edits = [edit for i, t in enumerate(tokens) if t.token_type is TokenType.PARAMETER and t.text == "@"
             for edit in ((t.start, t.end + 1, "ABS("), (_operand_end(tokens=tokens, at=i),) * 2 + (")",))]
    for start, end, text in sorted(edits, key=lambda e: e[0], reverse=True):
        sql = f"{sql[:start]}{text}{sql[end:]}"
    return parse(sql)


class PostgresDialect(SqlDialect):
    parse_pin: ClassVar[ParsePin | None] = _absolute_values
    generator_pins: ClassVar[dict[type[Expr], GeneratorPin]] = {
        exp.DateAdd: _interval_sum, exp.TimestampAdd: _interval_sum, exp.DatetimeAdd: _interval_sum,
        exp.ArraySize: _cardinality, exp.Struct: _row}
    correlated_reads: CorrelatedReads = CorrelatedReads.DERIVED_TABLE
    greatest_date_sql: ClassVar[str] = "DATE 'infinity'"
    greatest_timestamp_sql: ClassVar[str] = "TIMESTAMP 'infinity'"
    greatest_timestamp_tz_sql: ClassVar[Optional[str]] = "TIMESTAMPTZ 'infinity'"
    enforces_unique_keys: ClassVar[bool] = True
    sqlglot_name: str = "postgres"
    varchar_cast_truncates: ClassVar[bool] = True
    array_cast_types: ClassVar[bool] = True
    ds_type_aliases: frozenset[str] = frozenset({"postgres", "postgresql"})
    tier1: ClassVar[bool] = True
    vendor_cast_types: ClassVar[frozenset[DType]] = frozenset({exp.DataType.Type.MONEY})
    ilike_native: ClassVar[bool] = True
    set_all_native: ClassVar[bool] = True
    identifier_folding: ClassVar[IdentifierFolding] = "lower"
    sa_backend_names: frozenset[str] = frozenset({"postgresql"})
    explain_prefix: str | None = "EXPLAIN ANALYZE"
    log10_native: bool = True
    log2_native: bool = False
    # NAMEDATALEN: 63 usable bytes; over-length names are SILENTLY truncated.
    max_identifier_bytes: int | None = 63
    statement_timeout_best_effort: bool = True
    transaction_mode: ClassVar[TransactionMode] = "driver_autocommit"
    json_db_types: ClassVar[frozenset[str]] = frozenset({"JSON", "JSONB"})
    url_scheme: str | None = "postgresql+psycopg"
    install_extra: str | None = "postgres"
    supported_drivers: ClassVar[frozenset[str] | None] = frozenset({"psycopg", "psycopg2", "asyncpg", "pg8000"})
    extra_drivers: dict[str, str] = Field(default_factory=lambda: {"psycopg": "psycopg"})
    refused_loops: dict[str, frozenset[str]] = Field(
        default_factory=lambda: {"psycopg": frozenset({"ProactorEventLoop"})},
    )

    money_db_types: ClassVar[frozenset[str]] = frozenset({"money"})

    def read_field(self, value: Expression, *, money: bool) -> Expression:
        """A ``money`` field reads as ``numeric``, once."""
        if not money or value.meta.get(_MONEY_READ):
            return value
        read = exp.Cast(this=value, to=exp.DataType.build("NUMERIC"))
        read.meta[_MONEY_READ] = True
        return read

    def database_clock(self, node: Expr) -> Optional[ClockCall]:
        """A cast of a special date/time input (``'now'::timestamp``, ``'today'::date``) reads the session's clock."""
        if isinstance(node, exp.Cast) and isinstance(node.this, exp.Literal) and node.this.is_string:
            word = str(node.this.this).strip().lower()
            if word in _SPECIAL_DAYS:
                return ClockCall(name="now" if word == "now" else "current_date", reading=_cast_reading(node.to),
                                 days=_SPECIAL_DAYS[word])
        return super().database_clock(node)

    database_name: ClassVar[str] = "Postgres"
    system_schemas: ClassVar[frozenset[str]] = PG_SYSTEM_SCHEMAS
    system_schema_prefixes: ClassVar[tuple[str, ...]] = PG_SYSTEM_SCHEMA_PREFIXES
    native_lists: ClassVar[bool] = True
    library_functions: ClassVar[frozenset[str]] = PORTABLE_LIBRARY
    time_of_day_parts: ClassVar[bool] = True
    native_functions: ClassVar[frozenset[NativeFn]] = frozenset({
        "REVERSE", "CONCAT_WS", "CHR", "ASCII", "SPLIT_PART", "PI", "CBRT", "GREATEST", "LEAST",
    })
    regex_flavour: ClassVar[Optional[RegexFlavour]] = POSTGRES
    read_only_transaction_sql: ClassVar[str | None] = SET_TRANSACTION_READ_ONLY

    def convert_zone(self, value: Expression, *, source: Optional[ZoneInfo], target: ZoneInfo) -> Expression:
        """``(v AT TIME ZONE S) AT TIME ZONE Q``; an instant: ``v AT TIME ZONE Q``."""
        return at_time_zone(value, source=source, target=target)

    def instant_literal(self, value: datetime) -> Optional[Expression]:
        return exp.Cast(this=exp.Literal.string(f"{iso_text(value)}+00:00"), to=exp.DataType.build("TIMESTAMPTZ"))

    def describe_cursor_column(self, description_row: Sequence[Any]) -> ResultColumnType | None:
        return describe_pg_cursor_column(description_row)

    def keep_json_text(self, engine: sa.Engine) -> None:
        """pg8000 decodes ``json[]`` / ``jsonb[]`` past SQLAlchemy's JSON hook: it reads them as text arrays."""
        if engine.dialect.driver != "pg8000":
            return

        @sa_event.listens_for(engine, "connect")
        def _slayer_json_arrays_as_text(dbapi_connection: Any, _record: Any) -> None:
            text_array = dbapi_connection.pg_types[_TEXT_ARRAY_OID]
            for oid in _JSON_ARRAY_OIDS:
                dbapi_connection.register_in_adapter(oid, text_array)

    def read_only_engine_args(
        self, *, url: URL, datasource: DatasourceConfig, connect_args: Mapping[str, Any],
    ) -> ReadOnlyEngineArgs:
        """Direct: every transaction read-only from connection start. Behind a pooler, which drops session
        state, each transaction begins read-only instead."""
        driver = url.get_driver_name()
        if datasource.transaction_pooler:
            if driver in _READONLY_OPTION_DRIVERS:
                return ReadOnlyEngineArgs(execution_options={"postgresql_readonly": True})
            return ReadOnlyEngineArgs()
        if driver in _OPTIONS_DRIVERS:
            own = connect_args.get("options") or url.query.get("options")
            if isinstance(own, tuple):
                own = " ".join(own)
            return ReadOnlyEngineArgs(connect_args={"options": " ".join(o for o in (own, _READ_ONLY_OPTION) if o)})
        argument = _SETTINGS_ARGUMENTS.get(driver)
        if argument is None:
            return ReadOnlyEngineArgs()
        return ReadOnlyEngineArgs(connect_args={argument: {**(connect_args.get(argument) or {}), **_READ_ONLY_SETTINGS}})

    def begins_read_only(self, *, url: URL, datasource: DatasourceConfig) -> bool:
        return datasource.transaction_pooler and url.get_driver_name() in _SWAPPED_BEGIN_DRIVERS

    def begin_read_only(self, dbapi_connection: Any) -> None:
        """pg8000 sends its own ``begin transaction`` unless one is open: open it read-only first."""
        if dbapi_connection.autocommit:
            return
        dbapi_connection.autocommit = True
        try:
            cursor = dbapi_connection.cursor()
            try:
                cursor.execute("START TRANSACTION READ ONLY")
            finally:
                cursor.close()
        finally:
            dbapi_connection.autocommit = False

    def profile_needed(self, keys: Iterable[object]) -> bool:
        """``TRY_CAST`` and ``json_value`` check their input with ``pg_input_is_valid`` on 16+; ``regexp_count``
        needs 15."""
        return any(
            (isinstance(k, CastKey) and k.try_) or (isinstance(k, ScalarCallKey) and k.name in _PROFILED_FUNCTIONS)
            for k in keys
        )

    def server_profile_sql(self) -> str | None:
        return "SELECT current_setting('server_version_num')"

    def build_text_call(self, fn: TextFn, args: tuple[Expression, ...]) -> Expression:
        """``left`` / ``right`` / ``lpad`` / ``rpad`` / ``repeat`` are native with the reference meaning."""
        if fn in ("left", "right", "lpad", "rpad", "repeat"):
            fill = [pad_fill(args)] if fn in ("lpad", "rpad") and len(args) == 2 else []
            return anon(fn.upper(), *args, *fill)
        return super().build_text_call(fn, args)

    def build_modulo(self, left: Expression, right: Expression, integer: bool) -> Expression:
        """``%`` has no DOUBLE overload: non-integers go through NUMERIC."""
        if integer:
            return super().build_modulo(left, right, integer)
        numeric = exp.DataType.build("NUMERIC")
        return anon("MOD", exp.Cast(this=left.copy(), to=numeric), exp.Cast(this=right.copy(), to=numeric))

    def parse_server_profile(
        self, *, base_row: Sequence[Any] | None,
        time_row: Sequence[Any] | None = None,
    ) -> ServerProfile:
        number = base_row[0] if base_row else None
        try:
            version_num = int(number) if number is not None else None
        except (TypeError, ValueError):
            version_num = None
        return ServerProfile(version=None if version_num is None else _server_version(version_num))

    def rewrite_statement(self, statement: Expression) -> Expression:
        """Before Postgres 16, or on an unknown server, ``ANY_VALUE`` reads its most frequent value instead."""
        version = self.server_profile.version
        if version is not None and version >= _PG_ANY_VALUE_SINCE:
            return statement
        return statement.transform(_mode_value)

    def validates_input(self) -> bool:
        """Whether ``pg_input_is_valid`` can check a conversion's input (Postgres 16+)."""
        version = self.server_profile.version
        return version is not None and version >= _PG_INPUT_IS_VALID_SINCE

    def build_try_cast(self, value: Expression, to: exp.DataType) -> Expression:
        """Postgres 16+ checks the input with ``pg_input_is_valid``; an older or unknown server gets a plain cast."""
        if not self.validates_input():
            return exp.Cast(this=value, to=to)
        check = exp.Anonymous(this="pg_input_is_valid", expressions=[
            as_text(value), exp.Literal.string(to.sql(dialect=self.sqlglot_name)),
        ])
        # A constant input is read through a subquery: Postgres folds a constant cast at plan time, invalid or not.
        read = exp.Subquery(this=exp.select(value.copy())) if _constant(value) else value.copy()
        return exp.Case(ifs=[exp.If(this=check, true=exp.Cast(this=read, to=to))])

    def build_time_cast(
        self, value: Expression, to: exp.DataType, *, source: Optional[DataType], try_: bool,
    ) -> Expression:
        """Postgres 16+ also yields NULL for ``24:00:00``, which its ``time`` accepts and the clock day does not."""
        cast = super().build_time_cast(value, to, source=source, try_=try_)
        if source is not None or not try_ or not self.validates_input():
            return cast
        return case((self.build_regexp_like(as_text(value), parse_regex(TIME_OF_DAY_TEXT), False), cast))

    def build_integer_text_try_cast(self, text: Expression, to: exp.DataType) -> Expression:
        """``pg_input_is_valid`` already accepts only integer text in range."""
        return self.build_try_cast(text, to)

    def build_regexp_like(self, value: Expression, pattern: RegexPattern, case_insensitive: bool) -> Expression:
        node = exp.RegexpILike if case_insensitive else exp.RegexpLike
        return node(this=value.copy(), expression=self.regex_text(pattern))

    def build_regexp_extract(
        self, value: Expression, pattern: RegexPattern, group: int, case_insensitive: bool,
    ) -> Expression:
        match = anon("REGEXP_MATCH", value, self.regex_text(pattern, wrap=True),
                     *([lit("i")] if case_insensitive else []))
        # Element group + 1, the wrap being group 1 and the array 1-based: written so, sqlglot shifts no index.
        picked = exp.Bracket(this=exp.Paren(this=match), expressions=[lit(group + 1)], offset=1)
        return self.skipped_group_empty(value, pattern, group, picked)

    def build_regexp_replace(
        self, value: Expression, pattern: RegexPattern, replacement: RegexReplacement, case_insensitive: bool,
    ) -> Expression:
        return anon("REGEXP_REPLACE", value, self.regex_text(pattern), self.replacement_text(replacement),
                    lit("gi" if case_insensitive else "g"))

    regexp_count_empty_match: ClassVar[bool] = True

    def build_regexp_count(self, value: Expression, pattern: RegexPattern, case_insensitive: bool) -> Expression:
        self.require_version(minimum=_PG_REGEXP_COUNT_SINCE, what="regexp_count()", release="PostgreSQL 15")
        return anon("REGEXP_COUNT", value, self.regex_text(pattern), *([lit(1), lit("i")] if case_insensitive else []))

    def build_json_value(self, value: Expression, path: JsonPath, native: bool) -> Expression:
        doc, keys = _jsonb_parts(value, path)
        found = anon("JSONB_EXTRACT_PATH", doc, *keys)
        scalar = exp.In(this=anon("JSONB_TYPEOF", found), expressions=[lit("string"), lit("number"), lit("boolean")])
        read = case((scalar, anon("JSONB_EXTRACT_PATH_TEXT", doc, *keys)))
        return self._valid_json(value, read, native=native)

    def json_fraction(self, value: Expression, path: JsonPath, native: bool) -> Optional[Expression]:
        """The JSON number as a double, read through ``NUMERIC`` so one past the double range (``1e400``) is NULL
        instead of an overflow error."""
        doc, keys = _jsonb_parts(value, path)
        number = exp.EQ(this=anon("JSONB_TYPEOF", anon("JSONB_EXTRACT_PATH", doc, *keys)), expression=lit("number"))
        exact = exp.Cast(this=anon("JSONB_EXTRACT_PATH_TEXT", doc, *keys), to=exp.DataType.build("DECIMAL"))
        fits = exp.LT(this=exp.Abs(this=exact.copy()), expression=exp.Literal.number("1e308"))
        read = exp.Cast(this=exact, to=exp.DataType.build("DOUBLE PRECISION"))
        return self._valid_json(value, case((exp.And(this=number, expression=fits), read)), native=native)

    def build_round(
        self, value: Expression, digits: Expression, *, floating: bool, integer: bool = False,
    ) -> Optional[Expression]:
        """A DOUBLE takes the exact-tie form: its ``numeric`` cast keeps only 15 digits."""
        return self.exact_tie_round(value, digits) if floating else None

    def round_half_away(self, value: Expression, digits: int) -> Expression:
        """``round(double precision)`` breaks a tie to even, and a double reaches ``numeric`` through 15 digits:
        to an integer, the fraction is compared exactly; to digits, through ``numeric``."""
        if digits:
            return exp.Round(this=exp.Cast(this=value.copy(), to=exp.DataType.build("DECIMAL")), decimals=lit(digits))
        magnitude = exp.Abs(this=value.copy())
        whole = exp.Floor(this=magnitude.copy())
        up = case((exp.GTE(this=exp.Sub(this=magnitude, expression=whole.copy()), expression=exp.Literal.number("0.5")),
                   lit(1)), default=lit(0))
        return exp.Mul(this=exp.Sign(this=value.copy()), expression=exp.Paren(this=exp.Add(this=whole, expression=up)))

    def _valid_json(self, value: Expression, read: Expression, *, native: bool) -> Expression:
        """``read`` guarded by the input's JSON validity where the server can check it."""
        if native or not self.validates_input():
            return read
        return case((anon("PG_INPUT_IS_VALID", as_text(value), lit("jsonb")), read))

    def build_list_call(
        self, fn: ListFn, args: tuple[Expression, ...], *, each: Optional[DataType] = None,
        element: Optional[DataType] = None,
    ) -> Expression:
        """``&&`` / ``@>`` need one array type on both sides: each list is read as its element's canonical one."""
        array = _CANONICAL_ARRAYS.get(element) if element is not None else None
        if fn in ("contains_any", "contains_all") and each is None and array and not is_empty_array(args[1]):
            to = exp.DataType.build(array, dialect=self.sqlglot_name)
            args = tuple(exp.Cast(this=a.copy(), to=to.copy()) for a in args)
        return super().build_list_call(fn, args, each=each, element=element)

    def list_length(self, values: Expression) -> Expression:
        return anon("CARDINALITY", values)

    def positioned_elements(self, values: Expression) -> exp.Select:
        """The non-NULL elements ``WITH ORDINALITY``, compacted in list order by ``IS NOT NULL`` (``ARRAY_REMOVE``
        needs an equality operator ``json`` lacks)."""
        rows = ordinal_elements(values)
        value, position = (s.copy() for s in rows.selects)
        assert isinstance(value, Expression)
        kept = rows.select(value, append=False).where(is_not_null(value.copy())).order_by(position)
        return ordinal_elements(exp.Array(expressions=[kept]))

    def build_list_set(self, values: Expression, element: Optional[DataType]) -> Expression:
        """``ARRAY(SELECT DISTINCT e FROM UNNEST(x) e … ORDER BY e)``, ``x`` read as its element's canonical array
        type so lists of one family compare; both CASE branches carry that type."""
        array = _CANONICAL_ARRAYS.get(element) if element is not None else None
        to = exp.DataType.build(array, dialect=self.sqlglot_name) if array else None
        typed = exp.Cast(this=values.copy(), to=to.copy()) if to is not None else values.copy()
        name, relation = fresh_name("e", values), fresh_name("s", values)
        e = exp.column(name)
        rows = (exp.select(e).distinct().from_(exp.Unnest(
            expressions=[typed],
            alias=exp.TableAlias(this=exp.to_identifier(relation), columns=[exp.to_identifier(name)])))
            .where(is_not_null(e.copy())).order_by(e.copy()))
        absent: Expression = exp.Cast(this=exp.Null(), to=to.copy()) if to is not None else exp.Null()
        return case((is_null(values), absent), default=exp.Array(expressions=[rows]))

    def build_list_key(self, values: Expression) -> Expression:
        return values

    def list_contains(self, values: Expression, value: Expression) -> Expression:
        found = exp.EQ(this=operand_copy(value), expression=exp.Any(this=exp.Paren(this=values.copy())))
        return exp.Coalesce(this=found, expressions=[exp.false()])

    def list_overlaps(self, values: Expression, other: Expression) -> Expression:
        return exp.ArrayOverlaps(this=operand_copy(values), expression=operand_copy(other))

    def list_contains_all(self, values: Expression, other: Expression) -> Expression:
        return exp.ArrayContainsAll(this=operand_copy(values), expression=anon("ARRAY_REMOVE", other, exp.Null()))

    def empty_list(self) -> Expression:
        """``'{}'``: an empty ``ARRAY[]`` has no type to take."""
        return lit("{}")

    def build_collect(self, value: Expression, element: Optional[DataType]) -> Expression:
        return self.filtered_collect(value)

    def build_array_agg(
        self, value: Expression, element: Optional[DataType], *, distinct: bool, order: Sequence[ArrayAggOrder],
        mask: Optional[Expression],
    ) -> Expression:
        return self.native_array_agg(value, distinct=distinct, order=order, mask=mask)

    def current_catalog_sql(self) -> str | None:
        return "SELECT current_database()"

    def column_comments_query(self, location: TableLocation) -> exp.Select:
        scope = (
            eq_literal(col("nspname", "n"), location.schema_name) if location.schema_name
            else call("pg_table_is_visible", col("oid", "c"))
        )
        return (
            exp.select(col("attname", "a"), call("col_description", col("oid", "c"), col("attnum", "a")))
            .from_(relation("pg_class", db="pg_catalog", alias="c"))
            .join(
                relation("pg_namespace", db="pg_catalog", alias="n"),
                on=exp.EQ(this=col("oid", "n"), expression=col("relnamespace", "c")),
            )
            .join(
                relation("pg_attribute", db="pg_catalog", alias="a"),
                on=exp.EQ(this=col("attrelid", "a"), expression=col("oid", "c")),
            )
            .where(all_of([
                eq_literal(col("relname", "c"), location.name),
                exp.GT(this=col("attnum", "a"), expression=exp.Literal.number(0)),
                exp.Not(this=col("attisdropped", "a")),
                scope,
            ]))
        )

    def build_integer_sequence(self, *, size: int) -> exp.Select:
        return exp.select(exp.column("i")).from_(exp.Table(
            this=exp.Anonymous(this="GENERATE_SERIES", expressions=[
                exp.Literal.number(0), exp.Literal.number(size - 1),
            ]),
            alias=exp.TableAlias(this=exp.to_identifier("_seq"), columns=[exp.to_identifier("i")]),
        ))

    def statement_timeout(self, timeout_seconds: int) -> Expression | None:
        return set_statement(name="statement_timeout", value=timeout_seconds * 1000)

    def transaction_local_statement_timeout(self, timeout_seconds: int) -> Expression | None:
        return set_statement(name="statement_timeout", value=timeout_seconds * 1000, kind="LOCAL")

    def rewrite_target_ast(self, tree: exp.Expression) -> exp.Expression:
        """Numeric-cast every 2-arg ROUND's and based LOG's value: their only overloads take ``numeric``."""
        return tree.transform(_cast_round_arg_to_numeric).transform(_cast_log_arg_to_numeric)
